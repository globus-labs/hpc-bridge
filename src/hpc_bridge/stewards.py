"""Stewards, hpc-bridge's side (vault `Modules/stewards.md`; the design: `Planned/Stewards.md`).

What a steward is: the node program's second role (hpc_bridge.counterpart, `--role steward`), a small Academy agent that
a job hpc-bridge writes starts beside its payload — one line of its frozen job.sh, never a Globus Compute task. It
reports into its record's own mailbox on the exchange: `started` (its host), a `heartbeat` every 30 s, `exit` (the
payload's exit code) and `ending` (a SIGTERM: the walltime, a cancel). It witnesses; the scheduler stays the record,
and the only source of a charge.

This module, for Jobs-mode jobs on SSH routes:
- `place`: whether a job gets a steward, and what that needs — the node program's install (in a login session of its
  own), the exchange token in its 0600 file, the record's mailbox — or why not (`Placement.why_none`). Bounded at 30 s,
  never under app.lock. Called before the job's script is built, since the script is frozen and hashed.
- `read`: the record's mailbox, read with a budget; each event kept in the ledger the moment it is read (a read takes
  it off the exchange), a duplicate dropped by (agent, seq).
- `ask`: one bounded `status()` call to each steward heard start, while the scheduler lists its job live — the only
  source of "running": a mailbox read after a gap hands over old heartbeats at read time, so heartbeats alone say only
  when it last reported.
- `evidence` and `words`: what each steward allows an answer to say first-hand, in familiar words ("running on <host>"
  from a live answer, "exited 3", "cancelled", "walltime" from the events read). No answer, silence, a failed read, or
  no steward at all allow only the facts and a look at the scheduler: never "running", "ended", "lost" or `down`.
- `close_ended`: once the scheduler says a record ended, one last read, then its mailboxes terminated on the exchange.
  Idempotent; a restarted server closes what a gone one left.

"No steward" is a first-class path. With stewards off (AppCtx.stewards) `place` writes no row and reaches nothing, and
the job's script is byte for byte what it was; with them on, every placement can answer none, and every reader takes
absent evidence as the normal case. Steward evidence never writes a job, block, campaign or envelope row.

The token (the design's §8, A): with stewards on, hpc-bridge's own Globus login asks for the exchange's scope too
(login.required_scopes), and a steward gets one freshly refreshed access token from it (login.exchange_token), written
into the facility home's 0600 credential file by a function task (node_install.write_credential). `hand_token` lets a
caller hand one in instead (a live test with no hpc-bridge login). A token is never shown, logged or put in a script.
"""
from __future__ import annotations

import asyncio
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from . import batch, exchange, login, node_install
from .context import AppCtx
from .ledger import Ledger

STEWARD_MIN_MEM_GB = 4.0      # a steward costs ~80 MB a process (A5): a job gets one at 4 GB a node or more (2 %)
PLACE_BUDGET_S = 30.0         # the whole placement, at most
SILENT_S = 90.0               # 3 × the steward's 30 s heartbeat: silence counts past it, after a read that succeeded
READ_S = 3.0                  # status(job-…)'s read of its mailbox, and close_ended's last read
ASK_S = 3.0                   # status(job-…)'s `status()` call to a steward it heard start: the only "running" there is
CLOSE_BUDGET_S = 10.0         # one close_ended sweep, at most: what it did not reach waits for the next
CALL_TIMEOUT_S = 10.0         # one call to the exchange (as swarm_sched.CALL_TIMEOUT_S)
STEWARD_SESSION = "_hpc-bridge-steward"   # the install's own login session: Jobs mode's internal one is never held

EVENT_KINDS = ("started", "heartbeat", "exit", "ending")
REASONS = ("end", "walltime", "signal", "script_exited")
# Why a record has no steward (steward_box.why_none). `not_rendered` is a facility endpoint's (a later step).
WHY_NONE = ("unreachable", "array", "small", "consent", "token_short", "installing", "install_failed", "mailbox",
            "not_rendered")
EVIDENCE = ("running", "exited", "ending", "reported", "silent", "unread", "none")

_HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_JOB = re.compile(r"^[0-9]{1,12}(\[[0-9]*\])?(\.[A-Za-z0-9][A-Za-z0-9.-]{0,63})?$")


def _now() -> float:
    return time.time()


def _when(t: float | None) -> str:
    return "an unknown time" if t is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


async def _maybe(v: Any) -> Any:
    return await v if asyncio.iscoroutine(v) else v


def _why(exc: BaseException) -> str:
    return " ".join(f"{type(exc).__name__}: {exc}".split())[:200]


# ---- this process's own part --------------------------------------------------------------------------------------

@dataclass
class Local:
    """What this server process holds for the stewards (AppCtx.steward_local), never shown: the install call it waits
    on (by endpoint), the endpoints where the install answered ready, the exchange token it holds (the login's, or one
    handed in) with its expiry, and the expiry of the token it last wrote into each endpoint's credential file."""

    install: tuple[str, asyncio.Future[Any]] | None = None
    ready: set[str] = field(default_factory=set)
    token: tuple[str, float | None] | None = field(default=None, repr=False)
    written: dict[str, float | None] = field(default_factory=dict)


def local(app: AppCtx) -> Local:
    if not isinstance(app.steward_local, Local):
        app.steward_local = Local()
    return app.steward_local


def hand_token(app: AppCtx, tok: str, expires_at: float | None) -> None:
    """Hand this process an exchange token for the stewards, in place of one refreshed from hpc-bridge's login (a live
    test supplies its own): placements use it while it covers their walltime plus an hour, and the exchange client takes
    it (exchange.exchange_of). Never shown or logged."""
    local(app).token = (tok, expires_at)


def _short(tok: tuple[str, float | None], until: float) -> bool:
    return tok[1] is not None and float(tok[1]) < until


async def _token(app: AppCtx, cover_s: float, *, wait_s: float) -> tuple[str | None, str | None]:
    """(the exchange token, None) good for `cover_s` more seconds, or (None, why): `consent` — none at all (the stored
    login holds no exchange scope); `token_short` — the one held expires sooner. No exchange scope applies (an exchange
    of the user's own with no auth): (None, None), and none is needed. Refreshed from the login (`login.exchange_token`,
    off the event loop, at most `wait_s`) only when the one held does not cover."""
    loc = local(app)
    if exchange.exchange_scope() is None:
        return None, None
    until = _now() + cover_s
    if loc.token is None or _short(loc.token, until):
        try:
            got = await asyncio.wait_for(asyncio.to_thread(login.exchange_token), max(0.1, wait_s))
        except Exception:  # noqa: BLE001 - no fresh token in time: the one held, if any, decides
            got = None
        if got is not None and (loc.token is None or not _short(got, float(loc.token[1] or 0.0))):
            loc.token = got
    if loc.token is None:
        return None, "consent"
    if _short(loc.token, until):
        return None, "token_short"
    return loc.token[0], None


# ---- placement ----------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Placement:
    """A placement's answer: the record's mailbox (a steward starts beside the job), or why there is none. Both None:
    stewards are off, and nothing was written."""

    mailbox: str | None = None
    why_none: str | None = None


def footprint_ok(*, whole_node: bool | None, memory_gb: float | None, cores: int | None, shape: Any) -> bool:
    """Step 3's footprint rule: a job holds whole nodes, or at least STEWARD_MIN_MEM_GB a node — `memory_gb` when
    stated, else the partition's per-core share times its cores (resources._slice_memory). Unknown counts as small."""
    if whole_node is True:
        return True
    mem = memory_gb
    if not mem:
        from .resources import _slice_memory

        mem = _slice_memory(int(cores or 1), shape)[0]
    return mem is not None and float(mem) >= STEWARD_MIN_MEM_GB


def _node_exchange(app: AppCtx) -> str | None:
    """The registry's `node_exchange` for the bound facility: direct | proxy | none; None unknown (try)."""
    v = getattr(getattr(app.facility, "profile", None), "node_exchange", None)
    return v if v in ("direct", "proxy", "none") else None


async def place(app: AppCtx, kind: str, ref: str, *, walltime_s: float, footprint_ok: bool, array: bool = False,
                token: tuple[str, float | None] | None = None) -> Placement:
    """Whether record (`kind`, `ref`) gets a steward, asked in order and stopping at the first "none": stewards on;
    the facility's compute nodes can reach the exchange (`node_exchange` none: `unreachable`; unknown: try); the mode's
    rule (an array: `array`; under the footprint rule: `small`); an exchange token good for `walltime_s` plus an hour
    (`consent`, `token_short`); the node program installed on the facility home, in the stewards' own login session
    (`installing`, `install_failed`); the token in its 0600 file (`install_failed`), skipped when this process's last
    write there covers as long; the record's mailbox (`mailbox`). Every answer but "stewards off" writes the record's
    steward_box row. Bounded at PLACE_BUDGET_S in all; never call it under app.lock. `token`: one handed in
    (`hand_token`)."""
    if not app.stewards:
        return Placement()
    if token is not None:
        hand_token(app, *token)
    step = ["unreachable"]
    try:
        got = await asyncio.wait_for(_place(app, kind, walltime_s=walltime_s, footprint_ok=footprint_ok, array=array,
                                            step=step), PLACE_BUDGET_S)
    except Exception:  # noqa: BLE001 - out of time, or a step that raised: no steward, and why is the step it was on
        got = Placement(None, step[0])
    try:
        batch.ledger_of(app).add_steward_box(kind, ref, mailbox=got.mailbox, why_none=got.why_none, now=_now(),
                                             exchange=exchange.exchange_of(app).url if got.mailbox else None)
    except Exception:  # noqa: BLE001 - a row that could not be written: no steward, as the record says nothing of one
        return Placement(None, "mailbox") if got.mailbox else got
    return got


async def _place(app: AppCtx, kind: str, *, walltime_s: float, footprint_ok: bool, array: bool,
                 step: list[str]) -> Placement:
    deadline = time.monotonic() + PLACE_BUDGET_S

    def left() -> float:
        return max(0.1, deadline - time.monotonic())

    if _node_exchange(app) == "none":
        return Placement(None, "unreachable")
    if array:
        return Placement(None, "array")
    if not footprint_ok:
        return Placement(None, "small")
    step[0] = "consent"
    cover = walltime_s + exchange.TOKEN_MARGIN_S
    tok, why = await _token(app, cover, wait_s=left())
    if why is not None:
        return Placement(None, why)
    step[0] = "installing"
    if (why := await _install(app, deadline)) is not None:
        return Placement(None, why)
    step[0] = "install_failed"
    if tok is not None:
        await _credential(app, tok, until=_now() + cover, wait_s=left())
    step[0] = "mailbox"
    ex = exchange.exchange_of(app)
    box = await asyncio.wait_for(_maybe(ex.new_mailbox(kind)), min(CALL_TIMEOUT_S, left()))
    return Placement(str(uuid.UUID(str(box))), None)   # a mailbox id is a UUID, or no steward: it goes into job.sh


async def _install(app: AppCtx, deadline: float) -> str | None:
    """None once the node program is installed on the bound endpoint's facility home (this process remembers it);
    else `installing` (still running when the placement's time is up: the next placement waits on the same call) or
    `install_failed`. The call is this process's own task, so a placement that runs out of time never cancels it."""
    from . import swarm_sched

    eid = app.state.endpoint_id or ""
    loc = local(app)
    if eid in loc.ready:
        return None
    if loc.install is None or loc.install[0] != eid:
        call = asyncio.ensure_future(swarm_sched.install(app, exchange.exchange_of(app).url, STEWARD_SESSION))
        loc.install = (eid, call)
    task = loc.install[1]
    done, _ = await asyncio.wait({task}, timeout=max(0.0, deadline - time.monotonic()))
    if not done:
        return "installing"
    loc.install = None
    try:
        laid = task.result()
    except Exception:  # noqa: BLE001 - the install call itself failed: nothing installed
        return "install_failed"
    if laid is None:
        loc.ready.add(eid)
        return None
    return "installing" if laid[0] == "running" else "install_failed"


async def _credential(app: AppCtx, tok: str, *, until: float, wait_s: float) -> None:
    """The token into the facility home's 0600 credential file (node_install.write_credential), unless this process's
    last write there is good until `until` already. Raises when it was not written."""
    eid = app.state.endpoint_id or ""
    loc = local(app)
    if eid in loc.written and (loc.written[eid] is None or float(loc.written[eid] or 0.0) >= until):
        return
    await asyncio.wait_for(node_install.write_credential(app, tok), wait_s)
    loc.written[eid] = loc.token[1] if loc.token is not None and loc.token[0] == tok else None


# ---- reading ------------------------------------------------------------------------------------------------------

def clean(ev: Any) -> dict[str, Any] | None:
    """A steward's event as the ledger keeps it, or None when it is not one (schema v1: `v`, `kind`, `agent`, `seq`;
    the rest typed or dropped). Its values come from a node: none is taken as code or as an instruction."""
    if not isinstance(ev, dict) or ev.get("v") != 1 or ev.get("kind") not in EVENT_KINDS:
        return None
    seq = ev.get("seq")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
        return None
    try:
        agent = str(uuid.UUID(str(ev.get("agent"))))   # an Academy agent id: a UUID, or not a steward's event
    except ValueError:
        return None

    def num(k: str) -> float | None:
        v = ev.get(k)
        return float(v) if isinstance(v, int | float) and not isinstance(v, bool) else None

    def text(k: str, pat: re.Pattern[str]) -> str | None:
        v = ev.get(k)
        return v if isinstance(v, str) and pat.match(v) else None

    rc = ev.get("rc")
    task = ev.get("task")
    return {"v": 1, "kind": ev["kind"], "agent": agent, "seq": seq, "t": num("t"),
            "scheduler": ev.get("scheduler") if ev.get("scheduler") in ("slurm", "pbs") else None,
            "job": text("job", _JOB),
            "task": str(task) if isinstance(task, int | str) and str(task).isdigit() else None,
            "host": text("host", _HOST), "end_time": num("end_time"),
            "rc": rc if isinstance(rc, int) and not isinstance(rc, bool) else None,
            "reason": ev.get("reason") if ev.get("reason") in REASONS else None}


async def read(app: AppCtx, kind: str, ref: str, *, budget_s: float = READ_S) -> bool | None:
    """The record's mailbox, read (bounded by `budget_s`): each event kept in the ledger the moment it is read
    (Ledger.hear: a duplicate dropped by agent and seq). True: the read succeeded (`read_at`); False: it failed
    (`read_error` says why); None: no open mailbox to read."""
    led = batch.ledger_if_any(app)
    if led is None:
        return None
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox") or box.get("closed_at") is not None:
        return None
    start = time.monotonic()
    await _token(app, exchange.TOKEN_MARGIN_S, wait_s=budget_s)   # the login's, when the client's is short
    ex = exchange.exchange_of(app)
    if box.get("exchange") and box["exchange"] != ex.url:
        led.read_result(kind, ref, ok=False, error=f"its mailbox is on another exchange ({box['exchange']})",
                        now=_now())
        return False

    def keep(ev: Any) -> None:
        if (got := clean(ev)) is not None:
            led.hear(kind, ref, got, _now())

    spend = max(0.5, budget_s - (time.monotonic() - start))
    try:
        await asyncio.wait_for(_maybe(ex.read_events(str(box["mailbox"]), keep, budget_s=spend)), spend + 5.0)
    except Exception as exc:  # noqa: BLE001 - a read that failed is no evidence of silence: said, and tried again
        led.read_result(kind, ref, ok=False, error=_why(exc), now=_now())
        return False
    led.read_result(kind, ref, ok=True, now=_now())
    return True


# ---- a live answer ------------------------------------------------------------------------------------------------

Answers = dict[str, tuple[dict[str, Any], float]]   # agent -> (its `status()` answer, our clock when it came)


async def ask(app: AppCtx, kind: str, ref: str, *, budget_s: float | None = None) -> Answers:
    """Each steward of the record that is up (its `started` read, no `exit` or `ending`) asked `status()` once, through
    the exchange's bounded call (as a swarm's counterparts are called), concurrently and within `budget_s` (ASK_S, 3 s)
    in all; never call it under app.lock. Any JSON dict back is an answer: the steward is up NOW, which a mailbox read
    can never say (a read after a gap hands over old heartbeats at read time). No answer in time, or an error: absent.
    Only its `host` is ever read from an answer."""
    budget = ASK_S if budget_s is None else budget_s
    led = batch.ledger_if_any(app)
    if led is None:
        return {}
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox") or box.get("closed_at") is not None:
        return {}
    up = [str(r["agent"]) for r in led.stewards_of(kind, ref) if r["state"] == "up" and r.get("started_at") is not None]
    if not up:
        return {}
    start = time.monotonic()
    await _token(app, exchange.TOKEN_MARGIN_S, wait_s=budget)   # the login's, when the client's is short
    ex = exchange.exchange_of(app)
    left = max(0.1, budget - (time.monotonic() - start))

    async def one(agent: str) -> tuple[str, Any]:
        return agent, await asyncio.wait_for(_maybe(ex.call(agent, "status", {}, timeout=left)), left)

    got: Answers = {}
    for r in await asyncio.gather(*(one(a) for a in up), return_exceptions=True):
        if isinstance(r, tuple) and isinstance(r[1], dict):
            got[r[0]] = (r[1], _now())
    return got


# ---- evidence and its words ---------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Evidence:
    """What one steward of a record allows an answer to say (`value`, one of EVIDENCE), and the facts it quotes:
    `since` its own clock in its `started`; `at` its own clock in the event quoted (its `exit` or `ending`; for
    `reported` and `silent`, its newest event); `heard_at` our clock at the read that took its newest event;
    `read_at` our clock at the read quoted (the `exit`/`ending` read; for `silent`, our last good read) or, for
    `running`, when its `status()` answer came."""

    value: str
    agent: str | None = None
    host: str | None = None
    native: str | None = None
    since: float | None = None
    at: float | None = None
    heard_at: float | None = None
    read_at: float | None = None
    rc: int | None = None
    reason: str | None = None


def evidence(led: Ledger, kind: str, ref: str, now: float, answers: Answers | None = None) -> list[Evidence]:
    """Each steward of the record's evidence (`none` alone when there is no steward to speak of: no row, no mailbox, no
    `started` read). `exited` / `ending`: that event read. For one up: `running` — it answered `status()` within this
    call (`answers`, from `ask`); else `unread` — our last read failed, or is older than SILENT_S; `reported` — its
    events were heard within SILENT_S before our last successful read (but a read after a gap hands over old events at
    read time, so this is never "running"); `silent` — nothing for SILENT_S before it. Silence counts only after a read
    of ours that succeeded: a sleeping laptop or an exchange outage is our silence, not the steward's."""
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox"):
        return [Evidence("none")]
    read_at, answers, out = box.get("read_at"), answers or {}, []
    for s in led.stewards_of(kind, ref):
        base = {"agent": s["agent"], "host": s.get("host"), "native": s.get("native"), "since": s.get("t_started"),
                "rc": s.get("rc"), "reason": s.get("reason")}
        if s["state"] in ("exited", "ending"):
            out.append(Evidence(s["state"], **base, at=s.get("t_ended"), read_at=s.get("ended_at")))
        elif s.get("started_at") is None:
            continue
        elif s["agent"] in answers:
            said, at = answers[s["agent"]]
            host = said.get("host")
            if isinstance(host, str) and _HOST.match(host):
                base["host"] = host
            out.append(Evidence("running", **base, read_at=at))
        elif box.get("read_error") or read_at is None or now - float(read_at) > SILENT_S:
            out.append(Evidence("unread", **base))
        elif float(read_at) - float(s.get("last_heard") or 0.0) <= SILENT_S:
            out.append(Evidence("reported", **base, at=s.get("t_last"), heard_at=s.get("last_heard")))
        else:
            out.append(Evidence("silent", **base, at=s.get("t_last"), heard_at=s.get("last_heard"),
                                read_at=float(read_at)))
    return out or [Evidence("none")]


REASON_WORDS = {"walltime": "walltime (the SIGTERM at its time limit)",
                "signal": "cancelled (a SIGTERM before its time limit)",
                "end": "cancelled (its own steward's cancel)",
                "script_exited": "its job script exited before the steward reported"}


def words(evs: list[Evidence], *, ended: bool = False) -> str:
    """The evidence in an answer's words, first-hand and quoting what was read or answered; "" when it allows nothing
    (none, unread). Only `running` says the job runs now, and only from a live answer. `ended`: the scheduler already
    says the record ended — an up steward then says nothing of now; an `exit` or `ending` read stays true."""
    out: list[str] = []
    for e in evs:
        where = f"on {e.host}" if e.host else "on its node"
        if e.value == "running" and not ended:
            out.append(f"Its steward answered just now: running {where} (first-hand: its `status` answer at "
                       f"{_when(e.read_at)}; it started at {_when(e.since)} by its own clock).")
        elif e.value == "exited":
            rc = "with an exit code it could not read" if e.rc is None else str(e.rc)
            also = f"; then ending: {REASON_WORDS[e.reason]}" if e.reason and e.reason in REASON_WORDS else ""
            out.append(f"Its steward reported its command exited {rc} at {_when(e.at)} {where} (first-hand: its "
                       f"`exit`, read {_when(e.read_at)}{also}); the scheduler's accounting follows.")
        elif e.value == "ending":
            why = REASON_WORDS.get(e.reason or "", "a SIGTERM")
            rc = f"; its command had exited {e.rc}" if e.rc is not None else ""
            out.append(f"Its steward reported it ending at {_when(e.at)} {where}: {why} (first-hand: its `ending`, "
                       f"read {_when(e.read_at)}{rc}); the scheduler's accounting follows.")
        elif e.value == "reported" and not ended:
            out.append(f"Its steward last reported at {_when(e.at)} by its own clock {where} (read "
                       f"{_when(e.heard_at)}); the scheduler's state above is the record.")
        elif e.value == "silent" and not ended:
            out.append(f"Its steward last reported at {_when(e.at)} by its own clock {where} (read "
                       f"{_when(e.heard_at)}), and nothing since by our read at {_when(e.read_at)}: the scheduler's "
                       "state above is the record.")
    return " ".join(out)


def said(led: Ledger, kind: str, ref: str, *, ended: bool = False, answers: Answers | None = None) -> str:
    """The record's steward evidence now, in words (`evidence`, then `words`): "" when it allows nothing. `answers`:
    the live `status()` answers this call had (`ask`); without them no steward reads as running."""
    return words(evidence(led, kind, ref, _now(), answers), ended=ended)


# ---- closing ------------------------------------------------------------------------------------------------------

async def close_ended(app: AppCtx, *, budget_s: float = CLOSE_BUDGET_S) -> int:
    """Each open mailbox whose record the scheduler says ended (Ledger.boxes_to_close): one last read, then every
    steward of it and the record's mailbox terminated on the exchange (a gone one: nothing), and the box closed. A box
    whose last read or terminate failed waits for the next sweep, as does what the budget did not reach. Idempotent,
    and safe after a restart: it reads only the ledger and the exchange. Returns how many it closed."""
    led = batch.ledger_if_any(app)
    if led is None:
        return 0
    try:
        boxes = led.boxes_to_close()
    except Exception:  # noqa: BLE001 - a ledger that cannot be read here: nothing to close from it
        return 0
    end, n = time.monotonic() + budget_s, 0
    for b in boxes:
        left = end - time.monotonic()
        if left <= 0:
            break
        try:
            if await _close(app, led, b, min(READ_S, left)):
                n += 1
        except Exception:  # noqa: BLE001 - a cleanup on the way out of an answer: what failed waits for the next sweep
            continue
    return n


async def _close(app: AppCtx, led: Ledger, b: dict[str, Any], read_s: float) -> bool:
    if not await read(app, b["kind"], b["ref"], budget_s=read_s):
        return False   # the exchange unreachable: tried again by the next sweep
    ex = exchange.exchange_of(app)
    ids = [s["agent"] for s in led.stewards_of(b["kind"], b["ref"])] + [str(b["mailbox"])]
    got = await asyncio.gather(*(asyncio.wait_for(_maybe(ex.end_mailbox(i)), CALL_TIMEOUT_S) for i in ids),
                               return_exceptions=True)
    if any(isinstance(g, BaseException) for g in got):
        return False
    led.close_box(b["kind"], b["ref"], now=_now())
    return True
