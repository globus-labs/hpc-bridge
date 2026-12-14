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

…and for SSH compute blocks (the session's block, which `run_batch` rows ride, and SSH campaign pools: step 4):
- `prepare_block` / `use_block` / `discard`: a block's placement is prepared BEFORE the locked step that may draw its
  block request (server `_ensure_up_pass`, off app.lock), handed to that step (`PREPARED`), and taken by
  warmth._fresh_block when it draws one: the config's steward key (`KEY`) set, its row written. One left unused has its
  mailbox terminated.
- `KEY` / `snippet` / `into_wire`: the steward key rides the runtime config and becomes worker_init text only at the
  wire (facility/remote.py `dispatch_uec`): `snippet; <the config's own worker_init>`. The block's config must stay
  byte for byte the same for the record's life — the web service keys user endpoints on it — so a restarted server
  compares with the key its record holds and adopts the block with that very key (`recorded_key`,
  earlier._matched / earlier.Reuse), whatever its own flag.
- `end_blocks` / `end_stewards`: a stop's or teardown's `end()` to the stewards of the session's block records, only
  after a drain (the caller's), before the release — which still runs, and alone decides `down`.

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
import contextvars
import re
import time
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from . import batch, exchange, login, node_install
from .config import _parse_hhmmss
from .context import AppCtx, _has_login_shape
from .ledger import Ledger

STEWARD_MIN_MEM_GB = 4.0      # a steward costs ~80 MB a process (A5): a job gets one at 4 GB a node or more (2 %)
PLACE_BUDGET_S = 30.0         # the whole placement, at most
SILENT_S = 90.0               # 3 × the steward's 30 s heartbeat: silence counts past it, after a read that succeeded
HEARD_SKEW_S = 900.0          # `current`'s allowance for the steward's clock against ours: a node clock 15 min off
                              # still counts a live steward (review round 2: at 120 s, ~3 min behind lost `end()`)
READ_S = 3.0                  # status(job-…)'s read of its mailbox, and close_ended's last read
ASK_S = 3.0                   # status(job-…)'s `status()` call to a steward it heard start: the only "running" there is
STATUS_S = 6.0                # all a status(job-…) spends on its steward — the read, the ask, the close — at most
CLOSE_BUDGET_S = 10.0        # one close_ended sweep, at most: what it did not reach waits for the next
CALL_TIMEOUT_S = 10.0         # one call to the exchange (as swarm_sched.CALL_TIMEOUT_S)
STEWARD_SESSION = "_hpc-bridge-steward"   # the install's own login session: Jobs mode's internal one is never held
STOP_READ_S = 5.0             # a stop's or teardown's reads of the records it stops, in all
STOP_END_S = 10.0             # …and its `end()` calls, concurrently, in all
CALLS_AT_ONCE = 50            # concurrent calls to stewards, at most (A6: a serial pull stalled on dead ones)
DISCARD_S = 3.0               # an unused placement's mailbox terminated, at most
UNKNOWN_WALLTIME_S = 172800   # a block whose walltime cannot be read: its steward's end time (Slurm sets its own)
KEY = "hpcb_steward"          # a block's steward in its runtime config: {"mailbox": <uuid>, "record": <label>}

EVENT_KINDS = ("started", "heartbeat", "exit", "ending")
REASONS = ("end", "walltime", "signal", "script_exited")
# Why a record has no steward (steward_box.why_none). `not_rendered` is a facility endpoint's (a later step).
WHY_NONE = ("unreachable", "array", "small", "consent", "token_short", "installing", "install_failed", "mailbox",
            "not_rendered")
EVIDENCE = ("running", "exited", "ending", "reported", "silent", "unread", "none")

_HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_JOB = re.compile(r"^[0-9]{1,12}(\[[0-9]*\])?(\.[A-Za-z0-9][A-Za-z0-9.-]{0,63})?$")
_RECORD = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")   # a snippet's --record: a label, plain characters only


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
    on (by endpoint), the endpoints where the install answered ready, and the exchange token it holds (the login's, or
    one handed in) with its expiry."""

    install: tuple[str, asyncio.Future[Any]] | None = None
    ready: set[str] = field(default_factory=set)
    token: tuple[str, float | None] | None = field(default=None, repr=False)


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
    (`installing`, `install_failed`); the token in its 0600 file (`install_failed`), written by every placement; the
    record's mailbox (`mailbox`). Every answer but "stewards off" writes the record's
    steward_box row. Bounded at PLACE_BUDGET_S in all; never call it under app.lock. `token`: one handed in
    (`hand_token`)."""
    got = await prepare(app, kind, walltime_s=walltime_s, footprint_ok=footprint_ok, array=array, token=token)
    if not app.stewards:
        return got
    try:
        batch.ledger_of(app).add_steward_box(kind, ref, mailbox=got.mailbox, why_none=got.why_none, now=_now(),
                                             exchange=exchange.exchange_of(app).url if got.mailbox else None)
    except Exception:  # noqa: BLE001 - a row that could not be written: no steward, as the record says nothing of one
        return Placement(None, "mailbox") if got.mailbox else got
    return got


async def prepare(app: AppCtx, kind: str, *, walltime_s: float, footprint_ok: bool, array: bool = False,
                  token: tuple[str, float | None] | None = None) -> Placement:
    """`place`'s answer, with no row written: for a record whose ref is not known yet — a block's request, drawn
    under app.lock (`use_block` writes its row), a campaign's id (pool._open_in writes it). Stewards off:
    `Placement()`, nothing reached. Bounded at PLACE_BUDGET_S; never call it under app.lock."""
    if not app.stewards:
        return Placement()
    if token is not None:
        hand_token(app, *token)
    step = ["unreachable"]
    try:
        return await asyncio.wait_for(_place(app, kind, walltime_s=walltime_s, footprint_ok=footprint_ok, array=array,
                                             step=step), PLACE_BUDGET_S)
    except Exception:  # noqa: BLE001 - out of time, or a step that raised: no steward, and why is the step it was on
        return Placement(None, step[0])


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
    if tok is not None:   # written by EVERY placement: see `_credential`
        await _credential(app, tok, wait_s=left())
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


async def _credential(app: AppCtx, tok: str, *, wait_s: float) -> None:
    """The token into the facility home's 0600 credential file (node_install.write_credential). Written by every
    placement, never skipped on this process's memory of an earlier write: the file is ONE per facility home, and a
    swarm's submit — of this process or of another server on the same facility — writes its own, shorter-lived token
    into it (swarm_sched.lay_down), which no memory here can see. It costs one function task on the free login shape,
    and running stewards read a rewritten file again, so each placement refreshes them too. Raises when it was not
    written."""
    await asyncio.wait_for(node_install.write_credential(app, tok), wait_s)


# ---- a compute block's steward: its worker_init snippet -----------------------------------------------------------

BLOCK_WAIT_S = 15   # after a SIGTERM, the most a block's batch shell waits for its steward's report (as job.sh's)


def snippet(mailbox: str, record: str, walltime_s: float) -> str:
    """The worker_init text that starts a block's steward (design §7): one line, ids and a path only — never a value,
    never the token (that is in the facility home's 0600 file). It runs in parsl's batch shell, before the launcher:

    - its directory, counterpart/jobs/<the job's id> (the install prunes it after 7 days), an earlier run's
      `steward.up` removed (a requeued job keeps its id);
    - the shell's SIGTERM deferred (`trap __hpcb_t=1 TERM`), for a SIGTERM that comes with a grace: Slurm's at the
      walltime (TERM, then KillWait) or a preemption's, PBS's qdel or walltime (TERM, then kill_delay). It reaches
      every process of the job, and a batch shell that died of it at once ended the step, whose leftovers the
      scheduler then killed — the steward before its `ending` went (Anvil, proctrack/cgroup, 2026-12-14). The workers
      keep the default action (a caught signal's trap is not inherited) and end on the scheduler's own SIGTERM; parsl's
      launcher then goes on as with any worker's death (its `wait` returns; under its `set -e` the shell exits);
    - on the shell's exit after such a SIGTERM (`trap __hpcb_w EXIT`), a wait of at most BLOCK_WAIT_S by the clock
      while a background job of the shell lives — the steward, and any worker still ending — only when the steward
      registered (`steward.up`), so an exchange that is down costs nothing; then the trap removed and the same signal
      sent again, so the shell dies of it as it would with no steward (the scheduler records what it records today:
      a safeguard for PBS Pro, where a normal exit 143 could read as a failure; OpenPBS records 271 either way). A
      normal end (no SIGTERM) waits for nothing. The scheduler's own SIGKILL after its grace still ends all of it:
      nothing here keeps a block past KillWait or kill_delay. On PBS a block so ends a few seconds after a qdel (its
      workers' end and the steward's report), and at kill_delay after its walltime at the latest;
    - the steward, ONE simple command before `&`, so it is a direct child of the batch shell (PDEATHSIG); the text
      ends with `& :`, so the `; ` and the config's own worker_init after it parse (A4).

    A plain Slurm scancel gives no TERM first: it kills the step's processes at once (live on Anvil, 2026-12-14; it is
    how parsl idle-releases a block, how a stop's release cancels it, and what a steward's own `end()` runs). Then the
    steward reports nothing and nothing here waits: the record of a cancel is the scheduler's, and on a stop the
    steward's `end()` answer, `cancelling <job>`, is the first-hand word.

    No proxy here: counterpart.json gives the steward its own (the workers never get it). The text passes the facility
    templates' rules (`snippet_problems` in tests/test_stewards_blocks.py): unchanged by JSON escaping, no quote, brace,
    `#`, `: ` or backslash, no leading YAML indicator — which is why the exit step is a function whose body is an `if`
    (a brace group is not allowed). Raises ValueError for a mailbox that is not a UUID, a record that is not a plain
    label, or a walltime under a second."""
    box = str(uuid.UUID(str(mailbox)))
    if not isinstance(record, str) or not _RECORD.match(record):
        raise ValueError(f"a steward's record is a plain label, not {record!r}")
    secs = int(walltime_s)
    if secs < 1:
        raise ValueError(f"a steward's walltime is at least a second, not {walltime_s!r}")
    nh = f"$HOME/{node_install.COUNTERPART_DIR}"
    wait = (f"__hpcb_w() if [ x$__hpcb_t = x1 ]; then if [ -e $__hpcb_sd/steward.up ]; then "
            f"__hpcb_e=$(( $(date +%s) + {int(BLOCK_WAIT_S)} )); while kill -0 $(jobs -p) 2>/dev/null && "
            "[ $(date +%s) -lt $__hpcb_e ]; do sleep 0.2; done; fi; trap - TERM; kill -s TERM $$; fi")
    return (f"__hpcb_nh={nh}; __hpcb_sd=$__hpcb_nh/jobs/$SLURM_JOB_ID$PBS_JOBID; mkdir -p $__hpcb_sd; "
            f"rm -f $__hpcb_sd/steward.up; __hpcb_t=; {wait}; trap __hpcb_w EXIT; trap __hpcb_t=1 TERM; "
            f"$__hpcb_nh/venv/bin/python $__hpcb_nh/counterpart.py --role steward --mailbox {box} --record {record} "
            f"--walltime-s {secs} --dir $__hpcb_sd </dev/null >>$__hpcb_sd/steward.log 2>&1 & :")


def into_wire(wire: dict[str, Any], steward: Any, *, own_default: str | None) -> dict[str, Any]:
    """A compute config as sent (`dispatch_uec`'s, after its own worker_init is chosen), with its block's steward
    (`steward`: the popped KEY's value) started by worker_init: `<snippet>; <the config's own worker_init>` — or the
    snippet alone where it has none (`own_default` stands for the template's default when the config carries no
    worker_init). The walltime is the config's (UNKNOWN_WALLTIME_S where it cannot be read). A value that does not read
    as a steward key of ours adds nothing."""
    if not isinstance(steward, Mapping) or not isinstance(steward.get("mailbox"), str):
        return wire
    try:
        text = snippet(steward["mailbox"], steward.get("record", ""),
                       _parse_hhmmss(wire.get("walltime")) or UNKNOWN_WALLTIME_S)
    except (TypeError, ValueError):
        return wire
    own = wire.get("worker_init", own_default)
    own = "" if own is None else str(own)
    return {**wire, "worker_init": f"{text}; {own}" if own else text}


def key_of(mailbox: str, record: str) -> dict[str, str]:
    """The steward key's value (KEY): the record's mailbox, and the label the steward logs and sends (`--record`)."""
    return {"mailbox": str(uuid.UUID(str(mailbox))), "record": record}


def block_label(request: str | int) -> str:
    """A session block's `--record`: `blk-<its block request>`."""
    return f"blk-{request}"


def set_key(uec: dict[str, Any], key: Mapping[str, str] | None) -> None:
    """`uec`'s steward key set to `key`, or removed (None)."""
    if key is None:
        uec.pop(KEY, None)
    else:
        uec[KEY] = dict(key)


def recorded_key(led: Ledger, eid: str, request: str) -> dict[str, str] | None:
    """The steward key block request `request` of endpoint `eid` was sent with, as its record says (`steward_box`):
    None when it had none (no box, a box with no mailbox, or a request keyed by its config: no steward ever). What a
    restarted server compares with (earlier._matched) and adopts the block with, WHATEVER its own flag: the
    config must be the block's own, byte for byte, or its check goes to a NEW user endpoint and a new block (design §7,
    the warning)."""
    if not str(request).isdigit():
        return None
    box = led.steward_box("block", f"{eid}/{request}")
    if box is None or not box.get("mailbox"):
        return None
    return key_of(str(box["mailbox"]), block_label(request))


def block_footprint(app: AppCtx, uec: Mapping[str, Any]) -> bool:
    """The footprint rule (`footprint_ok`) for a block of compute config `uec`, by what the facility would give it
    (terms.block_size). A size that cannot be read counts as small."""
    from .terms import block_size

    try:
        size, shape = block_size(app, uec)
    except Exception:  # noqa: BLE001 - a size not read: small, so no steward
        return False
    return footprint_ok(whole_node=size.whole_node, memory_gb=size.memory_gb, cores=size.cores, shape=shape)


# ---- a compute block's steward: placed before the lock, taken under it --------------------------------------------

@dataclass
class Prepared:
    """A block's placement, prepared off app.lock (`prepare_block`) for the locked step that may draw a new block
    request (warmth._fresh_block, through `PREPARED`): the placement, the exchange its mailbox lives on, and whether a
    block took it (`used`). One left unused has its mailbox terminated (`discard`)."""

    placement: Placement
    exchange: str | None = None
    used: bool = False


# The prepared placement of the call that holds app.lock now (server `_ensure_up_pass` sets it for its own locked step,
# as scheduler_ops.RELEASE_KEEP rides a stop's own call): a context variable, so a concurrent call never sees another's.
PREPARED: contextvars.ContextVar[Prepared | None] = contextvars.ContextVar("hpcb_steward_prepared", default=None)


async def prepare_block(app: AppCtx, shape: str, uec: Mapping[str, Any], *, confirm_spend: bool,
                        changes: bool) -> Prepared | None:
    """The placement for the block a confirmation may ask for, made BEFORE its locked step (never under app.lock): only
    with stewards on, a yes (`confirm_spend`) on a compute shape, an endpoint hpc-bridge stood up over SSH that gives
    each block request its own user endpoint (`fresh_ueps`, where `_fresh_block` draws one), and a block request that
    may be drawn — the shape's spend not confirmed yet, or the call `changes` its terms (a switch asks for a new one).
    `uec`: the config the block would have, as the call's terms read before the lock (the footprint and the walltime
    are read from it; `use_block` checks the footprint again on the config the lock leaves). None: nothing prepared."""
    if not (app.stewards and confirm_spend and shape != "login"):
        return None
    rt = app.shapes.get(shape)
    if rt is not None and rt.spend_confirmed and not changes:
        return None
    if not (_has_login_shape(app) and getattr(app.facility, "fresh_ueps", False) is True and app.state.endpoint_id):
        return None
    walltime_s = float(_parse_hhmmss(uec.get("walltime")) or UNKNOWN_WALLTIME_S)
    got = await prepare(app, "block", walltime_s=walltime_s, footprint_ok=block_footprint(app, uec))
    return Prepared(got, exchange.exchange_of(app).url if got.mailbox else None)


def use_block(app: AppCtx, uec: dict[str, Any], request: int) -> None:
    """New block request `request` drawn under app.lock (warmth._fresh_block): its steward key set from the call's
    prepared placement (`PREPARED`) and its steward_box row written — a mailbox, or why none (`small` when the config
    the lock left is under the footprint rule; `installing` when nothing was prepared: the endpoint was not up, or not
    yet read, before the lock). With stewards off: the key removed and nothing written, so the config is byte for byte
    what it was. A local ledger write only: never the exchange or the login shape."""
    set_key(uec, None)
    if not app.stewards:
        return
    prep = PREPARED.get()
    got = prep.placement if prep is not None else Placement(None, "installing")
    if got.mailbox and not block_footprint(app, uec):
        got = Placement(None, "small")
    row = Prepared(got, prep.exchange if prep is not None else None)
    keep_box(app, "block", f"{app.state.endpoint_id}/{request}", row)   # (a row not written: no steward)
    if row.used and prep is not None and got.mailbox:
        prep.used = True
        set_key(uec, key_of(got.mailbox, block_label(request)))


async def prepare_pool(app: AppCtx, uec: Mapping[str, Any], *, walltime_s: float) -> Prepared | None:
    """The placement for an SSH campaign's pool blocks (pool._open_in, off app.lock): one mailbox for the campaign,
    every pool block's steward sending there. `uec`: the pool's runtime config (the footprint is read from it). None
    with stewards off."""
    if not app.stewards:
        return None
    got = await prepare(app, "campaign", walltime_s=walltime_s, footprint_ok=block_footprint(app, uec))
    return Prepared(got, exchange.exchange_of(app).url if got.mailbox else None)


def keep_box(app: AppCtx, kind: str, ref: str, prep: Prepared) -> None:
    """A prepared placement's row, once its record (`kind`, `ref`) exists — a mailbox (then it is `used`), or why
    none. One that cannot be written leaves it unused: no steward to speak of, and its mailbox is discarded."""
    got = prep.placement
    if got.mailbox is None and got.why_none is None:
        return
    try:
        batch.ledger_of(app).add_steward_box(kind, ref, mailbox=got.mailbox, why_none=got.why_none, now=_now(),
                                             exchange=prep.exchange if got.mailbox else None)
    except Exception:  # noqa: BLE001 - no row: no steward to speak of
        return
    if got.mailbox:
        prep.used = True


async def discard(app: AppCtx, prep: Prepared | None) -> None:
    """A prepared placement no block took: its mailbox terminated on the exchange, within DISCARD_S. One that cannot be
    is harmless: nothing sends to it, and it holds nothing."""
    if prep is None or prep.used or not prep.placement.mailbox:
        return
    try:
        await asyncio.wait_for(_maybe(exchange.exchange_of(app).end_mailbox(prep.placement.mailbox)), DISCARD_S)
    except Exception:  # noqa: BLE001 - an empty registration left on the exchange: nothing depends on it
        pass


# ---- ending a block's job through its steward ---------------------------------------------------------------------

def current(led: Ledger, kind: str, ref: str) -> list[str]:
    """The stewards of record (`kind`, `ref`) its last read shows current — the design's "running": its `started` read,
    no `exit` or `ending`, and heard within SILENT_S before our last read, which succeeded (a read that failed: none).
    One whose own newest event is older than that, by its own clock, at our read (with HEARD_SKEW_S for the two clocks)
    is a backlog read only now — heartbeats wait in a mailbox until read, so a dead steward's last ones read late look
    fresh by our clock — and is not current either. A hint for whom to call, never a conclusion: nothing is said of a
    steward from it."""
    box = led.steward_box(kind, ref)
    if box is None or box.get("read_error") or box.get("read_at") is None:
        return []
    read_at = float(box["read_at"])
    return [str(s["agent"]) for s in led.stewards_of(kind, ref)
            if s["state"] == "up" and s.get("started_at") is not None
            and read_at - float(s.get("last_heard") or 0.0) <= SILENT_S
            and (s.get("t_last") is None or read_at - float(s["t_last"]) <= SILENT_S + HEARD_SKEW_S)]


async def end_stewards(app: AppCtx, kind: str, refs: Iterable[str], *, budget_s: float) -> list[str]:
    """`end()` to the stewards of records (`kind`, each of `refs`) — the caller has drained them first (a queued
    task makes a replacement block: A4). Each record's mailbox is read (STOP_READ_S in all, at most), then every
    steward that read shows current (`current`: the design's "running" — heard within SILENT_S before that read, which
    succeeded) is called `end()`, concurrently (CALLS_AT_ONCE at a time), every call bounded by what is left of
    `budget_s`. A silent one is not called: on Slurm a plain scancel (an idle release, a stop's release, an `end()`)
    kills a block's steward with no `ending`, so every ended block leaves one `up` that would only answer nothing in
    time. Returns the agents whose `end()` was accepted (their answer names the job they cancel). Changes no record:
    the scheduler's listing stays the evidence of an end. Never call it under app.lock."""
    led = batch.ledger_if_any(app)
    if led is None or budget_s <= 0.1:
        return []
    boxes = [led.steward_box(kind, r) for r in refs]
    open_refs = [str(b["ref"]) for b in boxes if b is not None and b.get("mailbox") and b.get("closed_at") is None]
    if not open_refs:
        return []
    deadline = time.monotonic() + budget_s
    read_s = max(0.1, min(STOP_READ_S, budget_s / 3))
    try:
        await asyncio.wait_for(asyncio.gather(*(read(app, kind, r, budget_s=read_s) for r in open_refs),
                                              return_exceptions=True), read_s + 0.5)
    except Exception:  # noqa: BLE001 - reads cut off: what was kept is kept; the stewards heard before are called
        pass
    agents = [a for r in open_refs for a in current(led, kind, r)]
    left = deadline - time.monotonic()
    if not agents or left <= 0.1:
        return []
    ex, gate = exchange.exchange_of(app), asyncio.Semaphore(CALLS_AT_ONCE)

    async def one(agent: str) -> Any:
        async with gate:
            bound = max(0.1, deadline - time.monotonic())
            return await asyncio.wait_for(_maybe(ex.call(agent, "end", {}, timeout=bound)), bound)

    try:
        got = await asyncio.wait_for(asyncio.gather(*(one(a) for a in agents), return_exceptions=True), left + 0.5)
    except Exception:  # noqa: BLE001 - out of time: whatever was sent stands; nothing is concluded from it
        return []
    return [a for a, g in zip(agents, got, strict=True) if isinstance(g, dict) and g.get("cancelling")]


async def end_blocks(app: AppCtx, eid: str, *, keep: Iterable[int] = (),
                     budget_s: float = STOP_READ_S + STOP_END_S) -> list[str]:
    """A stop's or teardown's `end()` to the stewards of the session's block records on endpoint `eid` (design §9),
    after the drain the caller checked and before its release: never a campaign's (its own record kind) nor a block
    request the release keeps (`keep`: a handed-off pool's, scheduler_ops.RELEASE_KEEP). Stewards off: nothing (not
    even the ledger is read). The release that follows still runs, and its listing alone says `down`; an `end()`
    refused, timed out or answered changes nothing in the answer. Returns the agents whose `end()` was accepted. Never
    raises."""
    if not app.stewards:
        return []
    kept = {str(n) for n in keep}
    try:
        led = batch.ledger_if_any(app)
        if led is None:
            return []
        refs = [b["ref"] for b in led.open_steward_boxes("block")
                if b["ref"].startswith(f"{eid}/") and b["ref"].split("/", 1)[1] not in kept]
        return await end_stewards(app, "block", refs, budget_s=budget_s)
    except Exception:  # noqa: BLE001 - a ledger or an exchange that failed here: no end(), the release as ever
        return []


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
    (`read_error` says why), the mailbox gone from the exchange included; None: no open mailbox to read."""
    return {"read": True, "failed": False, "gone": False, "none": None}[await _read(app, kind, ref, budget_s=budget_s)]


def _gone(exc: BaseException) -> bool:
    """Is `exc` the exchange saying the mailbox is terminated, or not known to it at all? (Academy's
    MailboxTerminatedError — AgentTerminatedError on a read — or BadEntityIdError.)"""
    try:
        from academy.exception import BadEntityIdError, MailboxTerminatedError
    except ImportError:  # pragma: no cover - academy-py is a required dependency
        return False
    return isinstance(exc, MailboxTerminatedError | BadEntityIdError)


async def _read(app: AppCtx, kind: str, ref: str, *, budget_s: float) -> str:
    """`read`, saying how it went: "read", "failed", "gone" (the mailbox is terminated or unknown on the exchange: a
    close cut off after its terminate, before its box was closed), or "none" (no open mailbox to read)."""
    led = batch.ledger_if_any(app)
    if led is None:
        return "none"
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox") or box.get("closed_at") is not None:
        return "none"
    deadline = time.monotonic() + budget_s
    await _token(app, exchange.TOKEN_MARGIN_S, wait_s=budget_s)   # the login's, when the client's is short
    ex = exchange.exchange_of(app)
    if box.get("exchange") and box["exchange"] != ex.url:
        led.read_result(kind, ref, ok=False, error=f"its mailbox is on another exchange ({box['exchange']})",
                        now=_now())
        return "failed"

    def keep(ev: Any) -> None:
        if (got := clean(ev)) is not None:
            led.hear(kind, ref, got, _now())

    spend = max(0.1, deadline - time.monotonic())   # what is left of the budget: the read's hard bound
    try:   # its own budget a second short of that, so a read that ends on time is never cut
        await asyncio.wait_for(_maybe(ex.read_events(str(box["mailbox"]), keep, budget_s=max(0.1, spend - 1.0))),
                               spend)
    except Exception as exc:  # noqa: BLE001 - a read that failed is no evidence of silence: said, and tried again
        led.read_result(kind, ref, ok=False, error=_why(exc), now=_now())
        return "gone" if _gone(exc) else "failed"
    led.read_result(kind, ref, ok=True, now=_now())
    return "read"


# ---- a live answer ------------------------------------------------------------------------------------------------

Answers = dict[str, tuple[dict[str, Any], float]]   # agent -> (its `status()` answer, our clock when it came)


def _newest(rows: list[dict[str, Any]]) -> str | None:
    """The current run's steward: the one whose `started` we read last (Ledger.stewards_of's order: by when its
    `started` was read, then by when its row was made). A requeued job's earlier runs' stewards come before it."""
    started = [r for r in rows if r.get("started_at") is not None]
    return str(started[-1]["agent"]) if started else None


async def ask(app: AppCtx, kind: str, ref: str, *, budget_s: float | None = None) -> Answers:
    """The record's current steward (`_newest`), if it is up (no `exit` or `ending` read), asked `status()` once
    through the exchange's bounded call (as a swarm's counterparts are called), within `budget_s` (ASK_S, 3 s) in all;
    never call it under app.lock. Any JSON dict back is an answer: the steward is up NOW, which a mailbox read can never
    say (a read after a gap hands over old heartbeats at read time). No answer in time, or an error: absent. Only its
    `host`, `rc` and `ending` are ever read from an answer (`evidence`)."""
    budget = ASK_S if budget_s is None else budget_s
    led = batch.ledger_if_any(app)
    if led is None:
        return {}
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox") or box.get("closed_at") is not None:
        return {}
    rows = led.stewards_of(kind, ref)
    newest = _newest(rows)
    if newest is None or next(r for r in rows if r["agent"] == newest)["state"] != "up":
        return {}
    deadline = time.monotonic() + budget
    await _token(app, exchange.TOKEN_MARGIN_S, wait_s=budget)   # the login's, when the client's is short
    ex = exchange.exchange_of(app)
    left = deadline - time.monotonic()
    if left <= 0.1:
        return {}
    try:
        got = await asyncio.wait_for(_maybe(ex.call(newest, "status", {}, timeout=left)), left)
    except Exception:  # noqa: BLE001 - no answer in time, or an error: no live answer, nothing more
        return {}
    return {newest: (got, _now())} if isinstance(got, dict) else {}


# ---- evidence and its words ---------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Evidence:
    """What one steward of a record allows an answer to say (`value`, one of EVIDENCE), and the facts it quotes:
    `since` its own clock in its `started`; `at` its own clock in the event quoted (its `exit` or `ending`; for
    `reported` and `silent`, its newest event); `heard_at` our clock at the read that took its newest event;
    `read_at` our clock at the read quoted (the `exit`/`ending` read; for `silent`, our last good read) or, from a live
    answer, when it came. `earlier`: an earlier run's steward (a newer one started since: a requeue), never the job's
    current state. `answered`: from its live `status()` answer, not an event read."""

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
    earlier: bool = False
    answered: bool = False


def _int(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def evidence(led: Ledger, kind: str, ref: str, now: float, answers: Answers | None = None) -> list[Evidence]:
    """The record's steward evidence, describing its CURRENT run (`none` alone when there is no steward to speak of: no
    row, no mailbox, no `started` read). The current run's steward is the newest (`_newest`); an earlier run's (a
    requeue) gives only its `exit` or `ending`, marked `earlier`. For the current one: `exited` / `ending` — that event
    read, or its live `status()` answer saying `rc` / `ending` (`answered`); `running` — it answered, saying neither;
    else `unread` — our last read failed, or is older than SILENT_S; `reported` — its events were heard within SILENT_S
    before our last successful read (a read after a gap hands over old events at read time, so this is never
    "running"); `silent` — nothing for SILENT_S before it. Silence counts only after a read of ours that succeeded: a
    sleeping laptop or an exchange outage is our silence, not the steward's."""
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox"):
        return [Evidence("none")]
    read_at, answers, out = box.get("read_at"), answers or {}, []
    rows = led.stewards_of(kind, ref)
    newest = _newest(rows)
    for s in rows:
        base: dict[str, Any] = {"agent": s["agent"], "host": s.get("host"), "native": s.get("native"),
                                "since": s.get("t_started"), "rc": s.get("rc"), "reason": s.get("reason")}
        if s["agent"] != newest:
            if s["state"] in ("exited", "ending"):
                out.append(Evidence(s["state"], **base, at=s.get("t_ended"), read_at=s.get("ended_at"), earlier=True))
            continue   # an earlier run's steward heard no end: its run is over, and it says nothing of now
        if s["state"] in ("exited", "ending"):
            out.append(Evidence(s["state"], **base, at=s.get("t_ended"), read_at=s.get("ended_at")))
        elif s["agent"] in answers:
            said, at = answers[s["agent"]]
            host = said.get("host")
            if isinstance(host, str) and _HOST.match(host):
                base["host"] = host
            ending = said.get("ending") if said.get("ending") in REASONS else None
            base.update(rc=_int(said.get("rc")), reason=ending)
            value = "exited" if base["rc"] is not None else "ending" if ending else "running"
            out.append(Evidence(value, **base, read_at=at, answered=True))
        elif box.get("read_error") or read_at is None or now - float(read_at) > SILENT_S:
            out.append(Evidence("unread", **base))
        elif float(read_at) - float(s.get("last_heard") or 0.0) <= SILENT_S:
            out.append(Evidence("reported", **base, at=s.get("t_last"), heard_at=s.get("last_heard")))
        else:
            out.append(Evidence("silent", **base, at=s.get("t_last"), heard_at=s.get("last_heard"),
                                read_at=float(read_at)))
    return out or [Evidence("none")]


# An `ending`'s reason as the end of the run the scheduler says ended (`_tied`): the job's own end, in familiar words.
REASON_WORDS = {"walltime": "walltime (the SIGTERM at its time limit)",
                "signal": "cancelled (a SIGTERM before its time limit)",
                "end": "cancelled (its own steward's cancel)",
                "script_exited": "its job script exited before the steward reported"}
# …otherwise (the scheduler still lists the job, lags, or ended it otherwise): what reached the steward, never the job's
# end — a SIGTERM before the time limit may be a preemption or a node's loss that the scheduler requeues.
SIGNAL_WORDS = {"walltime": "the SIGTERM at its time limit",
                "signal": "a SIGTERM before its time limit",
                "end": "its own steward's cancel",
                "script_exited": "its job script exited before the steward reported"}
SCHED = ("running", "queued", "ended")
# The scheduler's end that each `ending` reason is: its run is the one that ended (`_tied`).
TIE_WINDOW_S = 900.0   # an event ties to the end the scheduler says only within this before the job's `ended_at`…
TIE_SKEW_S = 120.0     # …or this after it (the steward's clock and ours)
_ENDED_AS = {"walltime": ("TIMEOUT",), "signal": ("CANCELLED",), "end": ("CANCELLED",)}


def _tied(e: Evidence, ended_as: str | None, exit_code: int | None, ended_at: float | None) -> bool:
    """Is this steward's `exit` or `ending` the end of the run the scheduler says ended? The ledger holds no start time
    of the scheduler's current run, so the tie is read from the end itself, and both must hold:
    - WHEN: the event's time (the steward's own clock) is within TIE_WINDOW_S before the job row's `ended_at` (our
      clock when the end was first read, jobs.record_reading: at or after the real end), or at most TIE_SKEW_S after
      it (two clocks). A requeued job's earlier run's end, hours before, never ties (review round 3: run 1 preempted
      on a001, run 2 with no steward cancelled now, read as "cancelled … on a001"). An end first read long after it
      happened (no status for hours) does not tie either: said neutrally — the safe direction;
    - WHAT: an `exit` whose code is the scheduler's exit code; an `ending` whose reason is the scheduler's end
      (walltime: TIMEOUT; a SIGTERM before it, or its own cancel: CANCELLED); `script_exited` whatever the end.
    Anything else — a requeued job whose later run had no steward, a reading that lags, an `exit` rc 143 beside a
    CANCELLED (the scheduler states no exit code then) — is not tied, and is said neutrally."""
    if e.at is None or ended_at is None or not (ended_at - TIE_WINDOW_S <= e.at <= ended_at + TIE_SKEW_S):
        return False
    if e.value == "exited":
        return e.rc is not None and exit_code is not None and e.rc == exit_code
    word = (str(ended_as or "").split() or [""])[0].upper()
    if e.reason == "script_exited":
        return bool(word)
    return word in _ENDED_AS.get(e.reason or "", ())


def words(evs: list[Evidence], *, sched: str = "running", ended_as: str | None = None,
          exit_code: int | None = None, ended_at: float | None = None) -> str:
    """The evidence in an answer's words, first-hand and quoting what was read or answered; "" when it allows nothing
    (none, unread). Every sentence starts "Its steward" and ends "the scheduler's accounting follows.", "the
    scheduler's state above is the record." or (running) "by its own clock)." — the agentic harness's invariant reads
    them so. `sched` is what the scheduler says of the job now (SCHED: running, queued, ended); with `ended`,
    `ended_as` is its end state (the ledger's `sched_state`), `exit_code` its exit code and `ended_at` when its end was
    first read (the job row's: `_tied`). Only `running` evidence
    says the job runs now, and only from a live answer. A steward's `exit` or `ending` is:
    - an earlier run's only on positive evidence of a newer run (a newer steward started: `earlier`);
    - the job's end ("exited 3 …; the scheduler's accounting follows", "cancelled", "walltime") only when the scheduler
      says the job ended AND the event is tied to the run that ended (`_tied`);
    - else said neutrally, as the steward's report at its own clock's time: "the scheduler's state above is the
      record" — never "an earlier run" (a reading that lags is no requeue) and never "cancelled"."""
    out: list[str] = []
    live = sched != "ended"
    for e in evs:
        where = f"on {e.host}" if e.host else "on its node"
        what = SIGNAL_WORDS.get(e.reason or "", "a SIGTERM")
        rc = "with an exit code it could not read" if e.rc is None else str(e.rc)
        kind = "exit" if e.value == "exited" else "ending"
        quote = f"first-hand: its `{kind}`, read {_when(e.read_at)}"
        if e.value in ("exited", "ending") and e.earlier:
            told = f"its command exited {rc}" if e.value == "exited" else what
            out.append(f"Its steward of an earlier run of this job (a newer run's steward has started since) reported "
                       f"{told} at {_when(e.at)} by its own clock {where} ({quote}); the scheduler's state above is "
                       "the record.")
        elif e.value == "running" and live:
            out.append(f"Its steward answered just now: running {where} (first-hand: its `status` answer at "
                       f"{_when(e.read_at)}; it started at {_when(e.since)} by its own clock).")
        elif e.value == "exited" and e.answered:
            also = f"; ending: {what}" if e.reason else ""
            out.append(f"Its steward answered just now: its command exited {e.rc} {where} (first-hand: its `status` "
                       f"answer at {_when(e.read_at)}{also}); the scheduler's accounting follows.")
        elif e.value == "ending" and e.answered:
            out.append(f"Its steward answered just now: ending {where}: {what} (first-hand: its `status` answer at "
                       f"{_when(e.read_at)}); the scheduler's state above is the record.")
        elif e.value in ("exited", "ending") and sched == "ended" and _tied(e, ended_as, exit_code, ended_at):
            why = REASON_WORDS.get(e.reason or "", "a SIGTERM")
            if e.value == "exited":
                also = f"; then ending: {why}" if e.reason in REASON_WORDS else ""
                out.append(f"Its steward reported its command exited {rc} at {_when(e.at)} {where} ({quote}{also}); "
                           "the scheduler's accounting follows.")
            else:
                had = f"; its command had exited {e.rc}" if e.rc is not None else ""
                out.append(f"Its steward reported it ending at {_when(e.at)} {where}: {why} ({quote}{had}); the "
                           "scheduler's accounting follows.")
        elif e.value == "exited":
            also = f"; then {what}" if e.reason in SIGNAL_WORDS else ""
            out.append(f"Its steward reported its command exited {rc} at {_when(e.at)} by its own clock {where} "
                       f"({quote}{also}); the scheduler's state above is the record.")
        elif e.value == "ending":
            had = f"; its command had exited {e.rc}" if e.rc is not None else ""
            out.append(f"Its steward reported it ending at {_when(e.at)} by its own clock {where}: {what} "
                       f"({quote}{had}); the scheduler's state above is the record.")
        elif e.value == "reported" and live:
            out.append(f"Its steward last reported at {_when(e.at)} by its own clock {where} (read "
                       f"{_when(e.heard_at)}); the scheduler's state above is the record.")
        elif e.value == "silent" and live:
            out.append(f"Its steward last reported at {_when(e.at)} by its own clock {where} (read "
                       f"{_when(e.heard_at)}), and nothing since by our read at {_when(e.read_at)}: the scheduler's "
                       "state above is the record.")
    return " ".join(out)


def said(led: Ledger, kind: str, ref: str, *, sched: str = "running", answers: Answers | None = None,
         ended_as: str | None = None, exit_code: int | None = None, ended_at: float | None = None) -> str:
    """The record's steward evidence now, in words (`evidence`, then `words`): "" when it allows nothing. `answers`:
    the live `status()` answers this call had (`ask`); without them no steward reads as running. `ended_as`,
    `exit_code` and `ended_at`: the scheduler's end state, its exit code and when its end was first read (the job
    row's `sched_state`, `exit_code`, `ended_at`), which tie an `exit` or `ending` to the run that ended."""
    return words(evidence(led, kind, ref, _now(), answers), sched=sched, ended_as=ended_as, exit_code=exit_code,
                 ended_at=ended_at)


async def look(app: AppCtx, kind: str, ref: str, *, live: bool, running: bool, budget_s: float = STATUS_S) -> Answers:
    """All a status(job-…) spends on its steward, within ONE budget (STATUS_S, 6 s): while the scheduler lists the job
    (`live`), its mailbox read (READ_S); while it lists it running, one `status()` call to its current steward
    (`ask`, ASK_S); then `close_ended` with what is left. Each step is bounded by the lesser of its own bound and what
    is left; one cut off leaves its box for the next look. Returns the live answers."""
    deadline = time.monotonic() + budget_s

    def left() -> float:
        return deadline - time.monotonic()

    answers: Answers = {}
    led = batch.ledger_if_any(app)
    if live and led is not None and led.steward_box(kind, ref) is not None:
        try:
            await asyncio.wait_for(read(app, kind, ref, budget_s=min(READ_S, left())), max(0.1, left()))
        except Exception:  # noqa: BLE001 - a read cut off: no evidence of anything, read again next time
            pass
        if running and left() > 0.1:
            try:
                answers = await asyncio.wait_for(ask(app, kind, ref, budget_s=min(ASK_S, left())), max(0.1, left()))
            except Exception:  # noqa: BLE001 - no answer in time: no live answer
                answers = {}
    if left() > 0.1:
        await close_ended(app, budget_s=left())
    return answers


# ---- closing ------------------------------------------------------------------------------------------------------

async def close_ended(app: AppCtx, *, budget_s: float = CLOSE_BUDGET_S) -> int:
    """Each open mailbox whose record the scheduler says ended (Ledger.boxes_to_close): one last read, then every
    steward of it and the record's mailbox terminated on the exchange (a gone one: nothing), and the box closed. ONE
    deadline, `budget_s`, holds for all of it, every await inside bounded by the lesser of its own bound and what is
    left: a box whose last read or terminate failed, or was cut off, waits for the next sweep, as does what the budget
    did not reach. Idempotent, and safe after a restart: it reads only the ledger and the exchange. Returns how many it
    closed."""
    led = batch.ledger_if_any(app)
    if led is None or budget_s <= 0:
        return 0
    try:
        boxes = led.boxes_to_close()
    except Exception:  # noqa: BLE001 - a ledger that cannot be read here: nothing to close from it
        return 0
    if not boxes:
        return 0
    deadline, closed = time.monotonic() + budget_s, [0]
    try:
        await asyncio.wait_for(_close_all(app, led, boxes, deadline, closed), budget_s)
    except TimeoutError:
        pass   # cut off at the deadline: what is left waits for the next sweep
    return closed[0]


async def _close_all(app: AppCtx, led: Ledger, boxes: list[dict[str, Any]], deadline: float, closed: list[int]) -> None:
    for b in boxes:
        if deadline - time.monotonic() <= 0:
            return
        try:
            if await _close(app, led, b, deadline):
                closed[0] += 1
        except Exception:  # noqa: BLE001 - a cleanup on the way out of an answer: what failed waits for the next sweep
            continue


async def _close(app: AppCtx, led: Ledger, b: dict[str, Any], deadline: float) -> bool:
    """One box closed: its last read, then its stewards' mailboxes and its own terminated, then `closed_at`. A last
    read that finds the record's mailbox already terminated (or unknown) counts as read: a close cut off after that
    terminate and before `closed_at` finishes here — terminating a gone mailbox again is a no-op — instead of failing
    every later sweep."""
    last = await _read(app, b["kind"], b["ref"], budget_s=max(0.1, min(READ_S, deadline - time.monotonic())))
    if last not in ("read", "gone"):
        return False   # the exchange unreachable: tried again by the next sweep
    ex = exchange.exchange_of(app)
    ids = [s["agent"] for s in led.stewards_of(b["kind"], b["ref"])] + [str(b["mailbox"])]
    bound = max(0.1, min(CALL_TIMEOUT_S, deadline - time.monotonic()))
    got = await asyncio.gather(*(asyncio.wait_for(_maybe(ex.end_mailbox(i)), bound) for i in ids),
                               return_exceptions=True)
    if any(isinstance(g, BaseException) for g in got):
        return False
    led.close_box(b["kind"], b["ref"], now=_now())
    return True
