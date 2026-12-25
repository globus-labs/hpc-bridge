"""Stewards, hpc-bridge's side (vault `Modules/stewards.md`; the design: `Planned/Stewards.md`).

What a steward is: the node program's second role (hpc_bridge.counterpart, `--role steward`), a small Academy agent that
a job hpc-bridge writes starts beside its payload — one line of its frozen job.sh, never a Globus Compute task. It
reports into its record's own mailbox on the exchange: `started` (its host), a `heartbeat` every 30 s, `exit` (the
payload's exit code) and `ending` (a SIGTERM: the walltime, a cancel). It witnesses; the scheduler stays the record,
and the only source of a charge.

This module, for Jobs-mode jobs on SSH routes:
- `place`: whether a job gets a steward, and what that needs — the node program's install (in a login session of its
  own), the exchange token in its 0600 file, the record's mailbox — or why not (`Placement.why_none`). Bounded at 30 s,
  never under app.lock; after 3 placements in a row the exchange itself failed, none tried for 10 min (the breaker:
  `exchange_unavailable`). Called before the job's script is built, since the script is frozen and hashed.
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

…and for a facility endpoint's blocks and pools (a facility's multi-user endpoint, no login shape: step 5):
- `use_facility_block` / `facility_reattach`: the session block's steward key is one per SESSION AND TERMS (the config
  is the user endpoint there): a session's successive blocks on the same terms keep it (this process's own record is
  taken first), concurrent sessions get their own, and a restarted server takes a gone server's key back from its
  record, whatever its own flag. `facility_send_key` is the ONE answer to the key a request will be sent with, which
  the block request and earlier.must_ask both read.
- `into_facility_wire` / `facility_renders`: the snippet's facility form, which waits for the install and the
  credential; placed only where the template renders it as an added line (else `not_rendered`).
- `lay_down_soon`: the credential and the install by ONE function task the user's yes covers, on the block itself,
  once its first worker answered, sent only at an idle moment decided under app.lock at the send; it returns at once.
- `end_facility`: a facility stop's `end()` (stopping._stop_mep, once drained) to each record's newest steward only; a
  facility pool's stop is `mep_pool.MepPool.end`.

…and step 6 (vault `Planned/Stewards.md` §15):
- `rotate` / `ensure_rotation` / `rotate_soon`: while a record that carries a steward is open, or a swarm's job or a
  node job is up (whatever the stewards' flag), the facility home's credential is rewritten once the one this process
  wrote there has under ROTATE_LEFT_S left — over the free login shape on SSH, by one task riding right behind a
  facility block's own answer — so `token_short` is lifted where it rotates (`_cover`). Never a block started, held or
  extended to rotate.
- a job's steward is an agent of its node's ONE shared steward process (hpc_bridge.counterpart `--attach`): `place`
  gives a job `Placement.may_host` (whether it may carry that process) in place of `small`, and arrays get stewards,
  their evidence per task (`evidence(…, array=True)`).

A node job (hpc_bridge.node_job: a scheduler job of hpc-bridge's own that runs the node program) needs the same install,
credential and mailbox, and has no steward: `make_ready` lays them down whatever the stewards' flag, and says why not.

"No steward" is a first-class path. With stewards off (AppCtx.stewards) `place` writes no row and reaches nothing, and
the job's script is byte for byte what it was; with them on, every placement can answer none, and every reader takes
absent evidence as the normal case. Steward evidence never writes a job, block, campaign or envelope row.

The token (the design's §8, B since 2026-12-17): the exchange's consent is OPTIONAL — never part of hpc-bridge's own
Globus login (login.required_scopes), but a second login of its own (login.LoginFlow(exchange=True)), asked once per
server by the first placement that finds no token (`NO_CONSENT`: login_gate.ask_exchange_consent, which never waits for
it), or by authenticate(stewards=True). A steward gets one freshly refreshed access token from the login that consent
stored (login.exchange_token), written into the facility home's 0600 credential file by a function task
(node_install.write_credential). `hand_token` lets a caller hand one in instead (a live test with no hpc-bridge login).
A token is never shown, logged or put in a script.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import re
import time
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from . import exchange, ledger_session, live_work, login, node_install, telemetry
from .config import _parse_hhmmss
from .context import AppCtx, facility_caps, facility_key, facility_meta, facility_uep
from .facility.base import UepContract, uep_of
from .ledger import JOB_LIVE, Ledger
from .sizing import pool_mb

# The footprint rule's floors: the memory a node of the allocation holds, in the scheduler's MB (what --mem asks and
# its limit enforces). A steward PROCESS costs ~80 MB (A5), charged to the allocation it runs in, so it runs only where
# what the user runs there keeps at least 1 GB — the user's call of 2026-12-14 (§13 Q14: ~8 %). "1 GB" counts 1000 MB:
# a site that gives 1 GB a core writes 1000 (Delta's DefMemPerCPU) or 1024 (Slurm's 1G), and either is 1 GB to the
# rule; the 24 MB between them is under a third of the steward. Read against a 1.0 GB floor, Delta's 1000 MB a core (0.9
# GB as the terms say it, 0.977 GB exactly) had left every one-core Delta job without a process to carry its steward
# (the live sweep's dry run, 2026-12-16).
STEWARD_MIN_MEM_MB = 1000     # a job may CARRY its node's shared steward process (step 6)
# A block's own steward process (its worker_init) runs beside the block's worker pool (the manager and its workers,
# sizing.pool_mb), so a block keeps a job's 1000 MB for the user's commands beside that pool, at a small block's two
# workers: 1456 MB (one core of Anvil's 1896 MB passes; one of Delta's or Expanse's 1000 MB does not — ~544 MB beside
# the pool there, 1000 − pool_mb(2), the steward ~15 % of it; those partitions' blocks ask 2000 MB where it is free:
# `PartitionShape.block_memory_mb`). It was 4 GB (§13 Q2's first build), which no one-core block reached.
BLOCK_MIN_MEM_MB = STEWARD_MIN_MEM_MB + pool_mb(2)
# A facility endpoint's block builds the node program's venv itself where the facility home has none yet (its
# lay-down, `lay_down_soon`: academy-py, ~100–300 MB while it builds, inside the block's own allocation). Only at the
# first build's floor, 4 GB a node (2 %); under it, a steward only where the home's venv is known ready, so nothing is
# built there (`facility_builds_ok`, `small_install`: PR #383's review round 1).
BUILD_MIN_MEM_MB = 4096
PLACE_BUDGET_S = 30.0         # the whole placement, at most
BREAKER_FAILURES = 3          # the exchange failing this many placements in a row (no mailbox made: `mailbox`)…
BREAKER_COOL_S = 600.0        # …skips every placement this long (`exchange_unavailable`, at once); then they try again
BREAKER_QUIET_S = 1200.0      # a failure this long after the one before counts afresh: blips days apart never add up
SILENT_S = 90.0              # 3 × the steward's 30 s heartbeat: silence counts past it, after a read that succeeded
HEARD_SKEW_S = 900.0          # `current`'s allowance for the steward's clock against ours: a node clock 15 min off
                              # still counts a live steward (review round 2: at 120 s, ~3 min behind lost `end()`)
READ_S = 3.0                  # status(job-…)'s read of its mailbox, and close_ended's last read
READ_FAIR_S = 2.0             # a read that times out with less than this to run proves nothing (an idle listen is 1 s)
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
# Why a record has no steward (steward_box.why_none). `no_exchange_consent` (NO_CONSENT): no exchange token from the
# login — the user has not given the optional consent (or none could be refreshed); asked once per server
# (login_gate.ask_exchange_consent). `not_rendered`: a facility endpoint whose template cannot carry the steward's
# worker_init as an added line (`facility_renders`). `small_install`: a facility block under BUILD_MIN_MEM_MB whose
# facility home's venv is not known ready — it would build it in its own allocation. `exchange_unavailable`: placed
# while the breaker is open (`_breaker_open`: the exchange failed the placements before).
NO_CONSENT = "no_exchange_consent"
WHY_NONE = ("unreachable", "small", NO_CONSENT, "token_short", "installing", "install_failed", "mailbox",
            "not_rendered", "small_install", "exchange_unavailable")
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
    one handed in) with its expiry. On a facility endpoint: each block's lay-down task (`laid`, by `<endpoint>/<job>`:
    the credential and the install, sent once the block's first worker answered), the last one that landed by endpoint
    (`landed`: the credential's expiry, and the install's answer), and the stewards whose `end()` was accepted
    (`ended`: never called again)."""

    install: dict[str, asyncio.Future[Any]] = field(default_factory=dict)
    install_said: dict[str, str] = field(default_factory=dict)   # by endpoint: the last install's own words, why not
    ready: set[str] = field(default_factory=set)
    token: tuple[str, float | None] | None = field(default=None, repr=False)
    laid: dict[str, asyncio.Future[Any]] = field(default_factory=dict)
    checked: dict[str, asyncio.Future[Any]] = field(default_factory=dict)   # small blocks' check-only lay-downs
    sent: dict[str, Any] = field(default_factory=dict)       # each block's newest task of ours (lay-down, rotation)
    landed: dict[str, tuple[float | None, str]] = field(default_factory=dict)
    ended: set[str] = field(default_factory=set)
    ending: dict[str, float] = field(default_factory=dict)   # block records a stop is ending → until (monotonic)
    # rotation (step 6): by endpoint, when this process last wrote its facility home's credential, and until when the
    # one in place after that is good (`wrote`)
    written: dict[str, tuple[float, float | None]] = field(default_factory=dict)
    rotation: Any = None                                      # the SSH rotation loop's task
    rotating: set[str] = field(default_factory=set)          # facility endpoints with a rotation on its way
    refreshing: Any = field(default=None, repr=False)         # the login refresh in flight (`_token`): one at a time
    telemetry: Any = None                                     # the telemetry's read loop (hpc_bridge.telemetry)
    pruned_at: float | None = None                            # its last prune of the samples (monotonic)
    # the telemetry loop's per-box state: (kind, ref) -> (failures in a row, monotonic time before which it waits), and
    # the boxes whose mailbox the exchange said is gone (never read again by that loop)
    read_backoff: dict[tuple[str, str], tuple[int, float]] = field(default_factory=dict)
    read_gone: set[tuple[str, str]] = field(default_factory=set)
    # the placement's breaker (`_breaker_open`, `_new_mailbox`): placements in a row whose mailbox the exchange itself
    # failed to make, when the last of them failed, and the time (`_now`) before which no placement is tried
    exchange_failures: int = 0
    exchange_failed_at: float = 0.0
    exchange_skip_until: float = 0.0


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


TOKEN_LIFE_S = 172800.0   # the exchange's access token lives 48 h (no refresh token on the node)


def _scale() -> float:
    """1, or — the TEST-ONLY knob (config.steward_test_token_s: a fake-cluster cell's stand-in token) — that token's
    life over the real one's: every steward clock of the token (its margin, the rotation's period and look) shrinks
    with it, so a cell sees rotations in minutes."""
    from .config import steward_test_token_s

    life = steward_test_token_s()
    return life / TOKEN_LIFE_S if life else 1.0


def _margin() -> float:
    """The hour a token must outlive what it covers (exchange.TOKEN_MARGIN_S; scaled by the test knob)."""
    return exchange.TOKEN_MARGIN_S * _scale()


def _stand_in() -> tuple[str, float] | None:
    """TEST ONLY (config.steward_test_token_s): a stand-in exchange token minted here — `hpcb-test.<expiry>.<hex>`,
    which the fake cluster's expiring exchange (agentic/fakecluster/exchange_expiry.py) refuses once its expiry
    passed — living the knob's seconds. None without the knob: never in production."""
    from .config import steward_test_token_s

    life = steward_test_token_s()
    if not life:
        return None
    exp = _now() + life
    return f"hpcb-test.{int(exp)}.{uuid.uuid4().hex}", exp


def _keep_refreshed(loc: Local, fut: asyncio.Future[Any]) -> None:
    """A login refresh landed (`_token`): its token kept when it outlives the one held. Never shown; never raises."""
    try:
        got = None if fut.cancelled() else fut.result()
    except Exception:  # noqa: BLE001 - a refresh that failed: the one held stays
        return
    if isinstance(got, tuple) and got and (loc.token is None or not _short(got, float(loc.token[1] or 0.0))):
        loc.token = got


async def _token(app: AppCtx, cover_s: float, *, wait_s: float) -> tuple[str | None, str | None]:
    """(the exchange token, None) good for `cover_s` more seconds, or (None, why): `no_exchange_consent` (NO_CONSENT) —
    none at all (the stored login holds no consent to the exchange); `token_short` — the one held expires sooner. No
    exchange scope applies (an exchange of the user's own with no auth): (None, None), and none is needed. Refreshed
    from the login (`login.exchange_token`, off the event loop, waited for at most `wait_s`) only when the one held does
    not cover. A refresh the wait cuts
    short is not dropped: it runs on (one at a time, `Local.refreshing`) and its token is kept when it lands
    (`_keep_refreshed`), so a caller with a short wait — a facility rotation's 10-s ride — finds it next time. (The
    test-only knob's stand-in, minted here, in place of the login's: `_stand_in`.)"""
    loc = local(app)
    stand_in = _stand_in() is not None
    if exchange.exchange_scope() is None and not stand_in:
        return None, None
    until = _now() + cover_s
    if loc.token is None or _short(loc.token, until):
        got = _stand_in() if stand_in else None
        if not stand_in:
            if loc.refreshing is None or loc.refreshing.done():
                loc.refreshing = app.reconciler.start("steward token refresh", asyncio.to_thread(login.exchange_token),
                                                      awaited=True)
                loc.refreshing.add_done_callback(lambda f: _keep_refreshed(loc, f))
            try:
                got = await asyncio.wait_for(asyncio.shield(loc.refreshing), max(0.1, wait_s))
            except Exception:  # noqa: BLE001 - no fresh token in time: the one held, if any, decides
                got = None
        if got is not None and (loc.token is None or not _short(got, float(loc.token[1] or 0.0))):
            loc.token = got
    if loc.token is None:
        return None, NO_CONSENT
    if _short(loc.token, until):
        return None, "token_short"
    return loc.token[0], None


# ---- placement ----------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Placement:
    """A placement's answer: the record's mailbox (a steward starts beside the job), or why there is none. Both None:
    stewards are off, and nothing was written. `may_host` (a job's, step 6): the job may carry its node's ONE shared
    steward process (the footprint rule); False, its steward is an agent of a process another job of the user's carries
    on that node, and waits for one."""

    mailbox: str | None = None
    why_none: str | None = None
    may_host: bool = True


def bind_facility(fac: Any, on: bool) -> Any:
    """A facility as a server binds it (its startup pin, connect_facility, a stop's scratch context): its compute blocks
    ask their partition's block memory (`block_memory`: Delta's and Expanse's 2000 MB on a one-core block, D1 of PR
    #383) only with stewards on — the memory exists so a steward fits beside the block's pool; off, every block, its
    terms and its facility config are byte for byte what they were (review round 2, F6). The flag is read once, at
    server start (server.STEWARDS). Returns `fac`."""
    uep_of(fac).ask_block_memory(on)
    return fac


def node_memory_mb(*, whole_node: bool | None, memory_gb: float | None, cores: int | None,
                   shape: Any) -> float | None:
    """The memory a node of the allocation holds, as the footprint rule reads it, in the scheduler's MB: a whole node,
    the partition's node; a memory stated (asked of the scheduler), the MB it is asked as (resources.mem_mb); else the
    partition's default for its cores, exactly (resources.default_memory_mb — never the one-decimal GB the terms say).
    No cores stated counts one: an allocation holds at least one core, so at least one core's default (a facility
    endpoint's template default — Anvil's and Delta's facility routes send one core — is read so). None: not known."""
    from .resources import default_memory_mb, mem_mb

    if whole_node is True:
        node = getattr(shape, "memory_gb", None)
        return float(node) * 1024 if node else None
    if memory_gb:
        return float(mem_mb(float(memory_gb)))
    mb = default_memory_mb(int(cores or 1), shape)
    return float(mb) if mb is not None else None


def floor_mb(*, block: bool = False) -> float:
    """The footprint rule's floor: a block's own process BLOCK_MIN_MEM_MB; a job's carrier STEWARD_MIN_MEM_MB, or the
    test-only knob (HPC_BRIDGE_STEWARD_TEST_HOST_GB, in GB of 1000 MB as the floor counts them; None in every real
    use)."""
    from .config import steward_test_host_gb

    if block:
        return float(BLOCK_MIN_MEM_MB)
    knob = steward_test_host_gb()
    return float(STEWARD_MIN_MEM_MB) if knob is None else knob * 1000


def footprint_ok(*, whole_node: bool | None, memory_gb: float | None, cores: int | None, shape: Any,
                 block: bool = False) -> bool:
    """The footprint rule: whole nodes, or a node's memory (`node_memory_mb`: `memory_gb` when stated, else the
    partition's default for its cores, exactly) at least the floor (`floor_mb`). Unknown counts as small.

    What it decides (step 6, design §15): a steward process costs its node ~80 MB once, plus ~0.09 MB for each agent it
    serves (A5), and the scheduler charges that process to the allocation it runs in.
    - A JOB always gets its steward, an agent of its node's shared process (~0.09 MB); the rule says only whether it may
      CARRY that process (`Placement.may_host`): STEWARD_MIN_MEM_MB, 1000 MB (the user's call, 2026-12-14) — the
      process is ~8 % of the smallest job that may carry it, ~4 % of a 1896 MB one-core slice on Anvil.
    - A BLOCK (`block`: its own steward process, its worker_init) needs BLOCK_MIN_MEM_MB, a job's floor beside the
      block's own worker pool (1456 MB): under it, none (`small`)."""
    if whole_node is True:
        return True
    mb = node_memory_mb(whole_node=whole_node, memory_gb=memory_gb, cores=cores, shape=shape)
    return mb is not None and mb >= floor_mb(block=block)


def _node_exchange(app: AppCtx) -> str | None:
    """The registry's `node_exchange` for the bound facility (an SSH route's profile, or a facility endpoint's own):
    direct | proxy | none; None unknown (try)."""
    v = facility_meta(app).node_exchange
    return v if v in ("direct", "proxy", "none") else None


async def place(app: AppCtx, kind: str, ref: str, *, walltime_s: float, footprint_ok: bool,
                token: tuple[str, float | None] | None = None) -> Placement:
    """Whether record (`kind`, `ref`) gets a steward, asked in order and stopping at the first "none": stewards on;
    the facility's compute nodes can reach the exchange (`node_exchange` none: `unreachable`; unknown: try); the mode's
    rule (a block or campaign under the footprint rule: `small`; a job under it still gets one, an agent of its node's
    shared process it may not carry: `Placement.may_host`); an exchange token good until the next rotation can replace
    it, plus an hour (`no_exchange_consent` — the optional consent then asked once per server, never waited for:
    login_gate.ask_exchange_consent —, `token_short`: `_cover`); the node program installed on the facility home, in the
    stewards' own login session (`installing`, `install_failed`); the token in its 0600 file (`install_failed`), written
    by every placement; the record's mailbox (`mailbox`). After BREAKER_FAILURES placements in a row the exchange
    itself failed (`_new_mailbox`), none of the last three steps is tried for BREAKER_COOL_S (`exchange_unavailable`,
    at once: the breaker). Every answer but
    "stewards off" writes the record's steward_box row, and a mailbox starts this process's rotation
    (`ensure_rotation`). Bounded at PLACE_BUDGET_S in all; never call it under app.lock. `token`: one handed in
    (`hand_token`)."""
    got = await prepare(app, kind, walltime_s=walltime_s, footprint_ok=footprint_ok, token=token)
    if not app.stewards:
        return got
    try:
        ledger_session.ledger_of(app).add_steward_box(kind, ref, mailbox=got.mailbox, why_none=got.why_none, now=_now(),
                                                      exchange=exchange.exchange_of(app).url if got.mailbox else None)
    except Exception:  # noqa: BLE001 - a row that could not be written: no steward, as the record says nothing of one
        return Placement(None, "mailbox") if got.mailbox else got
    if got.mailbox:
        ensure_rotation(app)
    return got


async def prepare(app: AppCtx, kind: str, *, walltime_s: float, footprint_ok: bool,
                  token: tuple[str, float | None] | None = None, facility: bool = False, rendered: bool = True,
                  needs_landed: bool = False, builds: bool = True) -> Placement:
    """`place`'s answer, with no row written: for a record whose ref is not known yet — a block's request, drawn
    under app.lock (`use_block` writes its row), a campaign's id (work_queue._record_open writes it). Stewards off:
    `Placement()`, nothing reached. Bounded at PLACE_BUDGET_S; never call it under app.lock.

    `facility`: a facility endpoint's block or pool (no login shape there). `rendered` False: its template cannot carry
    the steward's worker_init (`not_rendered`, the mode's rule, `facility_renders`). There is no install or credential
    step: both come later, by one confirmed task on the block itself (`lay_down_soon`), and the steward waits for them.
    `needs_landed` (a facility pool, which sends no such task of its own): the install and a credential covering the
    walltime and an hour must have landed by this process's last lay-down on this endpoint, else `installing`.
    `builds` False (a facility session block, `facility_builds_ok`): its lay-down would build the venv in a block
    under BUILD_MIN_MEM_MB — `small_install`."""
    if not app.stewards:
        return Placement()
    if token is not None:
        hand_token(app, *token)
    return await _placed(app, kind, walltime_s=walltime_s, footprint_ok=footprint_ok, facility=facility,
                         rendered=rendered, needs_landed=needs_landed, builds=builds)


async def _placed(app: AppCtx, kind: str, *, walltime_s: float, footprint_ok: bool, **rules: bool) -> Placement:
    """`_place` within PLACE_BUDGET_S. Out of time, or a step that raised: no mailbox, and why is the step it was on."""
    step = ["unreachable"]
    try:
        return await asyncio.wait_for(_place(app, kind, walltime_s=walltime_s, footprint_ok=footprint_ok, step=step,
                                             **rules), PLACE_BUDGET_S)
    except Exception:  # noqa: BLE001 - said by its step
        return Placement(None, step[0])


@dataclass(frozen=True)
class Ready:
    """Whether a node job can be submitted (`make_ready`). ready: the program and its credential are in the facility
    home, and `mailbox` is the job's own, the caller's to end if it submits none. installing: the program's first
    install there still runs: ask again. no_consent: the user has not given the optional consent to the exchange, or
    has taken it back. failed: `why`, in words; another try may do better."""

    state: Literal["ready", "installing", "no_consent", "failed"]
    mailbox: str | None = None
    why: str = ""


_NOT_READY = {
    "unreachable": "the exchange this server uses cannot be reached from the facility's nodes",
    "exchange_unavailable": "the exchange made no mailbox the last times it was asked; it is asked again in some "
                            "minutes",
    "token_short": "the exchange token of hpc-bridge's login runs out too soon for this job",
    "install_failed": "the node program, or its credential, could not be put in the facility home",
    "mailbox": "the exchange made no mailbox for the job",
}


async def make_ready(app: AppCtx, *, walltime_s: float) -> Ready:
    """What a node job of `walltime_s` needs before its script is written: the node program installed in the bound
    facility's home (an SSH route: over the free login shape), the exchange token in its credential file, and a mailbox
    of the job's own on the exchange. As a steward's placement, whatever `app.stewards` says, and it writes no row. With
    stewards off nobody is asked for a consent that is missing: the caller says so. Bounded at PLACE_BUDGET_S, and one
    look at the consent where there is no token; never call it under app.lock."""
    got = await _placed(app, "job", walltime_s=walltime_s, footprint_ok=True)
    match got.why_none:
        case None:
            return Ready("ready", got.mailbox)
        case "installing":
            return Ready("installing", why="the node program is still being installed in the facility home")
        case "no_exchange_consent":
            return await _no_consent(app)
        case why:
            words = _NOT_READY.get(why, why)
            said = local(app).install_said.get(app.state.endpoint_id or "") if why == "install_failed" else None
            return Ready("failed", why=f"{words}: {said}" if said else words)


async def consent(app: AppCtx) -> Ready | None:
    """What stands between the user and a node job for want of an exchange token, asked before a job is offered:
    no_consent, or failed (Globus Auth gave none just now). None: there is a token, or none is needed. Bounded at
    CALL_TIMEOUT_S twice; never call it under app.lock."""
    _token_now, why = await _token(app, 0.0, wait_s=CALL_TIMEOUT_S)
    return await _no_consent(app) if why == NO_CONSENT else None


async def _no_consent(app: AppCtx) -> Ready:
    """There is no exchange token: for want of the user's consent, or because Globus Auth gave none just now."""
    from . import login_gate

    late = local(app).refreshing
    if late is not None and not late.done():
        return Ready("failed", why="Globus Auth has not given the exchange token yet")
    if app.exchange_flow is not None:
        try:
            state, _ = await asyncio.wait_for(login_gate.consent_state(app.exchange_flow), CALL_TIMEOUT_S)
        except Exception:  # noqa: BLE001 - it could not be looked at
            state = "unchecked"
        if state in ("works", "unchecked"):
            return Ready("failed", why="Globus Auth gave no exchange token just now")
    return Ready("no_consent", why="hpc-bridge holds no consent of the user's to the Academy exchange")


# ---- the placement's breaker ---------------------------------------------------------------------------------------
#
# In an exchange outage every placement spends up to its budget on a mailbox the exchange never makes, and every submit
# and block waits for it. So, per process: once BREAKER_FAILURES placements in a row failed at the exchange itself,
# placements are skipped for BREAKER_COOL_S — `exchange_unavailable` at once, the job or block going ahead with no
# steward, as for any other reason — and then tried again: a mailbox made closes the breaker, one more failure opens it
# for another cool-down (while the exchange stays down, one placement in each tries it). Only the exchange's own
# failure counts (`_new_mailbox`): its call raised, or timed out with its whole CALL_TIMEOUT_S — never a call cut short
# by the placement's own budget (a slow credential write before it, review round 1), nor a placement that answers
# before it (`small`, `consent`, `installing`, …). "In a row": a failure more than BREAKER_QUIET_S after the one before
# counts afresh, so blips days apart never add up (and one right after a cool-down is still in a row).

def _breaker_open(app: AppCtx) -> bool:
    return _now() < local(app).exchange_skip_until


async def _new_mailbox(app: AppCtx, kind: str, wait_s: float) -> str:
    """The record's mailbox on the exchange (a UUID: it goes into job.sh), within `wait_s` — CALL_TIMEOUT_S, or less
    when that is all the placement has left — kept on the breaker: a mailbox made closes it; the exchange's own failure
    counts toward opening it. Raises as the call did."""
    loc = local(app)
    try:
        box = str(uuid.UUID(str(await asyncio.wait_for(_maybe(exchange.exchange_of(app).new_mailbox(kind)), wait_s))))
    except TimeoutError:
        if wait_s >= CALL_TIMEOUT_S:   # it had its whole call: the exchange did not answer
            _breaker_failed(loc)
        raise
    except Exception:
        _breaker_failed(loc)
        raise
    loc.exchange_failures, loc.exchange_skip_until = 0, 0.0   # closed: count and cool-down (review round 2)
    return box


def _breaker_failed(loc: Local) -> None:
    now = _now()
    loc.exchange_failures = loc.exchange_failures + 1 if now - loc.exchange_failed_at <= BREAKER_QUIET_S else 1
    loc.exchange_failed_at = now
    if loc.exchange_failures >= BREAKER_FAILURES:
        loc.exchange_skip_until = now + BREAKER_COOL_S


def _cover(walltime_s: float, *, rotates: bool) -> float:
    """How long the token a placement writes must last (step 6). Where hpc-bridge rotates the facility home's
    credential — every SSH record (over the free login shape), and a facility endpoint's session block (by a task
    riding behind the block's own answers) — only until the next rotation can replace it: the walltime, at most the
    rotation's period (ROTATE_LEFT_S), plus an hour. A facility pool sends no task of its own, so nothing rotates for
    it: the walltime plus an hour, as before step 6 — its `token_short`."""
    return (min(walltime_s, ROTATE_LEFT_S * _scale()) if rotates else walltime_s) + _margin()


async def _place(app: AppCtx, kind: str, *, walltime_s: float, footprint_ok: bool, step: list[str],
                 facility: bool = False, rendered: bool = True, needs_landed: bool = False,
                 builds: bool = True) -> Placement:
    deadline = time.monotonic() + PLACE_BUDGET_S

    def left() -> float:
        return max(0.1, deadline - time.monotonic())

    if _node_exchange(app) == "none":
        return Placement(None, "unreachable")
    if facility and not rendered:
        return Placement(None, "not_rendered")
    if not footprint_ok and kind != "job":   # a job's steward is an agent of its node's shared process (step 6)
        return Placement(None, "small")
    if facility and not builds:              # never a venv built in a small facility block (review round 1, #383)
        return Placement(None, "small_install")
    if _breaker_open(app):                   # the exchange failed the placements before: none tried for a while
        return Placement(None, "exchange_unavailable")
    may_host = footprint_ok if kind == "job" else True
    step[0] = NO_CONSENT
    tok, why = await _token(app, _cover(walltime_s, rotates=not (facility and needs_landed)), wait_s=left())
    if why == NO_CONSENT:
        # the optional consent, asked once per server and never waited for: this record goes on without a steward. A
        # placement the budget cuts short does not cut the ask short; its words then ride a later answer.
        from . import login_gate

        await asyncio.shield(app.reconciler.start("ask for the stewards' consent", login_gate.ask_exchange_consent(app),
                                                  awaited=True))
    if why is not None:
        return Placement(None, why)
    if facility:
        if needs_landed and not _landed_covers(app, walltime_s + _margin()):
            return Placement(None, "installing")
        step[0] = "mailbox"
        return Placement(await _new_mailbox(app, kind, min(CALL_TIMEOUT_S, left())), None)
    step[0] = "installing"
    if (why := await _install(app, deadline)) is not None:
        return Placement(None, why)
    step[0] = "install_failed"
    if tok is not None:   # written by EVERY placement: see `_credential`
        await _credential(app, tok, wait_s=left())
    step[0] = "mailbox"
    return Placement(await _new_mailbox(app, kind, min(CALL_TIMEOUT_S, left())), None, may_host)


async def _install(app: AppCtx, deadline: float) -> str | None:
    """None once the node program is installed on the bound endpoint's facility home (this process remembers it);
    else `installing` (still running when the placement's time is up: the next placement waits on the same call) or
    `install_failed`. The call is this process's own task, so a placement that runs out of time never cancels it."""
    from . import swarm_sched

    eid = app.state.endpoint_id or ""
    loc = local(app)
    loc.install_said.pop(eid, None)
    if eid in loc.ready:
        return None
    task = loc.install.get(eid)
    if task is None:
        task = loc.install[eid] = app.reconciler.start(
            "steward install", swarm_sched.install(app, exchange.exchange_of(app).url, STEWARD_SESSION),
            key=eid, awaited=True)
    done, _ = await asyncio.wait({task}, timeout=max(0.0, deadline - time.monotonic()))
    if not done:
        return "installing"
    loc.install.pop(eid, None)
    try:
        laid = task.result()
    except Exception as exc:  # noqa: BLE001 - the install call itself failed: nothing installed
        loc.install_said[eid] = _why(exc)
        return "install_failed"
    if laid is None:
        loc.ready.add(eid)
        return None
    loc.install_said[eid] = laid[1]
    return "installing" if laid[0] == "running" else "install_failed"


async def _credential(app: AppCtx, tok: str, *, wait_s: float) -> None:
    """The token into the facility home's 0600 credential file (node_install.write_credential). Sent by every
    placement, never skipped on this process's memory of an earlier write: the file is ONE per facility home, and a
    swarm's submit (swarm_sched.lay_down) or another server on the same facility writes its own token into it. The
    write keeps one in place that expires later (counterpart.write_secret). It costs one function task on the free
    login shape, and what runs on the nodes reads a rewritten file again, so each placement refreshes them too. Its
    expiry goes beside it (credential.exp: no node uses one past it). Raises when it was not written. Until when the
    home's credential is now good is what the rotation's clock counts from (`wrote`)."""
    held = local(app).token
    exp = held[1] if held is not None and held[0] == tok else None
    wrote(app, await asyncio.wait_for(node_install.write_credential(app, tok, exp), wait_s) or exp)


def wrote(app: AppCtx, until: float | None) -> None:
    """This process just wrote the bound endpoint's facility home's credential, or found one there good for longer:
    the one in place now is good until `until` (None: not known). Kept in `Local.written`, for `rotation_due`."""
    if app.state.endpoint_id:
        local(app).written[app.state.endpoint_id] = (_now(), until)


# ---- rotation: the facility home's credential rewritten within every 24 h (step 6) ---------------------------------
#
# The nodes' credential is ONE access token for the exchange, 48 h, with no refresh token on the node. While something
# up uses it (`_credential_in_use`: with stewards on, a record that carries a steward — a job, a block, a campaign,
# its mailbox open; whatever the flag, a swarm whose job is submitted and that is not closed, and a node job that is
# not over: NODE_JOB_SOURCES), hpc-bridge rewrites the facility home's 0600 credential and its `credential.exp` once
# the one it last saw there has less than ROTATE_LEFT_S left — with a fresh 48 h token, every ~20 h — and what runs on
# the nodes reads the rewritten file (counterpart.CredentialWatch); an agent whose token lapsed meanwhile (a laptop
# asleep past its life) is refused by the exchange, waits, and goes on as the same agent once the new one is in place
# (counterpart.run_through_refusals): silent in between, never `down`. The fresh token is the login's (`_token`: the
# optional consent the user gave), and the rotation never asks for it. Without one a look answers
# `no_exchange_consent`: a swarm then runs on its own sign-in's token, which outlives it (swarm_sched._token_for).
# Never a block started, held or extended to rotate:
# - an SSH route: a function task on the free login shape (node_install.write_credential), by this process's loop
#   (`ensure_rotation`: every ROTATE_TICK_S while one of them is up), only while the login shape is up (it never
#   brings it up);
# - a facility endpoint (no login shape): a function task to the session's block, riding at most ROTATE_RIDE_S behind
#   the block's own answer to a command of ours (`rotate_soon`, from commands._dispatch_counted): the block is up then
#   (it starts none), the task returns at once (it holds none), and the block's idle release moves by those seconds at
#   most, once a day. A facility POOL sends no task of its own: nothing rotates for it (its `token_short`, `_cover`).

ROTATE_LEFT_S = 28 * 3600.0    # the home's credential is rewritten once the one last seen there has less than this left
ROTATE_EVERY_S = 20 * 3600.0   # …or, its expiry unknown, once it is this old: within every 24 h either way
ROTATE_TICK_S = 900.0          # the SSH rotation loop looks this often
ROTATE_RIDE_S = 10.0           # a facility rotation goes at most this long after the block answered a command of ours
ROTATE_SEND_S = 120.0          # the rotation's write, at most


def rotation_due(app: AppCtx, eid: str, now: float | None = None) -> bool:
    """Is endpoint `eid`'s facility home due a new credential: this process wrote none there yet (a restarted server
    writes at once), or none since a new login (the one there may be another identity's, or revoked), or the one in
    place after its last write has less than ROTATE_LEFT_S left (its expiry unknown: it is ROTATE_EVERY_S old). The test
    knob scales both."""
    got = local(app).written.get(eid)
    if got is None:
        return True
    t = _now() if now is None else now
    at, exp = got
    return (t - at >= ROTATE_EVERY_S * _scale()) if exp is None else (float(exp) - t < ROTATE_LEFT_S * _scale())


def _needs_token() -> bool:
    """An exchange token applies (an exchange with no auth needs none: nothing to rotate)."""
    return exchange.exchange_scope() is not None or _stand_in() is not None


def _login_up(app: AppCtx, eid: str) -> bool:
    """The free login shape is up on endpoint `eid` (as commands._not_up_for_read reads it): a rotation never brings it
    up."""
    rt = app.shapes.get("login")
    return (app.state.endpoint_id == eid and rt is not None and rt.runner is not None and not rt.runner_stale
            and rt.block.warm_confirmed_at is not None)


def _swarm_up(led: Any, eid: str) -> bool:
    """A swarm of endpoint `eid` has its job submitted and is not closed: its nodes reach the exchange with the facility
    home's credential too."""
    return any(r["endpoint_id"] == eid and r["job_id"] not in (None, "submitting")
               for r in led.swarms(states=("open", "closing")))


# The ledger's jobs that may run the node program with neither a steward nor a swarm's record to say so (job.source)
NODE_JOB_SOURCES = ("campaign_block", "pool_block")


def _node_job_up(led: Any, facility: str) -> bool:
    """A node job (NODE_JOB_SOURCES) at `facility` may run, or start yet, whichever endpoint it was submitted beside:
    such a job outlives its endpoint, and reads the facility home's one credential. A session's block is one where its
    row has a mailbox; without, it is a pilot of its endpoint's."""
    return any((led.envelope(j["envelope_id"]) or {}).get("facility") == facility
               for j in led.jobs(states=JOB_LIVE)
               if j["source"] in NODE_JOB_SOURCES and (j["source"] != "pool_block" or j.get("mailbox")))


def _credential_in_use(app: AppCtx) -> bool:
    """Something up beside the bound endpoint reaches the exchange with its facility home's credential: a swarm's job or
    a node job, whatever the stewards' flag; with stewards on, a record that carries a steward (with them off, one an
    earlier process left open is no reason). A ledger that cannot be read here: nothing known."""
    eid = app.state.endpoint_id
    if not eid:
        return False
    try:
        led = ledger_session.ledger_if_any(app)
        return led is not None and (bool(app.stewards and led.open_steward_records(eid)) or _swarm_up(led, eid)
                                    or _node_job_up(led, facility_key(app)))
    except Exception:  # noqa: BLE001 - never raises: the rotation's next look, or start, reads it again
        return False


async def rotate(app: AppCtx) -> str:
    """One look of the SSH rotation (`ensure_rotation`): `none` — nothing to rotate for (no endpoint bound, a facility
    endpoint, no token applies, or nothing up there uses the credential, `_credential_in_use`: the loop ends); `fresh`
    — the credential in the home is not due (`rotation_due`); `rotated` — a fresh token sent (one in place good for
    longer is kept); or why not now (`down`: the login shape is not up; `no_exchange_consent`, `token_short`: no token
    to write; `failed`): tried again at the next look. Never under app.lock; never raises."""
    eid = app.state.endpoint_id
    if not eid or not facility_caps(app).has_login_channel or not _needs_token() or not _credential_in_use(app):
        return "none"
    if not rotation_due(app, eid):
        return "fresh"
    if not _login_up(app, eid):
        return "down"
    tok, why = await _token(app, (ROTATE_LEFT_S + 3600.0) * _scale(), wait_s=PLACE_BUDGET_S)
    if why is not None or tok is None:
        return why or "failed"
    try:
        await _credential(app, tok, wait_s=ROTATE_SEND_S)
    except Exception:  # noqa: BLE001 - not written now: tried again at the next look
        return "failed"
    return "rotated"


def cancel_requested() -> bool:
    """Whether the running task was asked to stop. Python 3.11's `asyncio.wait_for` (and `shield` under it) can swallow
    a cancel that lands just as the future it waits on finishes — it returns that result instead (3.12 rebuilt it on
    `asyncio.timeout`) — and a shutdown cancels each task once. So each background loop here asks this before it waits
    again: otherwise, on 3.11, a stopping server (or a test's event loop) waits out the loop's next tick — up to
    ROTATE_TICK_S — before it can exit."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def ensure_rotation(app: AppCtx) -> None:
    """This process's SSH rotation loop — started by a placement that made a mailbox, by a swarm's submit
    (swarm_sched) or a node job's (node_job), and at bind (server connect_facility): `rotate` on every facility of the
    session, every ROTATE_TICK_S (scaled by the test knob), until each answers `none` (nothing up to rotate for; the
    next placement or submit starts it again). Never started with stewards off and neither a swarm's job nor a node job
    up on them (`_credential_in_use`), nor with `batch_autoloop` off (tests drive `rotate` themselves).
    Its callers start the telemetry's reads too (`telemetry.ensure_reads`: with telemetry on, every live record's
    mailbox read once a minute), on the same occasions."""
    telemetry.ensure_reads(app)
    if not app.batch_autoloop or not (app.stewards or any(_credential_in_use(on) for on in app.views())):
        return
    loc = local(app)
    if loc.rotation is not None and not loc.rotation.done():
        return

    async def run() -> None:
        while True:
            looks = []
            for on in app.views():
                try:
                    looks.append(await rotate(on))
                except Exception:  # noqa: BLE001 - a failed look is the next one's
                    looks.append("failed")
            if all(how == "none" for how in looks) or cancel_requested():
                return
            await asyncio.sleep(max(1.0, ROTATE_TICK_S * _scale()))

    # (None from a synchronous caller: the next placement or bind starts it)
    loc.rotation = app.reconciler.start_or_none("steward rotation", run())


def rotate_soon(app: AppCtx, shape: str, rt: Any) -> None:
    """A facility endpoint's block just answered a command of ours (commands._dispatch_counted, under app.lock): with
    stewards on, a steward key in its config, its lay-down answered (`lay_down_done`: nothing of ours queued there) and
    the home's credential due (`rotation_due`), a fresh token goes to the block as ONE function task
    (counterpart.write_secret: the credential and its expiry), sent only if the block is idle within ROTATE_RIDE_S of
    that answer (`_send_when_idle`) — else at its next answer. Scheduled, never awaited here. One at a time per
    endpoint."""
    if not app.stewards or shape == "login" or facility_caps(app).has_login_channel or not _needs_token():
        return
    uec = getattr(rt, "user_endpoint_config", None) or {}
    eid, job = app.state.endpoint_id, getattr(getattr(rt, "block", None), "job", None)
    if not isinstance(uec.get(KEY), Mapping) or not eid or not job or eid in local(app).rotating:
        return
    if f"{eid}/{job}" not in local(app).laid or not lay_down_done(app, eid, str(job)) or not rotation_due(app, eid):
        return
    if not callable(getattr(rt.runner, "submit_function", None)):
        return
    loc = local(app)
    loc.rotating.add(eid)
    until = time.monotonic() + ROTATE_RIDE_S   # from the block's answer: the ride never goes later than this
    fut = app.reconciler.start_or_none("steward credential write",
                                       _rotate_facility(app, shape, rt, eid, str(job), until), key=eid)
    if fut is None:   # the server is closing
        loc.rotating.discard(eid)
        return
    fut.add_done_callback(lambda _f: loc.rotating.discard(eid))


async def _rotate_facility(app: AppCtx, shape: str, rt: Any, eid: str, job: str, until: float) -> str:
    """`rotate_soon`'s task: the token (refreshed when short), the write sent at an idle moment before `until` (its
    ride's deadline, taken when the block answered: ROTATE_RIDE_S after it — the refresh and the send both inside it;
    `_send_when_idle`, its future kept as the block's newest task of ours: a stop's drain waits for it), its answer
    awaited at most ROTATE_SEND_S. Returns `rotated`, or why not (`no_exchange_consent`, `token_short`, `not_sent`,
    `failed`, `pending`). Never raises; the token is never shown."""
    from . import counterpart

    try:
        # a refresh the ride cuts short goes on in the background, and lands for the next answer's ride (`_token`)
        tok, why = await _token(app, (ROTATE_LEFT_S + 3600.0) * _scale(), wait_s=until - time.monotonic())
        if why is not None or tok is None:
            return why or "failed"
        held = local(app).token
        exp = held[1] if held is not None and held[0] == tok else None
        fut = await _send_when_idle(app, shape, rt, job, counterpart.write_secret,
                                    (f"{node_install.COUNTERPART_DIR}/credential", tok, exp,
                                     await exchange.token_owner(app)), until, keep=f"{eid}/{job}")
    except Exception:  # noqa: BLE001 - never sent: nothing of it is out
        return "failed"
    if fut is None:
        return "not_sent"
    try:
        got = await asyncio.wait_for(asyncio.to_thread(fut.result, ROTATE_SEND_S), ROTATE_SEND_S + 5.0)
    except (TimeoutError, concurrent.futures.TimeoutError):
        return "pending"
    except Exception:  # noqa: BLE001 - the task failed: it is done, nothing of it is out
        return "failed"
    until_t = node_install.good_until(got, exp)
    local(app).written[eid] = (_now(), until_t)
    if eid in local(app).landed:
        local(app).landed[eid] = (until_t, local(app).landed[eid][1])
    return "rotated"


# ---- a compute block's steward: its worker_init snippet -----------------------------------------------------------

BLOCK_WAIT_S = 15   # after a SIGTERM, the most a block's batch shell waits for its steward's report (as job.sh's)


LAID = "laid"   # a facility lay-down's marker: in the block's own job directory, and the home's (counterpart.lay_down)


def shipped_sha() -> str:
    """The sha256 of the node program this build ships (node_install.shipped): what a lay-down checks is in place on
    the facility home before it marks the block laid (counterpart.lay_down)."""
    import hashlib

    return hashlib.sha256(node_install.shipped()).hexdigest()


def snippet(mailbox: str, record: str, walltime_s: float, *, wait: bool = False) -> str:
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
    - the steward, ONE simple command before `&`, so it is a direct child of the batch shell (PDEATHSIG:
      `node-python` execs its node's venv's Python); the text ends with `& :`, so the `; ` and the config's own
      worker_init after it parse (A4). On a node none of the facility home's venvs runs on it starts nothing:
      steward.log says why, and `refused.<host>.json` beside it (node_install).

    A plain Slurm scancel gives no TERM first: it kills the step's processes at once (live on Anvil, 2026-12-14; it is
    how parsl idle-releases a block, how a stop's release cancels it, and what a steward's own `end()` runs). Then the
    steward reports nothing and nothing here waits: the record of a cancel is the scheduler's, and on a stop the
    steward's `end()` answer, `cancelling <job>`, is the first-hand word.

    No proxy here: counterpart.json gives the steward its own (the workers never get it). The text passes the facility
    templates' rules (`snippet_problems` in tests/test_stewards_blocks.py): unchanged by JSON escaping, no quote, brace,
    `#`, `: ` or backslash, no leading YAML indicator — which is why the exit step is a function whose body is an `if`
    (a brace group is not allowed). Raises ValueError for a mailbox that is not a UUID, a record that is not a plain
    label, or a walltime under a second.

    `wait` (a facility endpoint's block: `into_facility_wire`): there the node program's install and the credential
    arrive by a task on the block itself, after its first worker answered (`lay_down_soon`), so the first block on a
    facility home starts before they land. The steward is then started by a function whose body is an `if`
    (`__hpcb_s`), run in the background: it waits, `sleep 5` at a time, for a lay-down marker (`LAID`) that
    counterpart.lay_down writes only once its install answered READY with the shipped counterpart.py in place by its
    sha256, after it wrote the fresh credential and its expiry. A session block (its record `facility_label(mailbox)`)
    waits for ITS OWN block's marker, `$__hpcb_sd/laid` in its job directory (a requeued run — the same job, whose
    lay-down is never sent again — starts on its earlier run's, which vouched for the same install; `--cred-wait-s`
    checks the credential's age again: review round 3) — never
    for whatever install or credential a facility home already holds (an older version's counterpart.py, an earlier
    session's credential or exchange). A pool block (its record the campaign's id) sends no task of its own, so it
    waits for the home's, `$__hpcb_nh/laid`, which every lay-down writes the same way (and a pool is placed only once
    this process's lay-down on that home landed: `_landed_covers`), and for `node-python`, which this line starts the
    node program with: a home whose mark an older version left has none until this version's install there has built
    its venv. The text names no version, so the config sent — and the user endpoint it reaches — is the same across
    builds as long as this text is unchanged. A change to this text is a new config: a block started under the earlier
    text is not picked up again, so say so in the CHANGELOG. Then it `exec`s the steward — the same process, so the
    steward is still a direct child of the batch shell (PDEATHSIG) — with `--cred-wait-s <the walltime>`: the steward
    waits for a credential of known, unexpired age before it registers. A sleeping shell is all it costs while it
    waits; it dies with the job, as everything of the job does. A lay-down that never lands (or a worker that cannot
    name the job's directory) leaves no steward, and the payload unharmed."""
    box = str(uuid.UUID(str(mailbox)))
    if not isinstance(record, str) or not _RECORD.match(record):
        raise ValueError(f"a steward's record is a plain label, not {record!r}")
    secs = int(walltime_s)
    if secs < 1:
        raise ValueError(f"a steward's walltime is at least a second, not {walltime_s!r}")
    nh = f"$HOME/{node_install.COUNTERPART_DIR}"
    then = (f"__hpcb_w() if [ x$__hpcb_t = x1 ]; then if [ -e $__hpcb_sd/steward.up ]; then "
            f"__hpcb_e=$(( $(date +%s) + {int(BLOCK_WAIT_S)} )); while kill -0 $(jobs -p) 2>/dev/null && "
            "[ $(date +%s) -lt $__hpcb_e ]; do sleep 0.2; done; fi; trap - TERM; kill -s TERM $$; fi")
    head = (f"__hpcb_nh={nh}; __hpcb_sd=$__hpcb_nh/jobs/$SLURM_JOB_ID$PBS_JOBID; mkdir -p $__hpcb_sd; "
            f"rm -f $__hpcb_sd/steward.up; __hpcb_t=; {then}; trap __hpcb_w EXIT; trap __hpcb_t=1 TERM; ")
    run = (f"$__hpcb_nh/{node_install.NODE_PYTHON} $__hpcb_nh/counterpart.py --role steward --mailbox {box} "
           f"--record {record} --walltime-s {secs}")
    out = "</dev/null >>$__hpcb_sd/steward.log 2>&1 & :"
    if not wait:
        return f"{head}{run} --dir $__hpcb_sd {out}"
    own = record == facility_label(box)   # a session block: its own lay-down's marker; a pool block: the home's
    unlaid = (f"[ ! -e $__hpcb_sd/{LAID} ]" if own else
              f"[ ! -e $__hpcb_nh/{LAID} ] || [ ! -x $__hpcb_nh/{node_install.NODE_PYTHON} ]")
    return (f"{head}__hpcb_s() if true; then while {unlaid}; do sleep 5; "
            f"done; exec {run} --cred-wait-s {secs} --dir $__hpcb_sd; fi; __hpcb_s {out}")


def into_wire(wire: dict[str, Any], steward: Any, *, own_default: str | None, walltime: Any = None,
              key: str = "worker_init", wait: bool = False) -> dict[str, Any]:
    """A compute config as sent (`dispatch_uec`'s, after its own worker_init is chosen), with its block's steward
    (`steward`: the popped KEY's value) started by worker_init: `<snippet>; <the config's own worker_init>` — or the
    snippet alone where it has none (`own_default` stands for the template's default when the config carries no
    worker_init). The walltime is the config's (`walltime`, else the wire's; UNKNOWN_WALLTIME_S where it cannot be
    read). `key`: the facility's name for worker_init; `wait`: the facility form of the snippet. A value that does not
    read as a steward key of ours adds nothing."""
    if not isinstance(steward, Mapping) or not isinstance(steward.get("mailbox"), str):
        return wire
    try:
        text = snippet(steward["mailbox"], steward.get("record", ""),
                       _parse_hhmmss(walltime if walltime is not None else wire.get("walltime"))
                       or UNKNOWN_WALLTIME_S, wait=wait)
    except (TypeError, ValueError):
        return wire
    own = wire.get(key, own_default)
    own = "" if own is None else str(own)
    return {**wire, key: f"{text}; {own}" if own else text}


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
    the warning). A facility endpoint's request is its config's hash (`cfg:<hash>`): its key's label is rebuilt from
    its mailbox (`facility_label`); one whose mailbox is closed raises LookupError — its key can never be sent again,
    so no config is ever that record's (`facility_reattach` passes it over the same way)."""
    req = str(request)
    if not (req.isdigit() or req.startswith("cfg:")):
        return None
    box = led.steward_box("block", f"{eid}/{req}")
    if box is None or not box.get("mailbox"):
        return None
    mailbox = str(box["mailbox"])
    if req.isdigit():
        return key_of(mailbox, block_label(req))
    if box.get("closed_at") is not None:
        raise LookupError(f"the mailbox of {eid}/{req} is closed: its key is never sent again")
    return key_of(mailbox, facility_label(mailbox))


def _block_memory(app: AppCtx, uec: Mapping[str, Any]) -> tuple[bool, float | None]:
    """(whole nodes, the memory a node holds in MB) for a block of compute config `uec`, by what the facility would
    give it (terms.block_size): its memory what the wire sends (`Size.send_mem`), else the partition's default for its
    cores, exactly (`node_memory_mb`) — never `Size.memory_gb`, which says a default to one decimal rounded down. A
    size that cannot be read: (False, None), small."""
    from . import terms

    try:
        size, shape = terms.block_size(app, uec)
    except Exception:  # noqa: BLE001 - a size not read: small, so no steward
        return False, None
    if size.whole_node is True:
        return True, None
    return False, node_memory_mb(whole_node=size.whole_node, memory_gb=size.send_mem, cores=size.cores, shape=shape)


def block_footprint(app: AppCtx, uec: Mapping[str, Any]) -> bool:
    """The footprint rule (`footprint_ok`, a block's floor: BLOCK_MIN_MEM_MB) for a block of compute config `uec`
    (`_block_memory`). A size that cannot be read counts as small."""
    whole, mb = _block_memory(app, uec)
    return whole or (mb is not None and mb >= floor_mb(block=True))


def _facility_eid(app: AppCtx) -> str | None:
    eid = app.state.endpoint_id or facility_meta(app).endpoint_id
    return str(eid) if eid else None


def home_build() -> str:
    """The build a facility home is known ready for (the ledger's `steward_home`): this node program (`shipped_sha`) on
    this venv (node_install.venv_tag: the academy pin and the constraints' hash). A new academy or dependency set is
    another build, whose venv the next install builds again, so a home is checked again for it."""
    return f"{shipped_sha()} {node_install.venv_tag()}"


def home_ready(app: AppCtx) -> bool:
    """The bound facility endpoint's facility home holds the node program's venv whole, as this build knows it: this
    process's last lay-down there answered `ready`, or the ledger says so for this build (`home_build`; `steward_home`:
    a lay-down, or a small block's check-only lay-down, of this server or an earlier one)."""
    eid = _facility_eid(app)
    if eid is None:
        return False
    got = local(app).landed.get(eid)
    if got is not None and got[1] == "ready":
        return True
    try:
        return ledger_session.ledger_of(app).steward_home_ready(eid, home_build())
    except Exception:  # noqa: BLE001 - not read: not known ready
        return False


def _mark_home_ready(app: AppCtx, eid: str) -> None:
    try:
        ledger_session.ledger_of(app).mark_steward_home(eid, home_build(), now=_now())
    except Exception:  # noqa: BLE001 - not written: a later block checks again
        pass


def facility_builds_ok(app: AppCtx, uec: Mapping[str, Any]) -> bool:
    """Whether a facility endpoint's block of config `uec` may carry a steward as far as its venv goes: the facility
    home's node program known ready (`home_ready`: nothing would be built), or the block at least BUILD_MIN_MEM_MB a
    node (or whole nodes), where its lay-down may build it. Under it, with the home not known ready, its lay-down
    would build academy-py's venv (~100–300 MB while it runs) inside the block's own allocation: no steward
    (`small_install`) — and that block sends a check-only lay-down instead (`lay_down_soon`), so once the home is
    built the next fresh placement on the endpoint carries one."""
    return home_ready(app) or _may_build(app, uec)


def _may_build(app: AppCtx, uec: Mapping[str, Any]) -> bool:
    """Whether a block of config `uec` has the memory to build the node program's venv in. Its lay-down is told
    (counterpart.lay_down's `build`): a home known ready is known so for one architecture, and a small block's nodes
    may be of another, whose venv the install would build there."""
    whole, mb = _block_memory(app, uec)
    return whole or (mb is not None and mb >= BUILD_MIN_MEM_MB)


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
    walltime_s = float(_parse_hhmmss(uec.get("walltime")) or UNKNOWN_WALLTIME_S)
    if not facility_caps(app).owns_template:   # a facility endpoint: its block's steward is keyed per session and terms
        return await _prepare_facility_block(app, uec, walltime_s)
    if not (facility_uep(app).fresh_ueps and app.state.endpoint_id):
        return None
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


async def prepare_pool(app: AppCtx, uec: Mapping[str, Any], *, walltime_s: float,
                       facility: bool = False) -> Prepared | None:
    """The placement for a campaign's pool blocks (its backend's `prepare`, off app.lock): one mailbox for the
    campaign, every pool block's steward sending there. `uec`: the pool's runtime config (the footprint is read from
    it). None with stewards off. `facility`: a facility endpoint's pool, which sends no lay-down task of its own (an
    extra task beside its rows could make its user endpoint start one more block): its stewards use the install and the
    credential the session's block laid down on the facility home, so it gets one only once this process's last
    lay-down there covers its walltime and an hour (`installing` otherwise). Whether its template carries the steward
    is the caller's check (mep_pool._place_steward)."""
    if not app.stewards:
        return None
    got = await prepare(app, "campaign", walltime_s=walltime_s, footprint_ok=block_footprint(app, uec),
                        facility=facility, needs_landed=facility)
    return Prepared(got, exchange.exchange_of(app).url if got.mailbox else None)


def keep_box(app: AppCtx, kind: str, ref: str, prep: Prepared) -> None:
    """A prepared placement's row, once its record (`kind`, `ref`) exists — a mailbox (then it is `used`), or why
    none. One that cannot be written leaves it unused: no steward to speak of, and its mailbox is discarded."""
    got = prep.placement
    if got.mailbox is None and got.why_none is None:
        return
    try:
        ledger_session.ledger_of(app).add_steward_box(kind, ref, mailbox=got.mailbox, why_none=got.why_none, now=_now(),
                                                      exchange=prep.exchange if got.mailbox else None)
    except Exception:  # noqa: BLE001 - no row: no steward to speak of
        return
    if got.mailbox:
        prep.used = True
        ensure_rotation(app)   # (a task scheduled, never awaited: safe under app.lock, where use_block calls this)


async def discard(app: AppCtx, prep: Prepared | None) -> None:
    """A prepared placement no block took: its mailbox terminated on the exchange, within DISCARD_S. One that cannot be
    is harmless: nothing sends to it, and it holds nothing."""
    if prep is None or prep.used or not prep.placement.mailbox:
        return
    try:
        await asyncio.wait_for(_maybe(exchange.exchange_of(app).end_mailbox(prep.placement.mailbox)), DISCARD_S)
    except Exception:  # noqa: BLE001 - an empty registration left on the exchange: nothing depends on it
        pass


# ---- a facility endpoint's blocks and pools (step 5) ----------------------------------------------------------------
#
# A facility endpoint (a facility's multi-user endpoint: no login shape) keys a user endpoint on the config it is sent.
# A session block's config is its terms, so two hpc-bridge sessions of one user on the same terms shared one user
# endpoint and one block. With a steward, the block's config carries a steward key that is stable for ONE SESSION AND
# ONE SET OF TERMS: a session's successive blocks on the same terms reuse its user endpoint (no fresh start, and on
# Anvil no venv rebuilt, per block); concurrent sessions get different keys, so different user endpoints and blocks;
# so a steward's `end()` only ever cancels that session's own block. A session is one server process — and a server
# that restarts on this machine continues a gone server's session: it takes over that server's open block record on the
# same terms with the very key it was sent with (`facility_reattach`, the ledger's owner rule: earlier._whose), whatever
# its own flag. A facility block's record is its config's hash (`cfg:<hash>`, earlier._request), and so is its
# mailbox's row (`steward_box` ref `<endpoint>/cfg:<hash>`): one record, one mailbox, for that session and those terms —
# reopened by each successive block (Ledger.record_block), so the mailbox serves them all.

LAY_DOWN_S = 120.0          # the lay-down task's answer, at most
FACILITY_TEMPLATE_S = 15.0  # a placement's read of the facility's published template, at most (it is read once)
_PROBE = "00000000-0000-4000-8000-000000000000"   # a stand-in mailbox for the render check: a UUID, the same length


def facility_label(mailbox: str) -> str:
    """A facility block's `--record`: `blk-<the first 12 hex digits of its mailbox>` — fixed by the mailbox, so the
    key a record was sent with is rebuilt from its mailbox alone (`recorded_key`): its config's hash holds the label,
    so the label cannot be its request."""
    return "blk-" + uuid.UUID(str(mailbox)).hex[:12]


def facility_ref(app: AppCtx, eid: str, uec: Mapping[str, Any]) -> str:
    """The record (`block` row) and mailbox row (`steward_box`) of a facility block of config `uec`:
    `<endpoint>/cfg:<the hash of the config as sent>` (earlier._request)."""
    from . import earlier

    return f"{eid}/cfg:{earlier.wire_hash(app, dict(uec))}"


def into_facility_wire(fac: Any, wire: dict[str, Any], steward: Any, *, walltime: Any) -> dict[str, Any]:
    """A facility endpoint's config as sent (MEPFacility.dispatch_uec, its keys already the facility's), with its
    block's steward started by worker_init: the snippet's facility form (`snippet`, wait=True), then the config's own
    worker_init — or the snippet alone, where the config carries none (a template that appends its own init after it,
    Polaris's and Crux's; a placement makes sure of that: `facility_renders`). Nothing is added where the facility's
    schema is strict and takes no worker_init (the endpoint would refuse the config)."""
    key, strict, props = _worker_init_key(uep_of(fac))
    if strict and key not in props:
        return wire
    return into_wire(wire, steward, own_default=None, walltime=walltime, key=key, wait=True)


def _worker_init_key(uep: UepContract) -> tuple[str, bool, dict[str, Any]]:
    """(the facility's name for worker_init, whether its schema is strict, the properties it lists)."""
    key = str(uep.key_map.get("worker_init", "worker_init"))
    raw = uep.schema
    schema: dict[str, Any] = raw if isinstance(raw, dict) else {}
    props = schema.get("properties")
    return key, schema.get("additionalProperties") is False, props if isinstance(props, dict) else {}


def _rendered_worker_init(app: AppCtx, wire: dict[str, Any]) -> Any:
    """The worker_init the facility's published template renders for `wire` (as sent by hpc-bridge: its SDK's runtime,
    the facility endpoint's version). Raises TemplateUnread."""
    from . import template_render, uep_template

    uep = facility_uep(app)
    cfg = template_render.render(str(uep.template_text if uep.template_text is not None else ""), dict(wire),
                                 runtime=template_render.client_runtime(),
                                 endpoint_version=uep.endpoint_version)
    return uep_template.read(cfg, "worker_init", None)


def adds_only_the_steward(app: AppCtx, bare: dict[str, Any], keyed: dict[str, Any], text: str) -> bool:
    """Whether the facility's template, sent `keyed` (the wire with a steward) in place of `bare` (the same wire with
    none), renders a worker_init that is the steward's snippet `text`, then exactly what it renders for `bare` (or the
    snippet alone where that renders none): the steward ADDS a line and changes nothing else. False — the template
    replaces its own default init with what it is sent (a config with no worker_init of its own would lose the
    facility's), or its worker_init cannot be read, or a value only its endpoint knows: then no steward
    (`not_rendered`). Renders the template twice (each kept): never under app.lock."""
    from . import template_render

    try:
        r0, r1 = _rendered_worker_init(app, bare), _rendered_worker_init(app, keyed)
    except (template_render.TemplateUnread, Exception):  # noqa: BLE001 - unreadable: no steward, never a failure
        return False
    if not isinstance(r1, str):
        return False
    if r0 is None or r0 == "":
        return r1.strip() == text
    return isinstance(r0, str) and r1 == f"{text}; {r0}"


def facility_renders(app: AppCtx, uec: Mapping[str, Any]) -> bool:
    """Whether a session block of compute config `uec` on the bound facility endpoint can carry a steward: its published
    template was read and looks up worker_init (under the facility's name for it), a strict schema lists it, the
    worker_init sent passes the schema's own bounds (Anvil's maxLength), and the steward adds its line and changes
    nothing else (`adds_only_the_steward`). The four in the registry today (Anvil, Delta, Polaris, Crux) all do; a
    template not read takes none. Renders: never under app.lock."""
    from . import template_render, uep_template

    uep = facility_uep(app)
    text = uep.template_text
    if not isinstance(text, str) or not text.strip():
        return False
    key, strict, props = _worker_init_key(uep)
    if strict and key not in props:
        return False
    if not uep.dispatches:
        return False
    dispatch = uep.dispatch_uec
    bare = {k: v for k, v in uec.items() if k != KEY}
    walltime_s = _parse_hhmmss(bare.get("walltime")) or UNKNOWN_WALLTIME_S
    probe = key_of(_PROBE, facility_label(_PROBE))
    try:
        if not template_render.renders(text, key):
            return False
        w0, w1 = dispatch(dict(bare)), dispatch({**bare, KEY: probe})
    except Exception:  # noqa: BLE001 - a template or a config that cannot be read here: no steward
        return False
    if w1.get(key) == w0.get(key):
        return False
    if isinstance(props.get(key), dict) and uep_template._schema_problem(key, w1[key], props[key]) is not None:
        return False
    return adds_only_the_steward(app, w0, w1, snippet(_PROBE, facility_label(_PROBE), walltime_s, wait=True))


async def _prepare_facility_block(app: AppCtx, uec: Mapping[str, Any], walltime_s: float) -> Prepared | None:
    """`prepare_block` on a facility endpoint: its template read first (once, best effort, bounded), then the placement
    with the facility's rule (`facility_renders`, off the loop): the record's mailbox, or why none. No install or
    credential here: both come by the block's own lay-down task once its first worker answered (`lay_down_soon`)."""
    load = facility_uep(app).load_template
    if load is not None:
        try:
            await asyncio.wait_for(_maybe(load()), FACILITY_TEMPLATE_S)
        except Exception:  # noqa: BLE001 - not read: `not_rendered`
            pass
    rendered = await asyncio.to_thread(facility_renders, app, dict(uec))
    got = await prepare(app, "block", walltime_s=walltime_s, footprint_ok=block_footprint(app, uec), facility=True,
                        rendered=rendered, builds=facility_builds_ok(app, uec))
    return Prepared(got, exchange.exchange_of(app).url if got.mailbox else None)


def facility_reattach(app: AppCtx, eid: str, uec: Mapping[str, Any]) -> tuple[bool, dict[str, str] | None]:
    """(True, the key) when an open facility block record of this session — this process's own, or a gone server's of
    this machine (earlier._whose: "mine" or "earlier"; never a live server's, nor another machine's) — is on the same
    terms: its config, with the key its record holds (or none), hashes to the record's own (`uec_hash`), so the same
    config goes to the same user endpoint and its block. This process's own records first (a session continues its own
    user endpoint), then a gone server's, the newest first in each. Passed over: one whose mailbox is closed
    (`recorded_key`: its key cannot be used again), and one a stop of this process is ending through its steward
    (`ending`: a check sent there now could be answered by the block being cancelled). (False, None): none. Whatever
    this process's flag (the warning box: a config without its key, or with another, is a new user endpoint and a
    second billed block). Ledger reads only."""
    from . import earlier

    try:
        led = ledger_session.ledger_of(app)
        rows = led.open_blocks(eid)
    except Exception:  # noqa: BLE001 - no record to read: nothing to take over
        return False, None
    bare = {k: v for k, v in uec.items() if k != KEY}
    mine: list[tuple[int, float, dict[str, Any]]] = []
    for r in rows:
        req = str(r.get("request") or "")
        if not r.get("mep") or not req.startswith("cfg:") or ending(app, f"{eid}/{req}"):
            continue
        try:
            whose = earlier._whose(app, r)
        except Exception:  # noqa: BLE001 - whose it is unread: passed over
            continue
        if whose in ("mine", "earlier"):
            mine.append((0 if whose == "mine" else 1, -float(r.get("confirmed_at") or 0.0), r))
    for _rank, _age, r in sorted(mine, key=lambda x: (x[0], x[1])):
        try:
            key = recorded_key(led, eid, str(r["request"]))
        except Exception:  # noqa: BLE001 - unread, or its mailbox closed: passed over
            continue
        cand = dict(bare)
        set_key(cand, key)
        if earlier.wire_hash(app, cand) == r.get("uec_hash"):
            return True, key
    return False, None


ENDING_GRACE_S = 60.0   # after a steward accepted end(): its block's cancel runs 0.2 s later and the scheduler ends the
                        # job within its kill delay — until then no new block request takes that record's key


def mark_ending(app: AppCtx, refs: Iterable[str]) -> None:
    """A facility stop is about to send `end()` to the stewards of these block records (stopping._stop_mep, under
    app.lock, before it lets go of the lock): until it knows the answer, no new block request takes their key
    (`facility_reattach`), so a confirmation meanwhile goes to another user endpoint, never to the block being ended."""
    for r in refs:
        local(app).ending[str(r)] = float("inf")


def ended_marks(app: AppCtx, refs: Iterable[str], *, accepted: bool) -> None:
    """The stop's `end()` answered: accepted — the records stay passed over for ENDING_GRACE_S more (the job's cancel
    and the scheduler's kill), then their key is the session's again; not accepted — their block runs on, and the key
    is the session's again at once."""
    loc = local(app)
    for r in refs:
        if accepted:
            loc.ending[str(r)] = time.monotonic() + ENDING_GRACE_S
        else:
            loc.ending.pop(str(r), None)


def ending(app: AppCtx, ref: str) -> bool:
    """A stop of this process is ending that block record's block through its steward, or did moments ago."""
    until = local(app).ending.get(ref)
    return until is not None and until > time.monotonic()


def key_may_change(app: AppCtx, shape: str, rt: Any) -> bool:
    """warmth._fresh_block's guard on a facility endpoint: a block request's key is chosen afresh only where no block
    of ours is up on the config as it is — none dated (`block.since`), no command inside its sync-wait (`inflight`), no
    live task handle; a key moved under such a block would abandon it. Otherwise the key the config carries stays."""
    from .warmth import _billable, _live_task_handles

    return (_billable(rt) and bool(rt.user_endpoint_config.get("compute")) and rt.block.since is None
            and not rt.inflight and not _live_task_handles(app, shape))


def facility_send_key(app: AppCtx, shape: str | None, rt: Any,
                      uec: Mapping[str, Any] | None = None) -> tuple[str, dict[str, str] | None]:
    """THE key a facility block request on `rt`'s config (or `uec`, a config of no runtime) will be sent with — one
    answer, read by both `use_facility_block` (which sets it) and earlier._matched (must_ask, which compares with it),
    so the two never disagree:
    - ("kept", the key the config carries, or None): `key_may_change` says no — a block of ours is up on it;
    - ("taken", the key, or None): a record of this session on the same terms is taken over (`facility_reattach`);
    - ("fresh", None): nothing to take over — a fresh placement's key, or none: it reaches no earlier record."""
    cfg = rt.user_endpoint_config if rt is not None else (uec or {})
    if rt is not None and shape is not None and not key_may_change(app, shape, rt):
        kept = cfg.get(KEY)
        return "kept", dict(kept) if isinstance(kept, Mapping) else None
    from . import earlier

    eid = earlier.bound_eid(app)   # a facility pinned at startup: its own id, before the first bring-up binds it
    if not eid:
        return "fresh", None
    found, key = facility_reattach(app, eid, cfg)
    return ("taken", key) if found else ("fresh", None)


def facility_reaches(app: AppCtx, uec: Mapping[str, Any], uec_hash: str | None) -> tuple[bool, dict[str, str] | None]:
    """(whether a block request on config `uec` reaches the facility block record whose config hashes to `uec_hash`,
    the key it will be sent with): that key (`facility_send_key`: kept, taken over, or fresh — read from the runtime
    whose config `uec` is) makes its config that record's. A fresh key reaches no earlier record: every other block on
    the same terms is a second block (earlier._second, must_ask)."""
    from . import earlier

    owner = next(((s, r) for s, r in app.shapes.items() if r.user_endpoint_config is uec), (None, None))
    mode, key = facility_send_key(app, owner[0], owner[1], uec)
    if mode == "fresh" or not uec_hash:
        return False, None
    cand = {k: v for k, v in uec.items() if k != KEY}
    set_key(cand, key)
    return earlier.wire_hash(app, cand) == uec_hash, key


def use_facility_block(app: AppCtx, shape: str, rt: Any) -> None:
    """A facility endpoint's new block request (warmth._fresh_block, under app.lock, before its record is written):
    its config's steward key for this session and these terms, as `facility_send_key` says — kept (a block of ours is
    up on the config: nothing changes); taken over with a record of this session on the same terms, with its key or
    with none — whatever the flag; else, with stewards on, the placement the call prepared before its lock
    (`PREPARED`): its key set (`facility_label`), and its row written under the record's ref (`facility_ref`); or
    none, its why written. Stewards off and nothing to take over: no key, nothing written, the config byte for byte as
    before. A local ledger write only: never the exchange."""
    from . import earlier

    eid = earlier.bound_eid(app)   # the same endpoint facility_send_key read (a startup pin before its first bring-up)
    if not eid:
        return
    uec = rt.user_endpoint_config
    mode, key = facility_send_key(app, shape, rt)
    if mode == "kept":
        return
    if mode == "taken":
        set_key(uec, key)
        return
    set_key(uec, None)
    prep = PREPARED.get() if app.stewards else None
    if prep is None:
        return
    got = prep.placement
    if got.mailbox and not block_footprint(app, uec):
        got = Placement(None, "small")
    elif got.mailbox and not facility_builds_ok(app, uec):
        got = Placement(None, "small_install")
    trial = dict(uec)
    if got.mailbox:
        set_key(trial, key_of(got.mailbox, facility_label(got.mailbox)))
    row = Prepared(got, prep.exchange if got.mailbox else None)
    keep_box(app, "block", facility_ref(app, eid, trial), row)   # (a row not written: no steward)
    if row.used and got.mailbox:
        prep.used = True
        set_key(uec, key_of(got.mailbox, facility_label(got.mailbox)))


def lay_down_soon(app: AppCtx, shape: str, rt: Any) -> None:
    """Once a facility endpoint's block whose config carries a steward key has answered (warmth._provision, a check
    passed): its lay-down — the exchange token into the facility home's 0600 file, and the node program's install —
    as ONE function task to that block, once per block job, with stewards on. A task the user's yes covers (the block
    is billed already). Scheduled here (no await under the lock); SENT only at a moment no work of ours holds the
    block, decided under app.lock at the send itself (`_send_when_idle`): so never under a command of ours, nor just
    ahead of the command a run_shell's own provisioning step is about to submit — that one is counted (`inflight`)
    before the lock is let go, and the lay-down waits for the next idle moment. It returns at once (the install runs on
    in the background, counterpart.lay_down). A stop sends no `end()` while it is out (`lay_down_done`,
    stopping._facility_drained): a task still queued would make the user endpoint start another block (A4). A block with
    no key because it was too small to build the venv (`small_install`) gets a check-only task instead
    (`_check_home_soon`)."""
    if not app.stewards or shape == "login" or facility_caps(app).has_login_channel:
        return
    uec = getattr(rt, "user_endpoint_config", None) or {}
    if not isinstance(uec.get(KEY), Mapping):
        _check_home_soon(app, shape, rt, uec)   # a block too small to build the venv: whether the home has it
        return
    eid, job = app.state.endpoint_id, rt.block.job
    if not eid or not job or not callable(getattr(rt.runner, "submit_function", None)):
        return
    loc = local(app)
    if f"{eid}/{job}" in loc.laid:
        return
    walltime_s = float(_parse_hhmmss(uec.get("walltime")) or UNKNOWN_WALLTIME_S)
    loc.laid[f"{eid}/{job}"] = app.reconciler.start(
        "steward lay-down", _lay_down(app, shape, rt, eid, str(job), walltime_s), key=f"{eid}/{job}")


LAY_DOWN_SEND_S = 30.0     # the lay-down function's registration with the service, at most (off the lock)
LAY_DOWN_RETRY_S = 5.0     # a lay-down waiting for an idle moment looks again this often


def _idle(app: AppCtx, shape: str, rt: Any) -> bool:
    """Nothing of ours holds the block of `rt`: no command with a live handle, none inside its sync-wait (`inflight`),
    no batch row in flight. Callers hold app.lock."""
    from .warmth import _live_task_handles

    try:
        return not (_live_task_handles(app, shape) or rt.inflight or live_work.in_flight_note(app) is not None)
    except Exception:  # noqa: BLE001 - not known to be idle: not now
        return False


def _still(app: AppCtx, shape: str, rt: Any, job: str) -> bool:
    """`rt` is still the shape's runtime, on block `job`."""
    cur = app.shapes.get(shape)
    return cur is not None and cur is rt and cur.block.job == job


async def _send_when_idle(app: AppCtx, shape: str, rt: Any, job: str, fn: Any, args: tuple[Any, ...],
                          until: float, *, keep: str | None = None) -> Any:
    """Function task `fn(*args)` sent to the block of `rt` at the first moment it is idle (`_idle`), looking again
    every LAY_DOWN_RETRY_S until `until` (monotonic). The web call — the function's registration
    (GlobusRunner.prepare_function) — is made OFF app.lock, bounded by LAY_DOWN_SEND_S; then, under the lock, the shape,
    its block and its runner are read again, idleness is checked again, and the submit is the SDK's enqueue only
    (`prepared`): the check and the send in one locked step, with no network call under the lock — and the future kept
    (`Local.sent[keep]`) in that same step, so a stop's drain (also under the lock) never misses a send. None — not
    sent: the shape was dropped or replaced, its block is another job now, or the time ran out."""
    while time.monotonic() < until and not cancel_requested():
        runner = rt.runner
        if not _still(app, shape, rt, job) or runner is None:
            return None
        prepare = getattr(runner, "prepare_function", None)
        if callable(prepare):
            try:
                await asyncio.wait_for(asyncio.to_thread(prepare, fn), LAY_DOWN_SEND_S)
            except Exception:  # noqa: BLE001 - not registered now (the service, the timeout): tried again
                await asyncio.sleep(LAY_DOWN_RETRY_S)
                continue
        async with app.lock:
            if not _still(app, shape, rt, job) or rt.runner is None or time.monotonic() >= until:
                return None   # (its time is up: a rotation's ride never goes later than it was meant to)
            ready = rt.runner is runner and (not callable(getattr(runner, "prepared", None)) or runner.prepared(fn))
            if ready and not rt.runner_stale and _idle(app, shape, rt):
                fut = runner.submit_function(fn, *args)    # registered: the SDK's enqueue, no web call
                if keep is not None:
                    local(app).sent[keep] = fut
                return fut
        await asyncio.sleep(LAY_DOWN_RETRY_S)
    return None


async def _lay_down(app: AppCtx, shape: str, rt: Any, eid: str, job: str, walltime_s: float) -> str:
    """The lay-down task (`lay_down_soon`): the token held (refreshed from the login when short), the files the install
    puts in place (node_install.shipped_files) and its command (node_install.install_cmd, its venv by the worker's own
    Python where `uv` is missing), all in one function task (counterpart.lay_down: the files are ~64 KB, so a second
    task on the block to ask whether the home has them already would cost more than it saves) sent at an idle moment
    (`_send_when_idle`), its Compute future kept (`Local.sent`: what `lay_down_done` reads) and its answer awaited at
    most LAY_DOWN_S. Returns the install's answer ("ready",
    "started"), or why not (`no_exchange_consent`, `token_short`, `not_sent`, `install_failed`, `needs_build` — its
    nodes' architecture has no venv there and the block is too small to build one (`_may_build`) —, `pending` — none in
    time: the task may still be queued); what landed is kept (`Local.landed`), for a pool's placement. Never raises; the
    token is never shown."""
    from . import counterpart

    loc = local(app)
    try:
        # the session block's credential is rotated by tasks riding behind its answers: its lay-down's token must
        # last only until the next rotation can replace it, as its placement's (`_cover`) — never walltime + 1 h
        tok, why = await _token(app, _cover(walltime_s, rotates=True), wait_s=PLACE_BUDGET_S)
        if why is not None:
            return why
        exp = loc.token[1] if tok is not None and loc.token is not None else None
        cmd = node_install.install_cmd(node_install.node_config(app, exchange.exchange_of(app).url), python=True)
        whose = await exchange.token_owner(app)   # ("" where the login cannot be read: `lay_down`'s own default)
        fut = await _send_when_idle(app, shape, rt, job, counterpart.lay_down,
                                    (node_install.COUNTERPART_DIR, node_install.shipped_files(), tok or "", exp, cmd,
                                     shipped_sha(), LAID, node_install.venv_tag(),
                                     _may_build(app, rt.user_endpoint_config or {}), *([whose] if whose else [])),
                                    time.monotonic() + walltime_s,
                                    keep=f"{eid}/{job}")
    except Exception:  # noqa: BLE001 - never sent: nothing of it is out (a send that raised kept nothing)
        return "install_failed"
    if fut is None:
        return "not_sent"
    try:
        got = await asyncio.wait_for(asyncio.to_thread(fut.result, LAY_DOWN_S), LAY_DOWN_S + 5.0)
    except (TimeoutError, concurrent.futures.TimeoutError):
        return "pending"   # no answer in time: the task may still be queued — `lay_down_done` stays False
    except Exception:  # noqa: BLE001 - the task failed: it is done, nothing of it is out
        return "install_failed"
    said = str(got.get("install")) if isinstance(got, dict) else ""
    if said not in ("ready", "started", "needs_build"):
        return "install_failed"
    until = node_install.good_until(got, exp)   # (one already there good for longer was kept)
    loc.written[eid] = (_now(), until)   # the rotation counts from it (`rotation_due`)
    if said != "needs_build":
        loc.landed[eid] = (until, said)
    if said == "ready":
        _mark_home_ready(app, eid)
    return said


def _check_home_soon(app: AppCtx, shape: str, rt: Any, uec: Mapping[str, Any]) -> None:
    """A facility block with no steward because it was too small to build the node program's venv (its record's
    `small_install`): ONE check-only task to it once it answered (node_install.home_ready: the home's venv whole or
    not — nothing written, nothing built), sent at an idle moment as a lay-down is (`_send_when_idle`, the same drain
    rule: `lay_down_done`). Where it answers ready, the ledger says so for this build (`steward_home`), so the next
    fresh placement on the endpoint — this server's or a later one's — carries a steward. Once per block job; nothing
    once the home is known ready."""
    eid, job = app.state.endpoint_id, rt.block.job
    if not eid or not job or not callable(getattr(rt.runner, "submit_function", None)) or home_ready(app):
        return
    loc = local(app)
    if f"{eid}/{job}" in loc.checked:
        return
    try:
        row = ledger_session.ledger_of(app).steward_box("block", facility_ref(app, str(eid), uec))
    except Exception:  # noqa: BLE001 - its record unread: nothing to check for
        return
    if row is None or row.get("why_none") != "small_install":
        return
    walltime_s = float(_parse_hhmmss(uec.get("walltime")) or UNKNOWN_WALLTIME_S)
    loc.checked[f"{eid}/{job}"] = app.reconciler.start(
        "steward home check", _check_home(app, shape, rt, str(eid), str(job), walltime_s), key=f"{eid}/{job}")


async def _check_home(app: AppCtx, shape: str, rt: Any, eid: str, job: str, walltime_s: float) -> str:
    """The check-only task (`_check_home_soon`): "ready" (marked in the ledger), "not_ready", or why not
    (`not_sent`, `pending` — no answer in time, `failed`). Never raises."""
    try:
        fut = await _send_when_idle(app, shape, rt, job, node_install.home_ready,
                                    (node_install.COUNTERPART_DIR, node_install.venv_tag()),
                                    time.monotonic() + walltime_s, keep=f"{eid}/{job}")
    except Exception:  # noqa: BLE001 - never sent
        return "not_sent"
    if fut is None:
        return "not_sent"
    try:
        got = await asyncio.wait_for(asyncio.to_thread(fut.result, LAY_DOWN_S), LAY_DOWN_S + 5.0)
    except (TimeoutError, concurrent.futures.TimeoutError):
        return "pending"
    except Exception:  # noqa: BLE001 - the task failed: it is done
        return "failed"
    if isinstance(got, dict) and got.get("ready") is True:
        _mark_home_ready(app, eid)
        return "ready"
    return "not_ready"


def lay_down_done(app: AppCtx, eid: str | None, job: str | None) -> bool:
    """Nothing of block `job`'s lay-down can still be queued: none was sent (the send and a stop's drain are both made
    under app.lock, so one not sent by then never is), or its Compute task's result arrived or it failed — its future
    is done. A send whose answer timed out is still out."""
    fut = local(app).sent.get(f"{eid}/{job}")
    done = getattr(fut, "done", None)
    return fut is None or (callable(done) and bool(done()))


def _landed_covers(app: AppCtx, cover_s: float) -> bool:
    """This process's last lay-down on the bound facility endpoint landed (the install answered), with a credential
    good for `cover_s` more seconds (its expiry unknown: taken as good; no token needed: an exchange with no auth)."""
    eid = app.state.endpoint_id or facility_meta(app).endpoint_id
    got = local(app).landed.get(str(eid))
    if got is None:
        return False
    exp = got[0]
    return exchange.exchange_scope() is None or exp is None or float(exp) >= _now() + cover_s


def facility_box(app: AppCtx, eid: str, uec: Mapping[str, Any]) -> str | None:
    """The open mailbox row of a facility block of config `uec` (its ref), when its config carries a steward key and its
    row has a mailbox that is not closed; else None."""
    if not isinstance(uec.get(KEY), Mapping):
        return None
    try:
        ref = facility_ref(app, eid, uec)
        box = ledger_session.ledger_of(app).steward_box("block", ref)
    except Exception:  # noqa: BLE001 - not read: no steward to call
        return None
    return ref if box is not None and box.get("mailbox") and box.get("closed_at") is None else None


async def end_facility(app: AppCtx, refs: Iterable[str], *,
                       budget_s: float = STOP_READ_S + STOP_END_S) -> dict[str, tuple[str, float]]:
    """A facility stop's `end()` (stopping._stop_mep, off app.lock, once drained: stopping._facility_drained): each
    record's mailbox read, then `end()` to its CURRENT steward only — the newest one heard to start, if it is current
    (`current`): one mailbox serves a session's successive blocks on the same terms, and an earlier block's steward is
    never called (its block ended, or is not the one this stop leaves). Returns, for each `end()` accepted, the job it
    said it cancels → (the agent, our clock when it answered): on Slurm a plain scancel kills at once, so that answer
    is the first-hand word. Changes no record; never raises."""
    try:
        got = await _end_calls(app, "block", list(refs), budget_s=budget_s, newest_only=True, once=True)
    except Exception:  # noqa: BLE001 - nothing accepted: the answer is the one with no steward
        return {}
    return {str(a["cancelling"]): (agent, at) for agent, a, at in got if a.get("cancelling")}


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
    return [agent for agent, _said, _at in await _end_calls(app, kind, refs, budget_s=budget_s)]


def current_newest(led: Ledger, kind: str, ref: str) -> list[str]:
    """The record's CURRENT steward alone: the newest one heard to start (`_newest`), if `current` counts it. A facility
    session block's mailbox serves that session's successive blocks on the same terms, so an earlier block's steward —
    its block ended, by a release or an idle release that left it `up` with no `ending` — is never the one called."""
    newest = _newest(led.stewards_of(kind, ref))
    return [newest] if newest is not None and newest in current(led, kind, ref) else []


async def _end_calls(app: AppCtx, kind: str, refs: Iterable[str], *, budget_s: float, newest_only: bool = False,
                     once: bool = False) -> list[tuple[str, dict[str, Any], float]]:
    """`end_stewards`' reads and calls: (agent, its accepted answer, our clock when it came) for each `end()` accepted.
    `newest_only`: each record's current steward alone (`current_newest`). `once` (a caller that may ask again — a
    facility pool's abort, by its loop every few seconds — or a facility stop): a steward whose `end()` this process saw
    accepted is never called again (`Local.ended`: its job is being cancelled, which kills it with no `ending` on Slurm,
    so a repeat would only wait on it)."""
    led = ledger_session.ledger_if_it_opens(app)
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
    loc = local(app)
    pick = current_newest if newest_only else current
    agents = [a for r in open_refs for a in pick(led, kind, r) if not (once and a in loc.ended)]
    left = deadline - time.monotonic()
    if not agents or left <= 0.1:
        return []
    ex, gate = exchange.exchange_of(app), asyncio.Semaphore(CALLS_AT_ONCE)

    async def one(agent: str) -> tuple[Any, float]:
        async with gate:
            bound = max(0.1, deadline - time.monotonic())
            said = await asyncio.wait_for(_maybe(ex.call(agent, "end", {}, timeout=bound)), bound)
            return said, _now()

    try:
        got = await asyncio.wait_for(asyncio.gather(*(one(a) for a in agents), return_exceptions=True), left + 0.5)
    except Exception:  # noqa: BLE001 - out of time: whatever was sent stands; nothing is concluded from it
        return []
    out = [(a, g[0], g[1]) for a, g in zip(agents, got, strict=True)
           if isinstance(g, tuple) and isinstance(g[0], dict) and g[0].get("cancelling")]
    if once:
        loc.ended.update(a for a, _said, _at in out)
    return out


async def end_blocks(app: AppCtx, eid: str, *, keep: Iterable[int] = (),
                     budget_s: float = STOP_READ_S + STOP_END_S) -> list[str]:
    """A stop's or teardown's `end()` to the stewards of the session's block records on endpoint `eid` (design §9),
    after the drain the caller checked and before its release: never a campaign's (its own record kind) nor a block
    request the release keeps (`keep`: a kept campaign's, scheduler_ops.RELEASE_KEEP). Stewards off: nothing (not
    even the ledger is read). The release that follows still runs, and its listing alone says `down`; an `end()`
    refused, timed out or answered changes nothing in the answer. Returns the agents whose `end()` was accepted. Never
    raises."""
    if not app.stewards:
        return []
    kept = {str(n) for n in keep}
    try:
        led = ledger_session.ledger_if_any(app)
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
    (`read_error` says why), the mailbox gone from the exchange included, or it was not tried for want of a token
    (`no_token`); None: no open mailbox to read."""
    return {"read": True, "failed": False, "gone": False, "no_token": False, "cut": False,
            "none": None}[await _read(app, kind, ref, budget_s=budget_s)]


async def read_how(app: AppCtx, kind: str, ref: str, *, budget_s: float = READ_S) -> str:
    """`read`, saying how it went (`_read`'s word: read, failed, gone, no_token, cut, none): the telemetry loop's
    backoff reads it."""
    return await _read(app, kind, ref, budget_s=budget_s)


async def _no_token(app: AppCtx, wait_s: float) -> str | None:
    """Why this process may not reach the exchange now — `_token`'s verdict (`no_exchange_consent`: none at all) — or
    None: it holds a token (refreshed from the login when short, as `_token` does), one still good past `wait_s` from
    now though short of the hour's margin, or the exchange needs none. With no token, no call is made: Academy's client
    would run its own login in its place (exchange.guard_login refuses it all the same)."""
    _tok, why = await _token(app, _margin(), wait_s=wait_s)
    if why is None:
        return None
    held = local(app).token
    if why == "token_short" and held is not None and (held[1] is None or float(held[1]) > _now() + wait_s + 5.0):
        return None   # short of the margin, still good for this call
    return why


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
    close cut off after its terminate, before its box was closed), "no_token" (not tried: this process holds no
    exchange token — said in `read_error`, never a call that would make Academy log in), "cut" (it ran out of a budget
    under READ_FAIR_S — what was left of its caller's time: a telemetry pass's limit, a slow token refresh —, which
    proves nothing of the mailbox: nothing recorded), or "none" (no open mailbox to read). A read cancelled from
    outside records nothing either (the cancel goes on)."""
    led = ledger_session.ledger_if_it_opens(app)
    if led is None:
        return "none"
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox") or box.get("closed_at") is not None:
        return "none"
    deadline = time.monotonic() + budget_s
    if (why := await _no_token(app, budget_s / 2)) is not None:   # the login's, when the client's is short
        led.read_result(kind, ref, ok=False, error=f"not read: no exchange token here ({why})", now=_now())
        return "no_token"
    ex = exchange.exchange_of(app)
    if box.get("exchange") and box["exchange"] != ex.url:
        led.read_result(kind, ref, ok=False, error=f"its mailbox is on another exchange ({box['exchange']})",
                        now=_now())
        return "failed"

    samples: list[tuple[dict[str, Any], float]] = []

    def keep(ev: Any) -> None:
        if (got := clean(ev)) is not None:
            led.hear(kind, ref, got, _now())   # evidence: kept the moment it is read
        elif (s := telemetry.sample_of(app, ev)) is not None:   # a steward's `sample` (telemetry on): kept apart,
            samples.append((s, _now()))                         # never evidence — all of the read's in one write

    spend = max(0.1, deadline - time.monotonic())   # what is left of the budget: the read's hard bound
    try:   # its own budget a second short of that, so a read that ends on time is never cut
        try:
            await asyncio.wait_for(_maybe(ex.read_events(str(box["mailbox"]), keep, budget_s=max(0.1, spend - 1.0))),
                                   spend)
        finally:   # taken off the exchange: kept, however the read ended (a cancel included)
            telemetry.keep_samples(led, kind, ref, samples)
    except Exception as exc:  # noqa: BLE001 - a read that failed is no evidence of silence: said, and tried again
        if isinstance(exc, TimeoutError) and spend < READ_FAIR_S:
            return "cut"   # out of what its caller had left, not of a fair read's time: what it read is kept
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
    led = ledger_session.ledger_if_it_opens(app)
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
    if await _no_token(app, budget / 2) is not None:   # the login's, when the client's is short; none: no call
        return {}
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
    current state. `answered`: from its live `status()` answer, not an event read. `task`: an array job's task it
    witnesses (its native's index), so an array's evidence is per task."""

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
    task: str | None = None


def _int(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) else None


_TASK = re.compile(r"(?:_|\[)([0-9]+)\]?(?:\.|$)")   # an array task's index in its native: 4242_7, 12[7].server


def _task_of(native: Any) -> str | None:
    m = _TASK.search(str(native or ""))
    return m.group(1) if m else None


def evidence(led: Ledger, kind: str, ref: str, now: float, answers: Answers | None = None, *,
             array: bool = False) -> list[Evidence]:
    """The record's steward evidence, describing its CURRENT run (`none` alone when there is no steward to speak of: no
    row, no mailbox, no `started` read). The current run's steward is the newest (`_newest`); an earlier run's (a
    requeue) gives only its `exit` or `ending`, marked `earlier`. For the current one: `exited` / `ending` — that event
    read, or its live `status()` answer saying `rc` / `ending` (`answered`); `running` — it answered, saying neither;
    else `unread` — our last read failed, or is older than SILENT_S; `reported` — its events were heard within SILENT_S
    before our last successful read (a read after a gap hands over old events at read time, so this is never
    "running"); `silent` — nothing for SILENT_S before it. Silence counts only after a read of ours that succeeded: a
    sleeping laptop or an exchange outage is our silence, not the steward's.

    `array` (an array job, step 6): each task has its own steward, side by side — the evidence is per task (its native,
    `<id>_<task>` or a PBS subjob's id), each task's newest steward its current run's."""
    box = led.steward_box(kind, ref)
    if box is None or not box.get("mailbox"):
        return [Evidence("none")]
    read_at, answers, out = box.get("read_at"), answers or {}, []
    rows = led.stewards_of(kind, ref)
    newest_of: dict[Any, str | None] = {}
    for key in dict.fromkeys(str(r.get("native")) if array else "" for r in rows):
        newest_of[key] = _newest([r for r in rows if (str(r.get("native")) if array else "") == key])
    for s in rows:
        newest = newest_of[str(s.get("native")) if array else ""]
        base: dict[str, Any] = {"agent": s["agent"], "host": s.get("host"), "native": s.get("native"),
                                "since": s.get("t_started"), "rc": s.get("rc"), "reason": s.get("reason"),
                                "task": _task_of(s.get("native")) if array else None}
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
      clock when the end was first read, governance.record_reading: at or after the real end), or at most TIE_SKEW_S
      after it (two clocks). A requeued job's earlier run's end, hours before, never ties (review round 3: run 1
      preempted on a001, run 2 with no steward cancelled now, read as "cancelled … on a001"). An end first read long
      after it happened (no status for hours) does not tie either: said neutrally — the safe direction;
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


ARRAY_SAID = 5   # an array job's answer names at most this many tasks' stewards: failures and endings first


def _array_pick(evs: list[Evidence]) -> tuple[list[Evidence], int]:
    """An array's evidence cut to what an answer names (step 6): at most ARRAY_SAID tasks — a nonzero exit or an
    ending first, then the newest heard — and how many more tasks' stewards were heard. Evidence of no array (no task
    set) is kept whole."""
    if not any(e.task is not None for e in evs):
        return evs, 0
    heard = [e for e in evs if e.value not in ("none", "unread")]

    def rank(e: Evidence) -> tuple[int, float]:
        bad = e.value == "ending" or (e.value == "exited" and e.rc not in (0, None))
        return (0 if bad else 1, -float(e.at or e.heard_at or e.read_at or 0.0))

    picked: list[Evidence] = []
    for e in sorted(heard, key=rank):
        if len({p.task for p in picked} | {e.task}) <= ARRAY_SAID:
            picked.append(e)
    return picked, len({e.task for e in heard} - {p.task for p in picked})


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
    evs, more = _array_pick(evs)
    for e in evs:
        who = f"Its steward of task {e.task}" if e.task is not None else "Its steward"
        where = f"on {e.host}" if e.host else "on its node"
        what = SIGNAL_WORDS.get(e.reason or "", "a SIGTERM")
        rc = "with an exit code it could not read" if e.rc is None else str(e.rc)
        kind = "exit" if e.value == "exited" else "ending"
        quote = f"first-hand: its `{kind}`, read {_when(e.read_at)}"
        if e.value in ("exited", "ending") and e.earlier:
            told = f"its command exited {rc}" if e.value == "exited" else what
            run = ", of an earlier run of it," if e.task is not None else " of an earlier run of this job"
            out.append(f"{who}{run} (a newer run's steward has started since) reported "
                       f"{told} at {_when(e.at)} by its own clock {where} ({quote}); the scheduler's state above is "
                       "the record.")
        elif e.value == "running" and live:
            out.append(f"{who} answered just now: running {where} (first-hand: its `status` answer at "
                       f"{_when(e.read_at)}; it started at {_when(e.since)} by its own clock).")
        elif e.value == "exited" and e.answered:
            also = f"; ending: {what}" if e.reason else ""
            out.append(f"{who} answered just now: its command exited {e.rc} {where} (first-hand: its `status` "
                       f"answer at {_when(e.read_at)}{also}); the scheduler's accounting follows.")
        elif e.value == "ending" and e.answered:
            out.append(f"{who} answered just now: ending {where}: {what} (first-hand: its `status` answer at "
                       f"{_when(e.read_at)}); the scheduler's state above is the record.")
        elif e.value in ("exited", "ending") and sched == "ended" and _tied(e, ended_as, exit_code, ended_at):
            why = REASON_WORDS.get(e.reason or "", "a SIGTERM")
            if e.value == "exited":
                also = f"; then ending: {why}" if e.reason in REASON_WORDS else ""
                out.append(f"{who} reported its command exited {rc} at {_when(e.at)} {where} ({quote}{also}); "
                           "the scheduler's accounting follows.")
            else:
                had = f"; its command had exited {e.rc}" if e.rc is not None else ""
                out.append(f"{who} reported it ending at {_when(e.at)} {where}: {why} ({quote}{had}); the "
                           "scheduler's accounting follows.")
        elif e.value == "exited":
            also = f"; then {what}" if e.reason in SIGNAL_WORDS else ""
            out.append(f"{who} reported its command exited {rc} at {_when(e.at)} by its own clock {where} "
                       f"({quote}{also}); the scheduler's state above is the record.")
        elif e.value == "ending":
            had = f"; its command had exited {e.rc}" if e.rc is not None else ""
            out.append(f"{who} reported it ending at {_when(e.at)} by its own clock {where}: {what} "
                       f"({quote}{had}); the scheduler's state above is the record.")
        elif e.value == "reported" and live:
            out.append(f"{who} last reported at {_when(e.at)} by its own clock {where} (read "
                       f"{_when(e.heard_at)}); the scheduler's state above is the record.")
        elif e.value == "silent" and live:
            out.append(f"{who} last reported at {_when(e.at)} by its own clock {where} (read "
                       f"{_when(e.heard_at)}), and nothing since by our read at {_when(e.read_at)}: the scheduler's "
                       "state above is the record.")
    if more:   # an array's other tasks heard: counted, never said for them
        out.append(f"Stewards of {more} more task{'s' if more != 1 else ''} of this array were heard; at most "
                   f"{ARRAY_SAID} are named here.")
    return " ".join(out)


def said(led: Ledger, kind: str, ref: str, *, sched: str = "running", answers: Answers | None = None,
         ended_as: str | None = None, exit_code: int | None = None, ended_at: float | None = None,
         array: bool = False) -> str:
    """The record's steward evidence now, in words (`evidence`, then `words`): "" when it allows nothing. `answers`:
    the live `status()` answers this call had (`ask`); without them no steward reads as running. `ended_as`,
    `exit_code` and `ended_at`: the scheduler's end state, its exit code and when its end was first read (the job
    row's `sched_state`, `exit_code`, `ended_at`), which tie an `exit` or `ending` to the run that ended."""
    return words(evidence(led, kind, ref, _now(), answers, array=array), sched=sched, ended_as=ended_as,
                 exit_code=exit_code, ended_at=ended_at)


async def look(app: AppCtx, kind: str, ref: str, *, live: bool, running: bool, budget_s: float = STATUS_S) -> Answers:
    """All a status(job-…) spends on its steward, within ONE budget (STATUS_S, 6 s): while the scheduler lists the job
    (`live`), its mailbox read (READ_S); while it lists it running, one `status()` call to its current steward
    (`ask`, ASK_S); then `close_ended` with what is left. Each step is bounded by the lesser of its own bound and what
    is left; one cut off leaves its box for the next look. Returns the live answers. Stewards off on this server: no
    read and no ask, even of a record an earlier stewards-on server left — only the close (`close_ended`: the mailboxes
    of records the scheduler says ended, the one thing a server with stewards off still sends)."""
    deadline = time.monotonic() + budget_s

    def left() -> float:
        return deadline - time.monotonic()

    answers: Answers = {}
    led = ledger_session.ledger_if_it_opens(app)
    if app.stewards and live and led is not None and led.steward_box(kind, ref) is not None:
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
    led = ledger_session.ledger_if_it_opens(app)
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
    if last == "read" and not led.boxes_to_close(b["kind"], b["ref"]):
        return False   # its record opened again meanwhile (a facility session's next block on the same terms): kept
    ex = exchange.exchange_of(app)
    ids = [s["agent"] for s in led.stewards_of(b["kind"], b["ref"])] + [str(b["mailbox"])]
    bound = max(0.1, min(CALL_TIMEOUT_S, deadline - time.monotonic()))
    got = await asyncio.gather(*(asyncio.wait_for(_maybe(ex.end_mailbox(i)), bound) for i in ids),
                               return_exceptions=True)
    if any(isinstance(g, BaseException) for g in got):
        return False
    led.close_box(b["kind"], b["ref"], now=_now())
    return True
