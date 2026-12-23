from __future__ import annotations

import math
import time
import uuid
from collections.abc import Collection, Iterable
from typing import Any

from . import shapes
from .context import AppCtx, BlockClock, ShapeRuntime, facility_caps, facility_key
from .meter import base_id
from .runner import CanaryResult, answered_job
from .state import _state_dir


def node_hours(elapsed_s: float, nodes: int) -> float:
    """Node-hours a block of `nodes` nodes held for `elapsed_s` seconds: the spend clock's unit."""
    return (elapsed_s / 3600.0) * nodes


def estimate_spend(elapsed_s: float, nodes: int, charge_factor: float) -> float:
    """The cost of a block held `elapsed_s` seconds: its node-hours × `charge_factor` (HPC_BRIDGE_CHARGE_FACTOR, what
    one node-hour costs; 0.0 = free)."""
    return node_hours(elapsed_s, nodes) * charge_factor


def _line_count(text: str) -> int:
    """Lines as the SDK's `readlines()` counts them: one per newline, plus an unterminated last line."""
    return text.count("\n") + (1 if text and not text.endswith("\n") else 0)


def _n(count: int, unit: str) -> str:
    """`1 line`, `2,001 lines`."""
    return f"{count:,} {unit}" + ("" if count == 1 else "s")


def cut_output(text: str, max_chars: int, *, stream: str = "output", sdk_lines: int | None = None) -> tuple[str, bool]:
    """Bound one output stream for the agent: (the text to hand back, whether any of it was dropped).

    Keeps the END: errors, tracebacks and summaries land there, and the SDK's own silent cut (`sdk_lines`, its
    `snippet_lines`: past it only the last lines come back) keeps the end too, so the two compose into the true tail.
    The kept part starts at a whole line when that still keeps half the cap; otherwise (a long line just before a
    short last one: a one-line JSON result, then a trailer) it starts mid-line and says so. A cut is never silent: the
    text opens with a marker line naming the stream and what was dropped — counted "at least" when the received text
    is `sdk_lines` long, because the SDK may already have dropped lines it does not report."""
    sdk_cut = sdk_lines is not None and _line_count(text) >= sdk_lines
    if len(text) <= max_chars and not sdk_cut:
        return text, False
    start = max(len(text) - max_chars, 0)
    if start and text[start - 1] != "\n":  # mid-line: begin at the next whole line, if that keeps half the cap
        nl = text.find("\n", start)
        if nl >= 0 and len(text) - (nl + 1) >= max_chars // 2:
            start = nl + 1
    kept = text[start:]
    n_kept, n_dropped = _line_count(kept), text.count("\n", 0, start)  # `start` chars precede the kept part
    them = "it" if n_kept == 1 else "them"
    least = "at least " if sdk_cut else ""
    if start and text[start - 1] != "\n":  # the first kept line is shown from its middle
        first = "starting mid-line" if n_kept == 1 else "the first starting mid-line"
        shown = f"its last {_n(len(kept), 'char')} ({_n(n_kept, 'line')}, {first})"
        was = "was" if start == 1 else "were"
        gone = f"{least}{_n(start, 'char')} before {them} {was} dropped"
    elif start:
        shown = f"its last {_n(n_kept, 'line')} ({_n(len(kept), 'char')})"
        was = "was" if n_dropped == 1 else "were"
        gone = f"{least}{_n(n_dropped, 'line')} ({least}{_n(start, 'char')}) before {them} {was} dropped"
    else:  # only the SDK's line limit cut it: how much it dropped is unknown
        shown = f"its last {_n(n_kept, 'line')} ({_n(len(kept), 'char')})"
        gone = (f"the worker returns at most {sdk_lines:,} lines, so earlier ones may have been dropped "
                "(how many is unknown)")
    return f"[hpc-bridge: {stream} too long — showing only {shown}; {gone}]\n{kept}", True


def cut_streams(
    stdout: str, stderr: str, max_chars: int, *, sdk_lines: int | None = None
) -> tuple[str, str, str | None]:
    """Bound both streams of a result: (stdout, stderr, the notice when either was cut, else None). The marker in a
    cut stream says how much was dropped; the notice says how to read the whole output."""
    out, out_cut = cut_output(stdout, max_chars, stream="stdout", sdk_lines=sdk_lines)
    err, err_cut = cut_output(stderr, max_chars, stream="stderr", sdk_lines=sdk_lines)
    cut = [name for name, was_cut in (("stdout", out_cut), ("stderr", err_cut)) if was_cut]
    if not cut:
        return out, err, None
    return out, err, (
        f"{' and '.join(cut)} too long for one result: only the end is kept (errors and summaries land there), "
        "opening with a marker that says what was dropped. To read all of it, redirect it to a file on the "
        "facility (`cmd > out.log 2>&1`; the file stays for later calls) and read it in ranges: `wc -l out.log`, "
        "`head -n 100 out.log`, `sed -n '101,200p' out.log`, `tail -n 100 out.log`."
    )


# --- the session spend clock (split step 4, 2026-09-03: it belonged with estimate_spend) ---

def _block_nodes(rt: ShapeRuntime, app: AppCtx) -> int:
    """How many nodes this shape's block holds: its own config (what the scheduler is asked for), not the
    never-set `Profile` default — a 4-node block billed as 1 under-reported spend 4x (review 2026-09-05 #6b)."""
    try:
        return max(1, int(rt.user_endpoint_config.get("nodes_per_block") or app.profile.nodes_per_block or 1))
    except (TypeError, ValueError):
        return max(1, int(app.profile.nodes_per_block or 1))

# A billed block a worker answered on has run at least this long (on one node at least). Once the session has seen one
# (`AppCtx.billed_block_seen`), its figure is never below this: a billed block never reads 0, which an agent took for a
# free tier (code review 2026-12, #1) — not even when its clock is read, or banked, in the tick it started (a coarse
# clock, a stop at once). The free login shape never starts a clock, so a session that used only it reads 0.
_MIN_BILLED_S = 1.0
_QUEUED = ("PENDING", "Q", "H", "W")   # the words a probe lists a job by that has not started (`SeenPilots.jobs`)

def start_clock(rt: ShapeRuntime, app: AppCtx, reservation: str | None) -> None:
    """The block a yes was just recorded for takes the ledger row that yes reserved (governance.block_admission): from
    here its hours are counted there too. None: it has no row (the ledger was busy, its walltime is not known), and its
    hours are the in-memory total's alone. Where there is a ledger it has its clock all the same, under an id no row
    has: its job is then never given to a row of another block (spend_view._no_row)."""
    if reservation is None and (app.ledger is not None or (_state_dir() / "ledger.sqlite3").exists()):
        reservation = f"no-row-{uuid.uuid4().hex}"
    rt.block.reservation = reservation
    app.blocks_asked += 1
    rt.block.number = app.blocks_asked
    app.blocks_open[rt.block.number] = app.state.endpoint_id
    if reservation is not None:
        app.block_clocks[reservation] = BlockClock(nodes=_block_nodes(rt, app),
                                                   metered=facility_caps(app).can_meter_scheduler,
                                                   endpoint_id=app.state.endpoint_id)


def unstart_clock(rt: ShapeRuntime, app: AppCtx, reservation: str | None) -> None:
    """The yes `reservation` was made for did not stand: nothing was asked for on it, so the block gives it back (the
    caller drops the row). A block it was taken by and let go of since keeps it: that one was asked for."""
    clock = clock_of(app, reservation)
    if rt.block.reservation == reservation and (clock is None or clock.ended is None):
        app.blocks_open.pop(rt.block.number, None)
    if clock is not None and clock.ended is None:
        del app.block_clocks[str(reservation)]
        if rt.block.reservation == reservation:
            rt.block.reservation = None


def clock_of(app: AppCtx, reservation: str | None) -> BlockClock | None:
    """The clock a block's reservation is counted on (`AppCtx.block_clocks`), or None: the block has none (there is no
    ledger), so its hours are the in-memory total's alone."""
    return app.block_clocks.get(reservation) if reservation is not None else None


def accrue(rt: ShapeRuntime, app: AppCtx, hours: float) -> None:
    """THE way a runtime's block adds node-hours to the spend clock: to the runtime's own total and to the block's
    reservation, whose ledger row says them (spend_view)."""
    rt.spend_accrued += hours
    if (clock := clock_of(app, rt.block.reservation)) is not None:
        clock.hours += hours


def end_block(rt: ShapeRuntime, app: AppCtx, how: str, *, queued: bool = False) -> None:
    """This runtime lets go of its block for good (a stop, a reap, a switch, a refused submission), its clock already
    banked: `how` (`BlockClock.ended`) is what its reservation's row is settled by (spend_view.write_clocks). Said once:
    a block already let go of keeps its first word. Its scheduler job, which the accounting settles it by: the one its
    worker named — in an answer nobody waited for, too: that block ran — else the pilot its own user endpoint told of.
    A pilot a probe only guessed (`SeenPilots.exact`) may be its own, as may any a release of its endpoint cancels
    (`offer_cancelled`): asked once everything there is gone (`all_gone`). A probe never says that a job had not started
    (it may have, since): only that one had."""
    if how == "refused":
        app.blocks_open.pop(rt.block.number, None)
    clock = clock_of(app, rt.block.reservation)
    if clock is not None and clock.ended is None:
        late, pilots = late_answer(rt), rt.pilots
        clock.ended, clock.queued, clock.until = how, queued, rt.block.clock_stopped_at
        clock.seen = clock.seen or late is not None
        clock.job = rt.block.job or clock.job or (late.worker_job if late is not None else None)
        clock.endpoint_id = clock.endpoint_id or app.state.endpoint_id
        if pilots is not None and pilots.subject and clock.job is None:
            if pilots.exact:
                clock.job = pilots.subject
            else:
                clock.maybe = (*clock.maybe, pilots.subject)
        if pilots is not None and clock.endpoint_id is not None:
            started = {base_id(job) for job, _, _, word in pilots.jobs if word not in _QUEUED}
            for other in _clocks_on(app, clock.endpoint_id):
                other.waiting -= started
        clock.checks = tuple(sent[0] for sent in getattr(rt.runner, "sent_checks", list)())


def late_answer(rt: ShapeRuntime) -> CanaryResult | None:
    """An ok answer, dated, of a check that answered after its caller stopped waiting (the runner's `canary_answer`:
    read, never waited on): the block it ran on was up then. None when there is none."""
    late = getattr(rt.runner, "canary_answer", lambda: None)() if rt.runner is not None else None
    return late if isinstance(late, CanaryResult) and late.ok and late.answered_at is not None else None


def place_clocks(app: AppCtx) -> None:
    """A block asked for before its endpoint's id was known is on that endpoint, once it is."""
    for on in app.views():
        for rt in on.shapes.values():
            if (clock := clock_of(app, rt.block.reservation)) is not None and clock.endpoint_id is None:
                clock.endpoint_id = on.state.endpoint_id


def _clocks_on(app: AppCtx, endpoint_id: str) -> list[BlockClock]:
    """The clocks of the session's blocks on `endpoint_id`, those whose row says how they ended too: a block's engine
    may start another in its place after that."""
    place_clocks(app)
    return [c for c in app.block_clocks.values() if c.endpoint_id == endpoint_id]


def offer_cancelled(app: AppCtx, endpoint_id: str, jobs: Iterable[str], *, waiting: Collection[str] = ()) -> None:
    """A release of `endpoint_id` cancelled `jobs`, whatever else became of it. A block there that no worker ever
    answered on may be one of them, or one was started in a block's place: kept on the clocks there until a row stands
    for each (spend_view). `waiting`: those that had not started when it listed them; the last release to list a job
    says which it was."""
    jobs = list(jobs)
    listed = {base_id(j) for j in jobs}
    queued = listed & {base_id(j) for j in waiting}
    for clock in _clocks_on(app, endpoint_id):
        clock.maybe = tuple(dict.fromkeys((*clock.maybe, *jobs)))
        clock.waiting = (clock.waiting - listed) | queued


def release_unread(app: AppCtx, endpoint_id: str) -> None:
    """A release of `endpoint_id` may have gone out, and its answer never came: a job it cancelled has no name here, so
    a later one that finds nothing left there does not show that no block came (spend_view)."""
    for clock in _clocks_on(app, endpoint_id):
        clock.unread = True


def all_gone(app: AppCtx, endpoint_id: str, *, asked: int | None = None, queued: bool = False) -> None:
    """No block of `endpoint_id` is left: a confirmed stop, a teardown's confirmed release. What each of the session's
    own there came to can now be said — less, while a check of ours may still be `queued` there (a teardown, before its
    endpoint is deleted), that no block will come of it. A check that ran after its block was let go of ran on a block
    that came up for it: on the job its answer names, else on one nothing here can name. `asked`: `AppCtx.blocks_asked`
    before that release began, which says nothing of a block asked for since. None: every block there (a teardown, whose
    own last step cancels what is left on the endpoint as it is deleted)."""
    if not queued:
        for n, on in list(app.blocks_open.items()):
            if (asked is None or n <= asked) and (on or app.state.endpoint_id) == endpoint_id:
                del app.blocks_open[n]
    for clock in _clocks_on(app, endpoint_id):
        if clock.ended is None:
            continue
        clock.gone, clock.queued = True, queued
        for ran, job in (_check_ran(app, check) for check in clock.checks):
            if job is not None:
                clock.maybe = (*clock.maybe, job)
            clock.unread = clock.unread or (ran and job is None)


def _check_ran(app: AppCtx, check: Any) -> tuple[bool, str | None]:
    """Did `check` (a canary's future) run, by its own answer or by what a stop's look read at the service
    (`AppCtx.resolved_checks`), and in which scheduler job, where the answer is here to say?"""
    if check.done() and not check.cancelled() and check.exception() is None:
        return True, answered_job(check.result())
    return app.resolved_checks.get(str(getattr(check, "task_id", None))) == "ok", None


def _bank_warm_interval(rt: ShapeRuntime, app: AppCtx, *, until: float | None = None) -> None:
    """Fold the elapsed warm interval into the node-hours held and stop the clock. `until` (monotonic) ends the
    interval earlier than now — when the block is known to have been released at an estimated time (its idle
    window or walltime ran out while nobody was calling), so the gap after it is not billed."""
    if rt.warm_since is not None:
        end = time.monotonic() if until is None else min(time.monotonic(), until)
        accrue(rt, app, node_hours(max(0.0, end - rt.warm_since), _block_nodes(rt, app)))
        rt.warm_since = None
        if rt.block.since is not None:  # the block keeps its identity: if it answers again, its clock resumes here
            rt.block.clock_stopped_at = end

def _billable(rt: ShapeRuntime) -> bool:
    """LocalProvider (login-node) shapes consume no allocation, so they don't bill."""
    return shapes.billable(rt.user_endpoint_config)

def _settle_billing(rt: ShapeRuntime, app: AppCtx, block: str) -> None:
    """Drive the session-spend clock from TRUE worker presence (the canary), not manager
    liveness. Banking on warm->not-warm makes spend survive an idle block release without
    over-counting the idle gap (the clock stays stopped while cold) — closes the over-report
    without the symmetric under-report of simply resetting. Login (LocalProvider) shapes are
    not billable, so their clock never starts and nothing accrues."""
    if block == "warm" and _billable(rt):
        if rt.warm_since is None:
            rt.warm_since = time.monotonic()
        app.billed_block_seen = True
        if (clock := clock_of(app, rt.block.reservation)) is not None:
            clock.seen = True
        app.billed_on.add(facility_key(app))   # (a runtime is one binding's: the facility bound now is its own)
    else:
        _bank_warm_interval(rt, app)

def _held(rt: ShapeRuntime, app: AppCtx, now: float | None = None) -> float:
    """Node-hours this shape's blocks have held: what is banked, plus the warm interval still running."""
    held = rt.spend_accrued
    if rt.warm_since is not None:
        held += node_hours(max(0.0, (time.monotonic() if now is None else now) - rt.warm_since), _block_nodes(rt, app))
    return held


def held_hours(app: AppCtx, now: float) -> float:
    """The node-hours every compute block of the session has held to `now` (monotonic), on every facility: the ones it
    is connected to, and the blocks it has released on any binding — so a re-bind (a connect, a teardown, a facility
    detach) never drops what an earlier binding billed (the user's decision of 2026-12-06; `AppCtx.released_spend`). A
    block let go of while D9's clock ran on it, its earlier work still out, is counted on its own record
    (`AppCtx.left_behind`)."""
    held = app.released_spend
    for on in app.views():
        held += sum(_held(rt, on, now) for rt in on.shapes.values())
        held += sum(node_hours(max(0.0, now - b.since), b.nodes) for b in on.left_behind)
    return held


def _running(app: AppCtx, reservation: str) -> list[tuple[float, int]]:
    """The intervals still running on the block of `reservation`: (since, monotonic; its nodes) — its runtime's, or the
    record's it was let go of on (`AppCtx.left_behind`)."""
    out = []
    for on in app.views():
        out += [(rt.warm_since, _block_nodes(rt, on)) for rt in on.shapes.values()
                if rt.block.reservation == reservation and rt.warm_since is not None]
        out += [(b.since, b.nodes) for b in on.left_behind if b.reservation == reservation]
    return out


def clock_runs(app: AppCtx, reservation: str) -> bool:
    """Is the clock of the block of `reservation` running?"""
    return bool(_running(app, reservation))


def clock_hours(app: AppCtx, reservation: str, now: float) -> float:
    """The node-hours the block of `reservation` has held to `now` (monotonic): the part of `held_hours` that its
    ledger row says (spend_view)."""
    clock = clock_of(app, reservation)
    if clock is None:
        return 0.0
    return clock.hours + sum(node_hours(max(0.0, now - since), nodes) for since, nodes in _running(app, reservation))

def _factor(app: AppCtx) -> float | None:
    """The charge factor the session's figure is priced at: HPC_BRIDGE_CHARGE_FACTOR, what a node-hour costs in ONE
    allocation's units — so only while the session's blocks have billed on one facility at most (`AppCtx.billed_on`).
    Once a second facility's have, None: a node-hour there is not priced as one here (review round 1, 2026-12-06: one
    factor had priced every facility's hours and called the sum one allocation's billing units)."""
    return app.charge_factor if len(app.billed_on) <= 1 else None

def spend_unit(app: AppCtx) -> str:
    """What the in-memory clock counts: node-hours — or billing units, where HPC_BRIDGE_CHARGE_FACTOR says what one
    node-hour costs in the allocation's units and the session has billed on that one facility only (`_factor`). The
    envelope's two units (resources.NODE_HOURS, BILLING_UNITS), never mixed: the whole session's figure is in one."""
    return "node-hours" if _factor(app) is None else "billing units"

def _priced(app: AppCtx, held: float) -> float:
    """`held` node-hours in the session's unit (`spend_unit`): as they are, or × the charge factor while it applies
    (`_factor`; 0: the user's word that the machine does not meter its blocks)."""
    factor = _factor(app)
    return held if factor is None else held * factor

def _session_spend(rt: ShapeRuntime, app: AppCtx) -> float:
    return _priced(app, _held(rt, app))

def _total_session_spend(app: AppCtx) -> float:
    """What the session's own clock says its compute blocks have billed (`held_hours`), in `spend_unit`. Once a billed
    block has run, above 0 (`_MIN_BILLED_S`); 0 only where none has, or the factor is 0. The clock behind each block's
    ledger row, and the whole figure where there is no ledger; an answer's `session_spend` is spend_view.session_bill,
    which reads the rows."""
    held = held_hours(app, time.monotonic())
    if app.billed_block_seen:
        held = max(held, node_hours(_MIN_BILLED_S, 1))
    return _priced(app, held)

def spend_words(spent: float, unit: str) -> str:
    """The session's spend as a sentence says it, with its unit: "≈ 1.24 node-hours" — rounded up, and to 4 decimals
    below 0.01, so a billed block's figure never reads 0."""
    if spent <= 0:
        return f"0 {unit}"
    places = 2 if spent >= 0.01 else 4
    scale = 10 ** places
    return f"≈ {math.ceil(spent * scale - 1e-9) / scale:.{places}f} {unit}"
