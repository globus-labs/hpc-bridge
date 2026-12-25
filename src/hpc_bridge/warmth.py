"""The warmth state machine and task-handle bookkeeping (split steps 7–8, 2026-09-03).

Per resource shape: build/reuse the Executor (`_runner_for`), prove a worker is live with the canary
(`_confirm_worker`), gate a billed block behind the spend floor (`_provision`, `_apply_partition`,
`_apply_account`, `_apply_resources`, `_apply_walltime`), record the sticky no-account verdict and the
transient-conflict count, and drop shapes (`_drop_compute_shape`, `_drop_all_shapes`,
`_forget_identity_verdicts`). Task handles — a command
still running past the sync-wait — are registered, resolved and drained here too, because the runner
rebuild and the canary consult them (a live task IS warmth), which is why steps 7 and 8 ship together.

Every function here runs under `app.lock` held by the caller in `server` — except `_drop_compute_shape`, which
takes the lock itself, `_endpoint_gone`, a web call deliberately made OFF the lock (don't add one inside
either), and `_register_task` when a cancelled call registers its still-running command in one synchronous step
without the lock (nothing can interleave without an await). Tests patch
`warmth._provision` / `warmth._drop_compute_shape`; `server` calls those two through the module and
re-exports every name for imports.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import inspect
import json
import math
import queue
import secrets
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import replace
from pathlib import Path
from typing import Any, Literal, TypeGuard, overload

from globus_compute_sdk.errors import SerdeError, TaskExecutionFailed

from . import dispatch, display, earlier, envs, live_work, resources, session_shell
from .block_runner import BlockDrivers, BlockRunner, CommandLost, NotTakenOver
from .config import (
    CANARY_TTL_S,
    SYNC_WAIT_S,
    TASK_CEILING_MARGIN_S,
    TRANSIENT_CONFLICT_LIMIT,
    _parse_hhmmss,
    _task_ceiling_s,
    canary_timeout_s,
)
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    Block,
    DeadPilot,
    DroppedConfigError,
    LeftBehind,
    LeftBlock,
    LetGoRow,
    LoginLearning,
    Presumed,
    Reap,
    Rejection,
    SeenPilots,
    SentCheck,
    ShapeRuntime,
    SshLeft,
    Switch,
    TaskHandle,
    _idle_release_s,
    _left_state,
    _supported_shapes,
    ask_preauth,
    call_words,
    facility_caps,
    facility_key,
    facility_meta,
    facility_ssh,
    facility_uep,
    scheduler_of,
)
from .cost import (
    _bank_warm_interval,
    _billable,
    _block_nodes,
    _settle_billing,
    _total_session_spend,
    accrue,
    clock_of,
    end_block,
    late_answer,
    node_hours,
    start_clock,
)
from .facility.remote import BLOCK_MAX as _BLOCK_MAX  # the block-request numbers `_fresh_block` draws
from .facility.remote import block_number as _block_number
from .ledger import HOLDING as _ROW_HOLDING
from .lifecycle import BlockState, EndpointState, ProvisionResult, ensure_warm
from .login import NO_LOGIN, LoginExpiredError, LoginNeededError
from .models import ShellOutcome, Submission
from .notices.block import _submit_rejection_cause
from .notices.outcomes import _with_submission_notice, cancelled_words
from .notices.phrases import personal_route_pointer
from .notices.spend import _spend_floor_guidance, _terms_line
from .runner import (
    CANARY_READS_S,
    HANDLES_UNREAD,
    CanaryResult,
    GlobusRunner,
    Look,
    SubmitAnswer,
    _no_account_failure,
    _scheduler_refused,
    _submit_rejected,
    _transient_dispatch_failure,
    answered_at,
    broken_endpoint_env,
    check_out_still,
    may_have_queued,
    never_sent,
    queued_cause,
    service_failure,
    stream_broke,
)
from .sched_adapter import adapter_for
from .shapes import SHAPES, shape_config
from .state import SentCheckStore
from .terms import block_key, block_size, block_terms, queue_word, size_key, with_default_gpus


def _shape_reject(app: AppCtx, shape: str) -> str | None:
    """A notice if `shape` isn't served by the bound facility, else None. Checked BEFORE any
    _shape_runtime(app, shape) so an unsupported shape never gets a ShapeRuntime/runner (a submit
    with it would be refused server-side and would shut the Executor down — see _confirm_worker)."""
    if shape in SHAPES and shape not in _supported_shapes(app):
        return (
            f"shape {shape!r} isn't available on this facility (a compute-only multi-user endpoint: "
            "no free login node; its schema refuses a LocalProvider block). Use shape='compute' — a "
            "block stays warm between calls (init_blocks=1 + the facility's idle-release), so cheap "
            "follow-up commands don't re-queue. " + personal_route_pointer(app)
        )
    return None

def _seed_uec(app: AppCtx, shape: str, *, session_size: bool = True) -> dict:
    """The user_endpoint_config a NEW runtime of `shape` starts with: the facility's defaults (SlurmFacility) merged
    with the shape's template vars, fitted to a facility MEP's schema, and — on the compute shape — the session's
    partition, account and walltime choice and, unless `session_size` is False, its block size (a campaign pool's
    config is not the session's block: the demo of 2026-11-03 sent the session's cores_per_node with one). Builds
    nothing: connect_facility reads the next block's terms from it too."""
    defaults: dict = {}
    ct = facility_uep(app).config_template
    if ct is not None:
        result = ct(app.profile)
        if isinstance(result, tuple):  # SlurmFacility -> (template_str, defaults)
            defaults = result[1]
        # LocalFacility/FakeFacility return a plain dict (rendered engine) -> no UEP defaults
    if not isinstance(defaults, dict):
        defaults = {}
    uec = {**defaults, **shape_config(shape)}
    # a facility MEP fits the config to ITS published schema (drops keys it rejects, pins worker versions)
    uec = facility_uep(app).sanitize_uec(uec)
    if uec.get("compute"):  # the session's partition/account/size/walltime outlive a stop, as _repoint writes them
        for key, value in app.compute_choice.items():
            if not session_size and key in resources.SIZE_KEYS:
                continue
            if value is None:  # a size the session cleared (whole_node=True clears a slice's cores and memory)
                uec.pop(key, None)
            else:
                uec[key] = value
        # the route's default GPUs, by the block's partition, unless the session chose its GPUs (gpus=0 included)
        with_default_gpus(app, uec, asked=session_size and resources.GPUS in app.compute_choice)
    return uec

def _shape_runtime(app: AppCtx, shape: str) -> ShapeRuntime:
    """Resolve (and lazily build) the per-shape runtime, seeded by `_seed_uec`."""
    if shape not in SHAPES:
        raise ValueError(f"unknown shape {shape!r}")
    rt = app.shapes.get(shape)
    if rt is None:
        rt = ShapeRuntime(user_endpoint_config=_seed_uec(app, shape))
        app.shapes[shape] = rt
    return rt

# A task's ceiling runs from when it STARTS on a worker; its handle's clock runs from the submit. So a pending task past
# its ceiling (measured from the submit) may be lost — or only queued (behind a block relaunched at walltime, or behind
# another task), and a relaunching block still reads `running` (Parsl relaunches it). Every guard keeps treating it as
# live, with ONE exception: on a facility multi-user endpoint nothing can cancel a task and its manager stays online
# (it is never ORPHANED), so stop and the detach would wait on a lost one forever. There, a task pending past its
# ceiling plus this grace is presumed lost and no longer holds them (calls._block_work); everything else still waits.
_LOST_TASK_GRACE_S = 600.0

def _past_ceiling(h: TaskHandle, now: float | None = None) -> bool:
    """A task still pending past its ceiling, counted from its submit: queued (behind another task or a relaunching
    block), or lost."""
    now = time.monotonic() if now is None else now
    return not h.future.done() and now - h.submitted_at > h.ceiling_s

def _overdue(h: TaskHandle, now: float | None = None) -> bool:
    """Pending past its ceiling plus _LOST_TASK_GRACE_S: presumed lost — for a facility endpoint's stop/detach only."""
    now = time.monotonic() if now is None else now
    return not h.future.done() and now - h.submitted_at > h.ceiling_s + _LOST_TASK_GRACE_S

def _live_task_handles(app: AppCtx, shape: str) -> list[tuple[str, TaskHandle]]:
    """(task_id, handle) for this shape whose task is still RUNNING (future not yet done) — i.e. still
    holding the block. The warmth signal and the stop/swap/session-busy guards all key off this. A command whose
    block's job is known to have ended holds nothing, though its result is still looked for (`Block.over`)."""
    return [(tid, h) for tid, h in app.tasks.items() if h.shape == shape and not h.future.done()
            and (h.block is None or h.block.over() is None)]

def _same_block(rt: ShapeRuntime | None, block: Block | None) -> TypeGuard[ShapeRuntime]:
    """Is evidence gathered on `block` (a task's result, a batch row's, a pilot probe's reading) about `rt`'s block? The
    one rule (the modelling review's M1 C2): only the very record it was gathered on. A reap, a rejection and a switch
    each start a fresh `Block`, so a task of the block before them never vouches for the one after — nor does a task of
    a runtime a release dropped (its record is that runtime's)."""
    return rt is not None and block is not None and rt.block is block

def _on_live_block(rt: ShapeRuntime | None, block: Block | None) -> TypeGuard[ShapeRuntime]:
    """`_same_block`, and that block's job is not known to have ended: only then is a command's answer proof of life
    (what a node wrote down before its job ended is read afterwards)."""
    return _same_block(rt, block) and rt.block.over() is None

def _let_go_ended(app: AppCtx, r: LetGoRow) -> bool:
    """A let-go row has ended, on evidence: its own future resolved, or the ledger's row for its attempt was settled by
    the server that holds the batch now (a later attempt, or a state that no longer holds the block). A ledger that
    cannot be read, or that knows no such row, says nothing: the row is still out."""
    if r.future.done():
        return True
    led = app.ledger
    if led is None:
        return False
    try:
        t = led.task(r.batch_id, r.index)
    except Exception:  # noqa: BLE001 - no evidence from this read
        return False
    return t is not None and (int(t.get("attempt") or 0) != r.attempt or t.get("state") not in _ROW_HOLDING)

def _let_go_out(app: AppCtx) -> list[LetGoRow]:
    """Rows of batches another server took over still out on the bound endpoint (`live_work.let_go`), each until it ends
    on evidence (`_let_go_ended`): no time bound ends one (review round 4, N8: a row queued behind a relaunched block
    ran past the one round 3 guessed). Those that ended are dropped from `AppCtx.let_go_rows`."""
    app.let_go_rows = [r for r in app.let_go_rows if not _let_go_ended(app, r)]
    return [r for r in app.let_go_rows if r.endpoint_id == app.state.endpoint_id]

def _lives_on(fut: Any) -> bool:
    """A future that FAILED on the client's side alone — not the service's verdict (TaskExecutionFailed) — on a task the
    web service registered (a task id): e.g. "SDK thread quit unexpectedly.", which fails every open future while the
    tasks live on. Its end says nothing of the task's."""
    if not fut.done() or fut.cancelled() or getattr(fut, "task_id", None) is None:
        return False
    exc = fut.exception()
    return exc is not None and not isinstance(exc, TaskExecutionFailed | CommandLost)

EarlierWork = TaskHandle | LetGoRow | ShapeRuntime

def _still_out(app: AppCtx, w: EarlierWork) -> bool:
    """Is this work still out, on its own evidence? A poll handle until its future resolves (one whose future failed on
    the client's side alone never resolves here: `_lives_on`); a let-go row until it ends (`_let_go_ended`); a runtime
    while a call of it is inside its sync-wait or a batch row of it is out."""
    if isinstance(w, TaskHandle):
        return not w.future.done() or _lives_on(w.future)
    if isinstance(w, LetGoRow):
        return not _let_go_ended(app, w)
    return bool(w.inflight or w.batch_inflight)

def _earlier_block_work(app: AppCtx, shape: str, rt: ShapeRuntime) -> list[EarlierWork]:
    """Work of ours sent on an EARLIER block of this shape still out on the bound endpoint — empty when none is: a poll
    handle whose block is not the current one (a reap, a rejection or a switch since it was sent) — also once something
    let go of it while its task runs on (a poll that found the endpoint offline: `Block.behind_held` keeps it) — the
    runtime itself while a call inside its sync-wait or a batch row went out on one (its counts beyond the block's own:
    `Block.waiting`, `Block.rows`), a runtime a release retired under a call still in its sync-wait
    (`_released_waiting`), or a row of a batch another server took over (`_let_go_out`). The new block's check can
    queue behind it — on a single-worker block it does — so the new block may bill while it reads provisioning
    (`_billed_behind`). Each is out until evidence says it ended (`_still_out`), never until a guess at its end: a
    task's ceiling runs from its start on a worker, so one pending past its ceiling and the grace from its submit may
    only be queued — behind the very block confirmed now (review round 4, N8: round 3 took it for lost)."""
    out: list[EarlierWork] = [h for h in app.tasks.values()
                              if h.shape == shape and not _same_block(rt, h.block) and _still_out(app, h)]
    seen = {id(h) for h in out}
    out += [w for w in rt.block.behind_held if isinstance(w, TaskHandle) and id(w) not in seen and _still_out(app, w)]
    if rt.inflight > rt.block.waiting or rt.batch_inflight > rt.block.rows:
        out.append(rt)
    if shape == DEFAULT_SHAPE:
        out.extend(_released_waiting(app))
        out.extend(r for r in _let_go_out(app) if not _same_block(rt, r.block))
    return out

def _work_ended_by(held: list[EarlierWork], now: float) -> float:
    """The latest the earlier work in `held` — what the last call found out (`Block.behind_held`), none of it out any
    more (`_still_out`) — can have run: a poll handle to its own end (`done_at`); a let-go row, a runtime's call or
    row, and a handle whose end is not stamped (a cancel) leave no date of their end, so to now — the first call that
    finds them ended."""
    ends = []
    for w in held:
        if not isinstance(w, TaskHandle) or w.done_at is None:
            return now
        ends.append(w.done_at)
    return min(now, max(ends, default=now))

def _billed_behind(app: AppCtx, shape: str, rt: ShapeRuntime, *, checked: bool, answered: bool) -> bool:
    """D9 (the user's clock decision of 2026-12-06; the modelling review's M5 P4): is this confirmed block, which
    nothing has answered on, billed as warm all the same? Work we sent on an earlier block (`_earlier_block_work`) is
    still out on the user endpoint its check went to: the check can queue behind that work — on a single-worker block
    it does — and read provisioning while the block bills. The clock runs from the confirmation (`_provision`) while
    that work is out — for as long as it is: only evidence ends it (review round 4, N8), and the answers say why it
    runs (`_behind_note`) — and after it ends to the latest the block it ran on could idle to: its idle window plus
    _RELEASE_BOUND_S from the latest that work can have run (`_work_ended_by`: a poll handle's own end; work that
    leaves no date of its end, the first call that finds it ended), or to that point when no idle window is known. Not
    for a block that answered (`answered`, or `since`: the bill starts at its proof), a terminal verdict (a `down`
    leaves no clock), nor a block whose request went to a user endpoint of its own (`Block.own_endpoint`: no earlier
    work waits there). A call that sent no check (`checked`: the manager offline) never starts the clock — nothing of
    it can queue — but once it runs, nothing that looked at no block stops it (`_bank_unless_behind`, the one way
    those sites stop a clock). It ends at its bound, or with the block (a stop, a release, a reap, a terminal verdict);
    a block let go of while it runs is counted on (`_carry_behind`). The accepted cost: work that never resolves (a
    truly lost task) holds it until one of those."""
    blk = rt.block
    if (answered or not _billable(rt) or not rt.spend_confirmed or blk.since is not None
            or rt.confirmed_at is None or blk.own_endpoint or blk.driver is not None or _terminal_failure(rt)):
        return False
    if not checked and blk.behind_from is None:
        return False
    held = _earlier_block_work(app, shape, rt)
    if held:
        blk.behind_until, blk.behind_held = None, held
        return True
    if rt.warm_since is None:   # it never started, or has been banked
        return False
    now = time.monotonic()
    if blk.behind_until is None:   # the work has ended since the last call: the block it ran on idles on from its end
        ended, idle = _work_ended_by(blk.behind_held, now), _idle_window(app)
        blk.behind_until = ended + idle + _RELEASE_BOUND_S if idle else ended
    if now < blk.behind_until:
        return True
    _bank_warm_interval(rt, app, until=blk.behind_until)
    return False

def _bank_unless_behind(app: AppCtx, shape: str, rt: ShapeRuntime) -> None:
    """Stop `rt`'s spend clock where nothing was learnt about its block — a call that raised before its check
    (`_provision`), a runner rebuild (`_runner_for`), a poll that found the manager offline (server `_poll_task`) —
    except D9's (`_billed_behind`), which only its bound or the block's end stops (a stop, a release, a reap, a
    switch). The one way those sites stop a clock: each banked D9's on its own, and nothing started it again where it
    stopped, so the stretch after was in no figure (review rounds 2 and 3, N1 and N5)."""
    if not _billed_behind(app, shape, rt, checked=False, answered=False):
        _bank_warm_interval(rt, app)

def _carry_behind(app: AppCtx, shape: str, rt: ShapeRuntime) -> None:
    """A block let go of (`_leave_block`: a re-bind, a switch, a facility endpoint's stop or detach) while D9's clock
    runs on it (`_billed_behind`): nothing has answered on it, and the earlier work its check may queue behind is
    still out there — or has ended, the idle bound after it not yet passed — so it may bill on (review round 4, N9: it
    was banked at the leave, with no tail). Work ended: banked at once to that bound (`Block.behind_until`), beyond now
    when that is still ahead, as a block left is banked to its latest end. Work still out: its clock moves to a record
    of its own (`AppCtx.left_behind`), counted in the session's spend until the same evidence ends it
    (`_settle_left_behind`). Either way the runtime's clock stops, so nothing counts it twice. Callers hold app.lock."""
    if rt.warm_since is None or not _billed_behind(app, shape, rt, checked=False, answered=False):
        return
    blk = rt.block
    if blk.behind_until is not None:
        accrue(rt, app, node_hours(max(0.0, blk.behind_until - rt.warm_since), _block_nodes(rt, app)))
    else:
        app.left_behind.append(LeftBehind(since=rt.warm_since, nodes=_block_nodes(rt, app),
                                          work=list(blk.behind_held), idle=_idle_window(app),
                                          endpoint_id=app.state.endpoint_id, job=blk.job, scheduler=scheduler_of(app),
                                          no_stop=not facility_caps(app).can_cancel_blocks,
                                          reservation=blk.reservation))
        blk.reservation = None   # its ledger row goes with that record: only its end ends it (`_bank_behind`)
    rt.warm_since = None

def _bank_behind(app: AppCtx, b: LeftBehind, until: float, how: str) -> None:
    """The end of a block let go of while D9's clock ran on it (`AppCtx.left_behind`): its hours to `until` go to the
    session's spend and to its ledger row's clock, which ends `how` (`BlockClock.ended`)."""
    hours = node_hours(max(0.0, until - b.since), b.nodes)
    app.released_spend += hours
    if (clock := clock_of(app, b.reservation)) is not None:
        clock.hours += hours
        clock.ended, clock.until = clock.ended or how, until

def _settle_left_behind(app: AppCtx) -> None:
    """End the clocks of the blocks let go of while D9's ran on them (`AppCtx.left_behind`), on the same evidence D9
    reads: once none of a block's earlier work is out (`_still_out`), it is banked into the session's spend
    (`AppCtx.released_spend`) to its idle window and the release margin after the latest that work can have run
    (`_work_ended_by`) — to that end, with no idle window known — beyond now when that is still ahead. Read by every
    answer that carries the figure (calls._fills_spend). Nothing here awaits."""
    now, kept = time.monotonic(), []
    for b in app.left_behind:
        if any(_still_out(app, w) for w in b.work):
            kept.append(b)
            continue
        ended = _work_ended_by(b.work, now)
        _bank_behind(app, b, ended + b.idle + _RELEASE_BOUND_S if b.idle else ended, "left")
    app.left_behind = kept

def _end_left_behind(app: AppCtx, eid: str | None) -> None:
    """Every block of endpoint `eid` has ended — a stop's release confirmed there, or its teardown — and with them the
    blocks let go of there while D9's clock ran on them (`AppCtx.left_behind`), and the work they ran: banked to now,
    after the release."""
    now, kept = time.monotonic(), []
    for b in app.left_behind:
        if b.endpoint_id == eid:
            _bank_behind(app, b, now, "released")
        else:
            kept.append(b)
    app.left_behind = kept

def _work_words(app: AppCtx, work: list[EarlierWork]) -> tuple[str, str]:
    """(what, what says when it ends) for D9's earlier work, as `_behind_note` says them. `poll_task` is named only for
    a task the agent can still poll for its end: its handle is here and its result has not come back (review round 5,
    F1: a result the client lost reads `failed` to a poll while its task runs on)."""
    names = {id(h): tid for tid, h in app.tasks.items()}
    what, ends = [], []
    for w in work:
        tid = names.get(id(w)) if isinstance(w, TaskHandle) else None
        if isinstance(w, TaskHandle) and tid is not None and not w.future.done():
            what.append(f"task {tid!r}")
            ends.append(f"poll_task({tid!r}) says when")
        elif isinstance(w, TaskHandle) and tid is not None:
            what.append(f"task {tid!r} (its result was lost on the way back here, and it runs on: no poll can say "
                        "when it ends)")
        elif isinstance(w, TaskHandle):
            what.append(f"the task running {w.command[:60]!r} (let go of here: its result can no longer be polled)")
        elif isinstance(w, LetGoRow):
            what.append(f"a row of {w.batch_id} (another hpc-bridge server holds that batch now)")
            ends.append(f"status({w.batch_id!r}) says when it settles")
        else:
            what.append("a command still inside its sync-wait, or a batch row")
    return ", ".join(dict.fromkeys(what)), "; ".join(dict.fromkeys(ends))

def _cancel_words(job: str | None, scheduler: str) -> str:
    """The user's own way to end a block of ours where hpc-bridge has none (a facility endpoint): its job's cancel, run
    in their own terminal on the facility."""
    cancel, listing = adapter_for(scheduler).cancel, adapter_for(scheduler).user_jobs_listing
    if job:
        return f"`{cancel} {job}` in their own terminal on the facility"
    return f"`{cancel} <job>` in their own terminal on the facility (its job is not known here: `{listing}` lists it)"

def _behind_note(app: AppCtx, *, stop_refused: Callable[[], bool]) -> str | None:
    """While D9's clock runs with its earlier work out — on the bound compute block, or on one let go of
    (`AppCtx.left_behind`) — what every MCP answer carrying session_spend says (calls._fills_spend, at the tool
    boundary only): the block is counted from its confirmation though nothing has answered on it, because that work
    (named) is still out where its check went, and what ends it — a way that would (review round 4, N8: the figure
    grew on a block that read provisioning, and no answer said why; review round 5, F1). On an SSH endpoint a stop
    releases the block, unless the stop could refuse (`stop_refused`: calls._stop_would_refuse), when a teardown is
    the way; on a facility endpoint, or one torn down since, nothing here can end it, and the user can, with the
    block's cancel. None otherwise."""
    parts = []
    rt = app.shapes.get(DEFAULT_SHAPE)
    if (rt is not None and rt.warm_since is not None and rt.block.behind_from is not None and rt.block.since is None
            and (work := _earlier_block_work(app, DEFAULT_SHAPE, rt))):
        what, ends = _work_words(app, work)
        if not facility_caps(app).can_cancel_blocks:
            way = (f"hpc-bridge cannot end it on a facility endpoint (a stop lets the block go, still counted): the "
                   f"user can, with {_cancel_words(rt.block.job, scheduler_of(app))}, though this figure counts it "
                   "until that work ends")
        elif stop_refused():
            way = ("stop_endpoint refuses while a task, call or batch row of ours runs on the block, and "
                   "teardown_endpoint ends it at once (it deletes the endpoint)")
        else:
            way = "stop_endpoint ends it: it releases the block"
        parts.append(f"The compute block is counted from its confirmation in session_spend, though nothing has "
                     f"answered on it yet: {what}, sent on an earlier block, is still out on this endpoint, and the "
                     f"block's check can queue behind it while the block bills. It is counted until that work ends"
                     f"{f' ({ends})' if ends else ''} or the block answers; {way}.")
    for b in app.left_behind:
        if not (out := [w for w in b.work if _still_out(app, w)]):
            continue
        what, ends = _work_words(app, out)
        until = f"until that work ends{f' ({ends})' if ends else ''}, then to its idle window after"
        if b.no_stop:   # no stop of ours ends it (a facility endpoint, or one torn down since); the user's cancel
            # is not seen here
            blind = "end that block from here" if ends else "end that block, nor see that work end, from here"
            way = (f"hpc-bridge cannot {blind}, so it is counted on {until} — an over-count once the block has gone: "
                   f"the user can end it with {_cancel_words(b.job, b.scheduler)}, which this figure does not see")
        else:
            back = "" if b.endpoint_id == app.state.endpoint_id else " (connect_facility back to it first)"
            way = f"it is counted {until}, or until a stop_endpoint or teardown_endpoint there releases it{back}"
        parts.append(f"A block let go of on endpoint {b.endpoint_id} is counted from its confirmation in "
                     f"session_spend too: {what}, sent on an earlier block, is still out there, and its check can "
                     f"queue behind it; {way}.")
    return " ".join(parts) or None

def _drain_shape_tasks(app: AppCtx, shape: str, *, driven: bool = True) -> None:
    """Drop a shape's still-RUNNING task handles — its block is going away (endpoint swap/stop/
    connect/teardown), so those futures are moot; poll_task on a drained id reports it ended rather
    than polling a dead future. A FINISHED task's handle is kept: its result is already delivered and
    stays retrievable via poll_task whatever happens to the Executor — dropping it would lose a
    completed result the agent simply hadn't polled yet. `driven` False: a command on a block with a driver of its own
    stays too (only the runner goes, not the block)."""
    for tid in [tid for tid, h in app.tasks.items() if h.shape == shape and not h.future.done()
                and (driven or h.block is None or h.block.driver is None)]:
        app.tasks.pop(tid, None)

# ---- a wait's look (ensure_endpoint_up's `wait_s`: bring_up._wait_for_block)
# -------------------------------------------

@dataclasses.dataclass(frozen=True)
class Watch:
    """What a wait watches: the check `check` still out on `runner`, the runner of the shape's runtime `rt`, on endpoint
    `eid`. While it is set (`WATCH`), the one look that reads that check once it has landed sends no check, rebuilds no
    runner, bootstraps, repairs and submits nothing (`_confirm_worker`, `_provision`, bring_up._ensure_up_steps)."""

    eid: str
    rt: ShapeRuntime
    runner: Any
    check: Any

    def holds(self, app: AppCtx, shape: str) -> bool:
        """The same endpoint, runtime and runner as when the wait began, the runner not marked for a rebuild."""
        rt = app.shapes.get(shape)
        return (app.state.endpoint_id == self.eid and rt is self.rt and rt.runner is self.runner
                and not rt.runner_stale)


WATCH: contextvars.ContextVar[Watch | None] = contextvars.ContextVar("hpcb_watch", default=None)

# Who makes the driver of a block whose request is made in this call (`_fresh_block`, `earlier.adopt`), set around
# `_provision` by the one caller that carries a yes (bring_up._ensure_up_steps). None: every block is Parsl's.
DRIVERS: contextvars.ContextVar[BlockDrivers | None] = contextvars.ContextVar("hpcb_drivers", default=None)


async def advance(app: AppCtx, shape: str, *, force: bool = False) -> None:
    """Take a block with a driver of its own (`Block.driver`) as far as it goes now, and read how it stands, before a
    check of it: nothing for any other block. Never under app.lock (block_runner)."""
    rt = app.shapes.get(shape)
    if rt is not None and rt.spend_confirmed and rt.block.driver is not None:
        await rt.block.driver.advance(force=force)


class WatchMoved(Exception):   # a wait's own signal, not an error
    """The endpoint, runtime or runner a wait watched changed under it (a stop, a teardown, a connect, a rebuild) — or,
    with the argument "login", the stored Globus login left: nothing is looked at, and the wait says why
    (bring_up._wait_for_block)."""


class YesSpent(Exception):   # a call's own signal, not an error
    """This call's yes covers another block than the one that would start now: its block was let go of while the yes
    waited (`check_not_let_go`), another call found it gone, or another call changed terms the yes did not name. It
    starts nothing (bring_up._ensure_endpoint_up answers the call as one with no yes); the message says which."""


def check_not_let_go(app: AppCtx, stops: int) -> None:
    """Raise YesSpent when a stop, a teardown or a re-bind has let go of the compute block since `stops` was read
    (`AppCtx.compute_stops`)."""
    if app.compute_stops != stops:
        raise YesSpent("a stop or a new connection let go of the block it was for")


def check_out(app: AppCtx, shape: str) -> Any | None:
    """The check still out on the shape's current runner (`GlobusRunner.pending_check`), or None: what a wait watches,
    read without building or rebuilding anything."""
    rt = app.shapes.get(shape)
    runner = rt.runner if rt is not None and not rt.runner_stale else None
    pending = getattr(runner, "pending_check", None)
    return pending() if callable(pending) else None


def landed_unread(app: AppCtx, shape: str) -> Any | None:
    """The shape's current check once it has LANDED with its answer unread — still the runner's own check
    (`GlobusRunner.holds_check`), no call has read it — or None. Read without building anything."""
    rt = app.shapes.get(shape)
    runner = rt.runner if rt is not None and not rt.runner_stale else None
    current, holds = getattr(runner, "_canary_fut", None), getattr(runner, "holds_check", None)
    return current if current is not None and current.done() and callable(holds) and holds(current) else None


def watch_of(app: AppCtx, shape: str) -> Watch | None:
    """A wait's watch of the shape as it stands now, or None when there is no check to watch: one still out
    (`check_out`), or one that has landed with its answer unread (`landed_unread`: the SDK's thread answered it after
    the canary's wait gave up, before the answer was decided under the lock — the wait's one look reads it; review
    round 1 of #377). Taken where the answer is decided (bring_up._block_answer)."""
    rt = app.shapes.get(shape)
    eid = app.state.endpoint_id
    check = check_out(app, shape) or landed_unread(app, shape)
    if rt is None or eid is None or check is None:
        return None
    return Watch(eid, rt, rt.runner, check)


# A gap this long between the host's clocks since the last tool call means the host slept (or its wall clock was set
# forward, where no sleep-counting clock exists): far above any stall of this process, which both clocks see alike.
SLEEP_GAP_S = 60.0


def sleep_counter() -> float:
    """Seconds this machine has spent asleep since boot, as far as its clocks say — only its CHANGE between two reads
    means anything. `time.monotonic()` stops while the host sleeps (macOS: mach_absolute_time; Linux: CLOCK_MONOTONIC,
    which stops in suspend); a clock that runs through sleep minus it grows by the sleep alone: Linux's CLOCK_BOOTTIME,
    macOS's CLOCK_MONOTONIC (which counts sleep there). Elsewhere the wall clock stands in: a wall clock stepped forward
    then reads as a sleep, which costs one harmless renewal (`note_wake`)."""
    mono = time.monotonic()
    boottime = getattr(time, "CLOCK_BOOTTIME", None)
    try:
        if boottime is not None:
            return time.clock_gettime(boottime) - mono
        if sys.platform == "darwin" and hasattr(time, "CLOCK_MONOTONIC"):
            return time.clock_gettime(time.CLOCK_MONOTONIC) - mono
    except OSError:  # a clock the kernel refuses: the wall clock stands in
        pass
    return time.time() - mono


def note_wake(app: AppCtx) -> float | None:
    """At each tool call's start (calls._fills_spend): if this machine slept since the last call (`sleep_counter` grew
    by `SLEEP_GAP_S` or more), the Executors' result streams may be dead without a word — their AMQP connections do not
    survive a sleep reliably, while a submit (a fresh HTTPS request) still works, so checks and commands ran and their
    results never came back (Polaris, 2026-12-15). On every facility of the session (the sleep was the machine's, not
    the call's facility's) every shape's runner, and the env-build runner, renews its Executor before its next send
    (`GlobusRunner.renew`: nothing re-sent, nothing cancelled that was sent); anything still out on the old streams is
    looked up by task id when it is next waited on. The next tool answer says so once (`take_wake_note`). Returns the
    seconds slept, or None. Synchronous: no other call interleaves. The work in flight across the sleep itself is the
    known limit (the spend clock, decisions of 2026-12-06); this is recovery after it."""
    now = sleep_counter()
    last, app.sleep_mark = app.sleep_mark, now
    if last is None or now - last < SLEEP_GAP_S:
        return None
    slept = now - last
    # (lists: every facility's, never only up to the first; then the login runners of the swarms elsewhere)
    if any([*[_wake(on) for on in app.views()], *[_renew_after_sleep(r) for r in app.swarm_logins.values()]]):
        app.wake_note = (f"This machine was asleep for about {display.ago(slept)} since the last call: hpc-bridge "
                         "renewed its result connections to Globus Compute (a sleep can end them without a word), "
                         "looks up by task id any result they missed, and checks each billed block again before its "
                         "next command.")
    return slept


def _renew_after_sleep(runner: Any) -> bool:
    renew = getattr(runner, "renew", None)
    if callable(renew):
        renew("this machine slept")
    return callable(renew)


def _wake(app: AppCtx) -> bool:
    """`note_wake` on one facility: whether anything there was renewed or is to be checked again."""
    renewed = False
    for runner in [getattr(rt, "runner", None) for rt in app.shapes.values()] + [app.env_runner]:
        renewed = _renew_after_sleep(runner) or renewed
    # a login runner kept for a reconnect (#379): its worker may have idle-released in the sleep, which monotonic time
    # does not count — its proof of life carries over to none (review round 1 of #391, F2); the node's wait stands
    app.check_learning = {eid: replace(t, proof=None) for eid, t in app.check_learning.items()}
    # a billed block confirmed seconds before the sleep must not pass the warm window after it (review round 1, #8): the
    # next command there is preceded by a check. Its spend confirmation, identity and clock are untouched. The FREE
    # login shape keeps its confirmation (review round 2, S2): the internal reads, the estimates and the stewards'
    # rotation ride it, and its next use proves it again anyway — nothing bills on it.
    warm = [rt for rt in app.shapes.values() if rt.block.warm_confirmed_at is not None and _billable(rt)]
    for rt in warm:
        _void_warm(rt)
    # an open poll handle is liveness only once its task has been looked up by task id (review round 2, S3)
    for name, rt in app.shapes.items():
        if _live_task_handles(app, name):
            rt.handles_unproven = True
    return renewed or bool(warm)


async def _prove_handles(app: AppCtx, shape: str, runner: Any) -> bool:
    """After a host sleep (`ShapeRuntime.handles_unproven`): each open poll handle of the shape looked up by task id
    (its runner's `look_up`, forced). One whose task ended while the result stream was dead is settled from the look
    (`_settle_handle`) and stops vouching for the block; one still pending at the service is running and vouches as
    before. True when every one was read; False when one could not be (the service unreadable, a runner without looks):
    then the caller sends NO check — it would queue behind our command and read as the block gone — and says the state
    is not known (review round 3, T1)."""
    for _tid, h in _live_task_handles(app, shape):
        if h.block is not None and h.block.driver is not None:
            continue   # its block's driver goes on asking for it: no result stream to have died
        look_up = getattr(getattr(h.runtime, "runner", None) or runner, "look_up", None)
        if not callable(look_up):
            return False
        look = await look_up(h.future, force=True)
        if look is None:
            return False
        if look.state in ("success", "failed"):
            _settle_handle(app, h, look)
    return True


def _settle_handle(app: AppCtx, h: TaskHandle, look: Look) -> None:
    """A poll handle whose task's verdict a look by task id read at the service: the handle takes a future of OUR OWN
    carrying that verdict — the SDK's future is never written from here, as its own watcher may complete it at the same
    moment (review round 3, T4) — and is dated by when the task ended there, never by the look (T3: a command that ended
    two hours ago had refreshed its block's proof to now). Its record of commands sent drops it: it is over."""
    old = h.future
    own: Future[Any] = Future()
    try:
        own.task_id = getattr(old, "task_id", None)   # type: ignore[attr-defined]
    except AttributeError:
        pass
    if look.state == "success":
        own.set_result(look.result)
    else:
        own.set_exception(service_failure(look))
    h.future = own
    h.done_at = answered_at(look, time.monotonic())
    _note_command_done(app, old)


def take_wake_note(app: AppCtx) -> str | None:
    """What `note_wake` found, once: the next tool answer carries it, then it is said."""
    note, app.wake_note = app.wake_note, None
    return note


def _on_runner(app: AppCtx, shape: str, rt: ShapeRuntime) -> bool:
    """Work of ours is out through the shape's runner object itself, so closing that runner would lose its result: a
    call inside its sync-wait or a command still running, on a block without a driver of its own (`Block.driver`: a
    command there is found again through its block, whatever becomes of the runner)."""
    return rt.inflight > rt.driven or any(h.block is None or h.block.driver is None
                                          for _, h in _live_task_handles(app, shape))


@overload
def _runner_for(app: AppCtx, shape: Literal["login"]) -> GlobusRunner: ...
@overload
def _runner_for(app: AppCtx, shape: str) -> BlockRunner: ...
def _runner_for(app: AppCtx, shape: str) -> BlockRunner:
    """Reuse the shape's runner if it's bound to the current endpoint, else (re)create it: the block's own driver's
    (`Block.driver`), else Globus Compute's. A new endpoint voids the prior worker confirmation and banks the old
    endpoint's spend."""
    rt = _shape_runtime(app, shape)
    eid = app.state.endpoint_id
    if rt.runner is None or rt.runner.endpoint_id != eid or rt.runner_stale:
        if rt.runner is not None and rt.runner.endpoint_id == eid and _on_runner(app, shape, rt):
            # A credential/config-only swap (runner_stale, e.g. a new Globus login) must WAIT: closing
            # this Executor would drop the live task's future and poll_task would report "no task"
            # (found in review). The rebuild happens once the task has been polled — or, for a call still
            # inside its sync-wait, once it returns (its command must stay trackable on this runner).
            return rt.runner
        if rt.runner is not None:
            # A config-only swap (runner_stale) is barred while a task runs (see _apply_partition/
            # _apply_account), so reaching here with a live task means the ENDPOINT changed — that
            # block (and its tasks) is gone; drop the handles before closing so no dead future is polled.
            _drain_shape_tasks(app, shape, driven=rt.runner.endpoint_id != eid)
            _retire_runner(app, rt)
            _bank_unless_behind(app, shape, rt)   # (a rebuild checks no block: D9's clock runs on)
        ceiling_s = _task_ceiling_s(rt.user_endpoint_config)
        sync_wait_s = max(min(SYNC_WAIT_S, ceiling_s - TASK_CEILING_MARGIN_S), 5.0)
        if rt.block.driver is not None and eid is not None:
            rt.runner = rt.block.driver.runner(eid, walltime=ceiling_s, timeout=sync_wait_s)
            rt.runner_stale = False
            _void_warm(rt)
            return rt.runner
        runner: Any = app.runner_factory(
            eid, user_endpoint_config=facility_uep(app).dispatch_uec(rt.user_endpoint_config),
            walltime=ceiling_s, timeout=sync_wait_s
        )
        rt.runner = runner
        # the block's idle window: a check sent within it of the worker's last answer measures the node, not a start
        # (runner.GlobusRunner._learn_from; review round 2, R1)
        idle = _idle_release_s(app) or getattr(app.profile, "max_idletime_s", None)
        if idle:
            with contextlib.suppress(Exception):   # (a test's stand-in runner may refuse the attribute)
                runner.idle_window_s = float(idle)
        # what the login runner this one replaces on the same endpoint learnt of its login node (`_retire_runner`),
        # #379: the wait always (it is the node's); the worker's proof of life only for the same worker — the same
        # config (user endpoint), answered since the endpoint's workers last started (review round 1 of #391)
        if (eid is not None and (taught := app.check_learning.get(eid)) is not None
                and getattr(runner, "learns_wait", False) is True and callable(getattr(runner, "carry", None))):
            proof = taught.proof
            if proof is not None and (taught.key != _login_key(runner)
                                      or proof <= app.worker_since.get(eid, -math.inf)):
                proof = None
            runner.carry(taught.wait, proof)
        rt.runner_stale = False
        _void_warm(rt)
    return rt.runner

def _void_warm(rt: ShapeRuntime) -> None:
    """Force a check on the next call without saying the block is gone: void the warm confirmation, and keep it as the
    block's last proof of life (`block.last_proof_at`), which the idle presumption and the billing bound still count
    from."""
    block = rt.block
    if block.warm_confirmed_at is not None:  # the latest wins: a late poll can set an older one over a newer one
        block.last_proof_at = max(block.warm_confirmed_at, block.last_proof_at or block.warm_confirmed_at)
    block.warm_confirmed_at = None

def _single_block(rt: ShapeRuntime) -> bool:
    """One block at most (max_blocks 1: every template and registry entry we know, and a facility template's own
    default when its schema drops the key): a different scheduler job answering, or a new block being submitted at all,
    means the confirmed block is gone. With more, it may be a sibling."""
    return rt.user_endpoint_config.get("max_blocks") in (None, 1, "1")

def _terminal_failure(rt: ShapeRuntime) -> bool:
    """The last failed check is a terminal verdict, which the tools report as `down` (or a failed run_shell): the
    scheduler rejected a block submission, the identity has no account, or the conflict streak hit its limit — or a
    submission whose job may have been queued (`_job_may_exist`), which they report as a held `provisioning`. A
    rejection is terminal whatever the block count: it reaches our check only through parsl's block-error handler
    (`set_bad_state_and_fail_all`), which needs every block that user endpoint ever had to be FAILED or MISSING (its
    threshold is max(1, init_blocks)) — so no block of it is still up, and none will be started (`_void_rejected`)."""
    error = rt.last_canary.error if rt.last_canary is not None and not rt.last_canary.ok else None
    return (bool(rt.no_account) or _submit_rejected(error)
            or rt.transient_conflicts >= TRANSIENT_CONFLICT_LIMIT)

def _kicked_release_note(app: AppCtx) -> str:
    """What happens to a block a check started if the user declines it."""
    return ("stop_endpoint releases it if the user declines" if facility_caps(app).can_cancel_blocks else
            "nothing can cancel it on this facility endpoint, so it idles out after the facility's idle window if no "
            "work is sent")

async def _confirm_worker(app: AppCtx, shape: str, *, force: bool) -> BlockState:
    """Upgrade a manager-online endpoint to truly 'warm' by confirming a worker answers a
    canary. Returns 'warm' if a worker is live, else 'provisioning' — the manager is up but the
    compute block is still cold-starting (the gap manager_online cannot see; the canary submit
    also kicks that block). Within CANARY_TTL_S of the last success we trust warmth and skip
    the round-trip so an interactive burst doesn't pay it on every call."""
    rt = _shape_runtime(app, shape)
    if rt.no_account:  # terminal for this identity: no canary, no runner rebuild — keep last_canary as the evidence
        return "provisioning"
    if held_block(rt):
        # its submit may have queued a job the confirmation still stands for (#212): no canary and no runner rebuild —
        # the user endpoint gave our check up, so another check would start it again and submit another job
        return "provisioning"
    # A block confirmed warm and not since found gone. Its identity (`rt.block`) survives a failed dispatch,
    # a runner rebuild and a check that failed with an error, which void warm_confirmed_at, so the next answer is
    # compared against it. Only a reap, or a partition or account switch (a different block), clears it.
    was_warm = rt.block.since is not None
    watch = WATCH.get()
    if watch is not None and not watch.holds(app, shape):
        raise WatchMoved   # (bring_up._ensure_up_steps checked it under this lock: defensive)
    runner = _runner_for(app, shape)   # (under a watch, the runner it watched: never a rebuild)
    now = time.monotonic()
    # A task still running on this block IS liveness — the worker is demonstrably executing our work.
    # Trust it and skip the canary, which would otherwise queue behind the sole worker and (on timeout)
    # flip us to 'not warm', banking the spend clock while the block is still burning (#21). A synchronous
    # dispatch still inside its sync-wait holds no handle but counts the same (`Block.waiting`), as does a batch row
    # (`Block.rows`). Work sent on an EARLIER block (one a release dropped, a reap, a rejection or a switch ended) is no
    # news about this one, whichever kind it is: the check runs (M5 P4; review round 1 of it, P1/P2).
    if rt.handles_unproven:   # a sleep since: an open handle vouches only once its task was looked up (S3)
        if not await _prove_handles(app, shape, runner):
            # not readable: send NO check (it would queue behind our own command on the block's worker and read as the
            # block gone) — not known, which never reaps; the handles are looked up again next call (review round 3, T1)
            rt.last_canary = CanaryResult(ok=False, error=HANDLES_UNREAD)
            _void_warm(rt)
            return "provisioning"
        rt.handles_unproven = False
    on_block = any(_same_block(rt, h.block) for _, h in _live_task_handles(app, shape))
    if on_block or rt.block.waiting or rt.block.rows:
        rt.block.warm_confirmed_at = now
        rt.block.cold_since = None
        return "warm"
    if not force and rt.block.warm_confirmed_at is not None and now - rt.block.warm_confirmed_at < CANARY_TTL_S:
        rt.block.cold_since = None
        return "warm"
    timeout = canary_timeout_s()
    # On the record as soon as it is submitted (before the wait), and again when the wait ends — cancelled too (Esc, a
    # shutdown): a server that restarts must still see a check still queued.
    if watch is not None:
        # a wait's look reads the check it watched — that check's own answer, never another — and sends none
        read = getattr(runner, "read_check", None)
        landed = read(watch.check) if callable(read) else None
        if landed is None:
            # another call read it first, under this lock: its answer is recorded (`last_canary`, the block's dates
            # and clock), so this look answers from the state that call left — nothing read, sent or overwritten, never
            # a reap (review round 2: a look that found nothing out had read as a warm block's check timing out)
            return "warm" if rt.block.warm_confirmed_at is not None else "provisioning"
        result = landed
        _note_checks_sent(app, shape, rt)
    else:
        runner.on_sent = lambda: _note_checks_sent(app, shape, rt)
        try:
            result = await runner.canary(timeout=timeout)
        finally:
            runner.on_sent = None
            _note_checks_sent(app, shape, rt)
    rt.last_canary = result  # keep failures too: the error text is the diagnosis the caller needs
    if result.ok and result.worker_user:  # the account the work runs as (a facility's identity mapping): for squeue -u
        app.worker_user = result.worker_user
    if result.ok:  # its job is up: the first proof dates it (for its walltime), on whatever terms it is met again
        _saw_job(app, result.worker_job, _first_proof_at(result, now))
        _check_resolved(app, rt)  # a worker ran our check: no pilot is dying before it any more, none waits to land
        # a ghost no more (a reattach's verdict: a slow cold start, or a manager the bring-up started again under the
        # same id) — a later connect may reuse it over the web again (review round 2, 2026-10-31)
        if app.state.endpoint_id is not None:
            app.ghost_endpoints.discard(app.state.endpoint_id)
    # A canary can land on any of the shape's blocks; only with one block at most (max_blocks 1: every template and
    # registry entry we know, and a facility template's own default when its schema drops the key) does a different
    # scheduler job mean the confirmed block was replaced.
    single_block = _single_block(rt)
    # The block this spend was confirmed for, by its job. (A set block.job implies a set block.since, so this asks no
    # less than was_warm did; what changed is that a failed check no longer clears the job.)
    if (result.ok and single_block and _billable(rt) and rt.spend_confirmed and rt.block.job is not None
            and result.worker_job is not None and result.worker_job != rt.block.job):
        # A DIFFERENT scheduler job answered while this block was believed up: the block is gone (idle-released,
        # cancelled, failed, or preempted — though a preempted job REQUEUED keeps its id, which only a timeout can
        # then reveal) and a task — this check, or work sent after the block went — had the endpoint start a new one
        # without the user's confirmation. With the 5 s scaling pass that block can answer inside the canary timeout,
        # so a timeout alone no longer catches it. A reap found by a check, left exactly like the timeout's below:
        # the answering block is not adopted (no age, no job, no spend clock) until the user confirms; the confirm's
        # canary then dates it.
        _mark_reaped(app, rt, f"the previous block (job {rt.block.job}) is gone — idle-released, cancelled, "
                     f"preempted or failed — and a check was answered by a new block (job {result.worker_job}), which "
                     "is already running and billing the allocation. The facility started it for work sent after the "
                     "old block went (a task left waiting for a block) or for the check itself. Nothing more runs on "
                     f"job {result.worker_job} until the user confirms; {_kicked_release_note(app)}",
                     _release_bound(app, shape, rt), kicked=True)
        rt.transient_conflicts = 0
        return "provisioning"
    if result.ok:
        # dated from when the worker actually answered (it can predate this call by up to the runner's freshness
        # window), so the TTL, the idle clock and the reap estimate all measure from real proof
        rt.block.warm_confirmed_at = min(now, result.answered_at) if result.answered_at else now
        rt.block.answer = result  # this block's own answer: what a first confirmation dates it by and names it from
        rt.transient_conflicts = 0
        rt.block.cold_since = None  # warm by any route: a later cold start of this block must not inherit a stale clock
        if rt.block.since is not None and rt.block.job is None and result.worker_job:
            _learn_block_job(app, rt, result.worker_job, rt.block.since)
        return "warm"
    if was_warm and result.error == "timeout" and _billable(rt) and rt.spend_confirmed:
        # A block we had confirmed warm, with no task of ours on it, no longer answers: cancelled, preempted or
        # failed before its idle window or walltime ran out. The check itself was a task, so the endpoint may
        # already be asking for a new block — say so, and ask before any work runs on it.
        _mark_reaped(app, rt, f"the previous block did not answer a check within {timeout:g} s — most "
                     "likely cancelled, preempted or failed. That check may already have asked the facility for a "
                     f"new block: {_kicked_release_note(app)}", _release_bound(app, shape, rt), kicked=True)
    # A check that failed with an ERROR (a task that failed with its worker, a refused or broken submit, a transient
    # conflict) says nothing about which block is up, so the confirmed block keeps its identity (only the reap above
    # clears it): the next answer is compared against its job (a different one is a kicked reap; the same one keeps its
    # age), a timeout is that block gone, not a cold start, and its idle clock and bill keep counting from its last
    # proof of life. Clearing it here took the replacement under the old confirmation (live 2026-10-13: job 112
    # scancel'd, a check failed with TaskExecutionFailed, job 113 then used without asking).
    _void_warm(rt)
    if check_out_still(result):
        # the submit was ACCEPTED (a normal cold-start wait) — not a conflict streak. STREAM_UNKNOWN (the result stream
        # broke and the service could not be read) is no timeout — never a reap (above) — and no broken dispatch path:
        # the runner renewed its stream already, so nothing is rebuilt (review round 1, P2)
        rt.transient_conflicts = 0
    if result.error and not check_out_still(result):
        # A NON-timeout failure means the dispatch path itself broke — e.g. the web service rejected
        # the submit (a user_endpoint_config the endpoint's schema refuses, a bad partition), after
        # which the SDK Executor shuts ITSELF down and every later submit raises `Executor is
        # shutdown`. Left alone, the runner is bricked while the caller sees "allocating nodes…"
        # forever (the #37 dead-end in a new guise). Rebuild it on the next call; the failure text
        # rides `last_canary` into the provisioning notice so the cause is visible, not buried.
        rt.runner_stale = True
        if _no_account_failure(result.error):
            rt.no_account = result.error
        if not _transient_dispatch_failure(result.error):
            rt.transient_conflicts = 0
        elif rt.conflict_grace_until is None or time.monotonic() >= rt.conflict_grace_until:
            rt.transient_conflicts += 1
        # (inside the grace after a repair restarted the endpoint's user endpoints, a conflict is that start in
        # progress, not a streak: c08, 2026-10-31, read "NO LONGER transient" twelve seconds after the repair)
    return "provisioning"

def _retain_inflight(app: AppCtx, rt: ShapeRuntime | None) -> None:
    """A compute runtime dropped while a dispatch is still inside its sync-wait on it: that command is on the endpoint,
    so keep the runtime where a stop looks (`AppCtx.released_inflight`; calls._block_work counts it while the endpoint
    it was sent to is the bound one — after a teardown or a re-bind elsewhere it is abandoned, as its tasks are).
    Runtimes whose calls have all returned are pruned here."""
    app.released_inflight = [r for r in app.released_inflight if r.inflight] + (
        [rt] if rt is not None and rt.inflight else [])

def _drop_all_shapes(app: AppCtx, *, bank: bool) -> float:
    """Forget every task handle, close every shape's runner, and unbind the endpoint. With `bank`, fold
    each shape's running warm interval into the spend FIRST — the four inline copies of this block disagreed, and the
    connect re-bind's copy silently dropped a warm block's interval (found in review). A block the clock presumes
    released is banked to that time, not to now. The binding's blocks stay in the session's spend
    (`app.released_spend`): a re-bind, a teardown or a detach never starts it again at 0 (the user's decision of
    2026-12-06). A yes that waits meanwhile was for a block of this binding: spent (`AppCtx.compute_stops`).
    Returns the session's spend (`_total_session_spend`). Callers hold app.lock."""
    app.compute_stops += 1
    untils = {name: _presumed_release_at(app, name, rt) for name, rt in app.shapes.items()} if bank else {}
    _abandon_env_repairs(app)   # the binding ends: a repair of its endpoint never starts a manager after it
    app.tasks.clear()
    _retain_inflight(app, app.shapes.get(DEFAULT_SHAPE))  # counted only if the same endpoint is bound again
    for name, rt in app.shapes.items():
        if bank:
            _bank_warm_interval(rt, app, until=untils.get(name))
        end_block(rt, app, "left", queued=_check_queued(rt))   # (one a stop released or a leave let go of says so)
        if rt.block.driver is not None:
            rt.block.driver.let_go()
        _retire_runner(app, rt)  # its checks stay with the endpoint: a re-bind to it keeps them
        app.released_spend += rt.spend_accrued   # still the session's: _total_session_spend counts it
    app.shapes.clear()
    app.leaving.clear()   # the ledger's rows still name their jobs, for a stop or the next binding (`earlier`)
    app.compute_choice.clear()  # chosen for this binding: a stop keeps them, a new binding or a teardown does not
    app.batch_quoted.clear()  # so are the derived blocks its answers quoted (review round 3: a yes after a re-bind)
    key = facility_key(app)   # and a fresh proposal owed here (bring_up._ensure_endpoint_up): this binding's
    app.session.ask_again_on = {who: owed for who, owed in app.ask_again_on.items() if owed != key}
    # the session's env and what is known of its builds are the binding's too (block environments); a build still out
    # runs on to its end on the facility, and is found there by the next binding's own check (envs.ensure_built)
    app.env_spec = app.env_pending = app.env_note = None
    app.env_known.clear()
    envs.drop_runner(app)
    app.charge_unit = None  # the binding's allocation listing said it
    app.state = EndpointState()
    return _total_session_spend(app)

def _note_dispatch(rt: ShapeRuntime, out: ShellOutcome, *, at: float | None = None) -> None:
    """A real result — or a task still running — is the strongest liveness proof, so refresh the canary
    TTL. A dispatch FAILURE (transport timeout/error) means the worker may be gone, so void the
    confirmation to force a re-canary. A completed exit-124 is the worker ENFORCING the task ceiling
    (it answered — it's alive), so it no longer voids (the old timeout==124 heuristic is obsolete now
    that a slow task returns a poll handle, not a 124 failure). A result too big to come back is the worker
    answering too (it ran the command), so it refreshes rather than voids."""
    if out.phase in ("complete", "running") or out._worker_answered:
        # `at`: when a polled task actually finished — the block's last proof of life, not the poll's time
        seen = time.monotonic() if at is None else at
        last = rt.block.warm_confirmed_at
        rt.block.warm_confirmed_at = seen if last is None else max(last, seen)
        rt.transient_conflicts = 0
    elif out.phase == "failed":
        _void_warm(rt)

# How long past the idle window the clock waits before presuming the block idle-released, without looking (a canary to a
# released block makes the endpoint submit a new billed one before the user is asked). parsl cancels an idle block
# within two scaling passes of the window, plus each pass's own work (a squeue/sacct poll, the scancel): 2 × 5 s + 5 s
# on endpoints configured with the 5 s period (facility/remote.py). This NARROWS the span in which a call can still
# send a canary to an already-released block, to about 0–15 s past the window, where the kicked notice says what
# happened; it does not close it. Endpoints still on 30 s (configured before this change — reuse never rewrites the
# template) and facility MEPs with a published idle window can be presumed while the block is still up: that costs an
# extra spend question, and the block that answers next is dated by its scheduler job id (_answering_block_since).
_IDLE_GRACE_S = 15.0
# The latest an idle block outlives its window on any endpoint hpc-bridge has configured (two 30 s passes + their work);
# approximate on a facility MEP, whose period is unknown. A block presumed or found gone is billed up to here (capped at
# its walltime's end and the charge allowance after it: `_bill_end`): an upper bound, the honest side of a spend
# estimate.
_RELEASE_BOUND_S = 65.0

def _bill_end(since: float, wall: float) -> float:
    """The latest a block that started at `since` can bill to by its walltime `wall` (seconds): its walltime's end and
    the charge allowance a facility may bill past it (resources.bill_bound_s). Every billing bound the walltime sets
    reads it; when the block can no longer RUN (the presumption, `LeftBlock.ends_by`) is the walltime's end alone."""
    return since + resources.bill_bound_s(wall)

def _idle_window(app: AppCtx) -> int | None:
    """The idle-release window the clock may presume from: None when it is unknown, or when the facility holds its
    block warm (local dev's min_blocks=1) and nothing idle-releases."""
    keeps = facility_uep(app).keeps_block_warm
    if keeps is not None and keeps(app.profile):
        return None
    return _idle_release_s(app)

def _last_activity(app: AppCtx, shape: str, rt: ShapeRuntime) -> float | None:
    """The block's last proof of work: its last confirmation (warm_confirmed_at, and `block.last_proof_at`, the one a
    failed dispatch or check or a rebuild voided — a late poll of an older task can set an older confirmation after it)
    or the end of a task nobody has polled yet (`done_at`), whichever is latest. One source for the presumption and the
    billing bound — the bound used to read the confirmation alone, and billed a block short after a long task; and a
    voided confirmation used to stop the idle presumption for good. A check that answered after its caller stopped
    waiting is proof too (`late_answer`; review round 6, N2: a block it showed up during a stop was banked from the
    old last activity, short by up to the idle window). So is the ceiling of a command whose result this process cannot
    fetch (`_lost_ceilings`: past it, the last that command may have run — review round 7, F1)."""
    ends = [h.done_at for h in app.tasks.values() if h.shape == shape]
    late = late_answer(rt)
    stamps = [t for t in (rt.block.warm_confirmed_at, rt.block.last_proof_at, *ends, *_lost_ceilings(app, shape),
                          late.answered_at if late is not None else None) if t is not None]
    return max(stamps) if stamps else None

def _no_idle_block(app: AppCtx, shape: str, rt: ShapeRuntime) -> bool:
    """No confirmed block to presume about, or work may be on it: a task still running (or its end not yet stamped),
    a synchronous dispatch in flight, a batch row — ours, or one of a batch another server took over (`_let_go_out`:
    review round 3, N7) — or a command whose result this process cannot fetch, inside its ceiling (`_lost_work`:
    review round 7, F1)."""
    return (rt.block.since is None or bool(rt.inflight) or bool(rt.batch_inflight)
            or any(h.done_at is None for h in app.tasks.values() if h.shape == shape)
            or (shape == DEFAULT_SHAPE and bool(_let_go_out(app))) or _lost_work(app, shape))

def _presumed_idle_released(app: AppCtx, shape: str, rt: ShapeRuntime) -> tuple[str, float] | None:
    """(why, billed_until) when the block has had no task for its idle window plus _IDLE_GRACE_S. Until the latest it
    could have lived the reason says "or is about to be": on an endpoint with a slower scaling pass it may still be
    up."""
    if _no_idle_block(app, shape, rt):
        return None
    last, idle, bound = _last_activity(app, shape, rt), _idle_window(app), _release_bound(app, shape, rt)
    now = time.monotonic()
    if not idle or last is None or bound is None or now - last < idle + _IDLE_GRACE_S:
        return None
    how = "has been idle-released, or is about to be" if now < last + idle + _RELEASE_BOUND_S else "idle-released"
    return f"the previous block {how} (no task for ~{int(now - last)} s, past the {idle} s idle window)", bound

def _presumed_past_walltime(app: AppCtx, shape: str, rt: ShapeRuntime) -> tuple[str, float] | None:
    """(why, the latest it can bill to: its walltime's end and the charge allowance, `_bill_end`) when the block is
    older than its walltime."""
    if _no_idle_block(app, shape, rt):
        return None
    wall = _parse_hhmmss(rt.user_endpoint_config.get("walltime"))
    if rt.block.since is not None and wall and time.monotonic() - rt.block.since >= wall:
        return (f"the previous block reached its walltime ({rt.user_endpoint_config.get('walltime')})",
                _bill_end(rt.block.since, wall))
    return None

def _presumed_reaped(app: AppCtx, shape: str, rt: ShapeRuntime) -> tuple[str, float] | None:
    """(why, billed_until) when the shape's last confirmed block has, by the clock alone, been released by the
    facility: idle-released (_presumed_idle_released) or past its walltime. Decided WITHOUT submitting anything — the
    only way to look (a canary) is itself a task, and a task on a released block starts a new billed one. None when
    there is no such block, or while work may be on it. A block with a driver: what its scheduler said of its end."""
    if rt.block.driver is not None:
        ended = rt.block.driver.gone()
        return (ended.why, ended.at if ended.at is not None else time.monotonic()) if ended is not None else None
    return _presumed_idle_released(app, shape, rt) or _presumed_past_walltime(app, shape, rt)

def _release_bound(app: AppCtx, shape: str, rt: ShapeRuntime) -> float | None:
    """The latest a block with no task of ours could have lived: its last activity, plus its idle window, plus
    _RELEASE_BOUND_S — and never past its walltime's end and the charge allowance after it (`_bill_end`). An upper
    bound, the honest side of a spend estimate. None when either is unknown (bill to now). A late answer from another
    job than the block's (`late_answer`) is another block, which started before it answered: its walltime ends no
    later than that answer plus the walltime."""
    idle, last = _idle_window(app), _last_activity(app, shape, rt)
    if not idle or last is None:
        return None
    bound = last + idle + _RELEASE_BOUND_S
    wall = _parse_hhmmss(rt.user_endpoint_config.get("walltime"))
    if not wall or rt.block.since is None:
        return bound
    start = rt.block.since
    if (late := late_answer(rt)) is not None and late.answered_at is not None and late.worker_job != rt.block.job:
        start = max(start, late.answered_at)
    return min(bound, _bill_end(start, wall))

def _presumed_release_at(app: AppCtx, shape: str, rt: ShapeRuntime) -> float | None:
    """The latest the clock says the shape's block lived (the bill's end), for banking on a stop/teardown that never
    reaches _provision; None when it is presumed alive (bill to now)."""
    gone = _presumed_reaped(app, shape, rt)
    return gone[1] if gone is not None else None

def _mark_reaped(app: AppCtx, rt: ShapeRuntime, why: str, released_at: float | None, *, kicked: bool = False) -> None:
    """The block this shape's spend acknowledgement covered is gone: stop its clock (at the latest it could have
    lived, not now), forget its warmth, and require a fresh acknowledgement for the next block. `kicked`: the reap
    was found by a check that may already have asked for a new block."""
    _bank_warm_interval(rt, app, until=released_at)
    end_block(rt, app, "gone")
    if rt.pilots is not None:  # that block's pilot is gone with it: never named as still in the queue
        rt.pilots = rt.pilots.without({rt.pilots.subject, rt.block.job})
    rt.block = Block()   # with no cold clock of its own yet: never the gone block's
    rt.spend_confirmed = False
    rt.reap = Reap(why, kicked=kicked)

# -- the wrong-block guard (session_shell) -----------------------------------------------------------------------------
# A check (the canary) runs only once the block's last proof of life is CANARY_TTL_S old, and every completed command
# refreshes it, so commands sent less than that apart used to run on a replacement block unasked for as long as they
# kept coming (live 2026-10-13: job 112 scancel'd, `sleep 75` ran on job 113; a probe sent 20 commands 40 s apart to a
# replaced block over 13 minutes, and no check ever ran). Now each command on a confirmed block carries the block's job,
# and the worker refuses it anywhere else.

def _guard_job(rt: ShapeRuntime) -> str | None:
    """The scheduler job a command sent now must run in, or None for no guard: only on a billed shape with one block at
    most (a different job is then a replacement, not a sibling), spend confirmed for a block whose job is known."""
    if _billable(rt) and _single_block(rt) and rt.spend_confirmed and rt.block.driver is None:
        return rt.block.job   # (a block with a driver: its commands go to its own node, and to no other)
    return None

def _new_guard(rt: ShapeRuntime) -> session_shell.Guard | None:
    """The guard for one dispatch (its job, and a fresh nonce), or None for no guard."""
    job = _guard_job(rt)
    return session_shell.Guard.new(job) if job is not None else None

def _guard_refusal(out: ShellOutcome, guard: session_shell.Guard) -> session_shell.Refusal | None:
    """The guard's refusal of the command it was sent with, or None when the command ran."""
    if out.phase != "complete":
        return None
    return session_shell.refusal(out.exit_code, out.stderr_snippet, guard)

def _wrong_block_outcome(app: AppCtx, shape: str, runtime: ShapeRuntime | None, guard: session_shell.Guard,
                         refused: session_shell.Refusal, *, reset: bool = False,
                         at: float | None = None, epoch: int | None = None) -> ShellOutcome:
    """A command the guard refused: it reached another scheduler job than the block it was sent for (`guard.job`), and
    did NOT run. While that block is still the confirmed one, this is the reap `_confirm_worker` makes when a different
    job answers a check, found by the command instead: kicked (the replacement is up and billing), the old block banked
    to the latest it could have lived, spend asked again, the replacement not adopted until the user confirms it.
    `runtime`: the shape runtime the command was sent on (None: the current one) — a released one is never marked.
    `epoch`: its runtime's block_epoch when it was sent — a partition/account switch since means the terms the answer
    names are the next block's, not the replacement's it reached."""
    rt = app.shapes.get(shape)
    what = "reset_session" if reset else "command"
    old = guard.job
    new = f"job {refused.job}" if refused.job is not None else "a job whose id hpc-bridge cannot read"
    if rt is None or (runtime is not None and runtime is not rt):  # released under it: nothing here to mark or ask
        return ShellOutcome(
            phase="failed", block_state="cold", exit_code=None,
            notice=(f"Your {what} did NOT run: it reached {new}, not the block it was sent to (job {old}), and that "
                    "block was released meanwhile (a stop, teardown or re-connect). The next command starts on a new "
                    "block, and a billed one asks for spend again."))
    if rt.spend_confirmed and rt.block.job == old and _single_block(rt):
        _mark_reaped(app, rt, f"the previous block (job {old}) is gone — idle-released, cancelled, preempted or failed "
                     f"— and a command sent for it reached a new block ({new}), started for work sent after the old "
                     "block went; the command was refused there, so nothing has run on it; "
                     f"{_kicked_release_note(app)}", _release_bound(app, shape, rt), kicked=True)
        rt.reap.told = True  # this result tells it
        rt.transient_conflicts = 0
        # The last worker to answer is the replacement's: the confirmation reads it as a block already answering
        # (`kicked_up`), never as the old block's. (It names no block: a first confirmation takes its job from its own
        # block's answer only, `Block.answer`.)
        prev = rt.last_canary if rt.last_canary is not None and rt.last_canary.ok else CanaryResult(ok=True)
        seen = at if at is not None else time.monotonic()  # when it refused (a polled handle's end), not when read
        rt.last_canary = dataclasses.replace(prev, worker_host=None, worker_job=refused.job, answered_at=seen)
        _saw_job(app, refused.job, seen)
    if not rt.spend_confirmed:  # this reap, or one a check or another command found first
        terms = block_terms(app, rt)
        head = (f"Your {what} did NOT run: the previous block (job {old}) is gone — idle-released, cancelled, "
                f"preempted or failed — and the {what} reached a new block ({new}) instead, which is already running "
                "and billing the allocation")
        if epoch is not None and epoch != rt.block_epoch:  # switched since it was sent: these terms are another block
            said = (f"{head}; {_kicked_release_note(app)}. The earlier confirmation covered job {old} only, and the "
                    f"{queue_word(app)} or account has been switched since: a confirmation now starts a block on the "
                    "new terms. "
                    + _terms_line(app, terms, lead="The new block's terms"))
        else:
            said = (f"{head}. Confirm spend with the user before anything runs on it; {_kicked_release_note(app)}. "
                    f"The earlier confirmation covered job {old} only. " + _terms_line(app, terms))
        return ShellOutcome(
            phase="needs_confirmation", block_state="provisioning" if rt.reap.kicked else "cold", block=terms,
            notice=said + _spend_floor_guidance(app, terms))
    # a late result: spend was confirmed again after this command was sent — for whichever block is up now
    now_on = f" (now for job {rt.block.job})" if rt.block.job is not None else ""
    return ShellOutcome(
        phase="failed", block_state="warm" if rt.block.since is not None else "provisioning", exit_code=None,
        notice=(f"Your {what} did NOT run: it reached {new}, not the block it was sent to (job {old}). Spend has been "
                f"confirmed again since it was sent{now_on}: send it again if it is still wanted."))

def _check_reaped(app: AppCtx, shape: str, rt: ShapeRuntime) -> None:
    """Before anything voids the evidence (a provision, a partition or account switch): if the clock says the block
    the spend acknowledgement covered is gone, record the reap. Not under a no-account verdict: no block can be started
    for this identity, so asking for spend would only lead to the same refusal. Nor on a held block (#212: its submit
    may have queued a job the confirmation stands for): an earlier block of it presumed gone says nothing of that job,
    and only a stop or a switch ends the hold."""
    if (_billable(rt) and rt.spend_confirmed and rt.reap.why is None and not rt.no_account
            and rt.block.may_be_queued is None):
        if rt.block.driver is not None:   # its job's end is read, never presumed
            if (ended := rt.block.driver.gone()) is not None:
                _mark_reaped(app, rt, ended.why, ended.at)
            return
        idle_gone = _presumed_idle_released(app, shape, rt)
        gone = idle_gone or _presumed_past_walltime(app, shape, rt)
        if gone is not None:
            if idle_gone is not None:  # it may still be up: remember which block it was, its age, and its latest end
                # ...and where the reap below stops its spend clock, so the same block can resume it from there
                billed = (min(time.monotonic(), idle_gone[1]) if rt.warm_since is not None
                          else rt.block.clock_stopped_at)  # (already stopped there, by a failure)
                rt.presumed = Presumed(rt.block.since, rt.block.job, until=idle_gone[1], billed_until=billed)
            _mark_reaped(app, rt, *gone)

def _forget_presumed(rt: ShapeRuntime) -> None:
    rt.presumed = Presumed()

def _learn_block_job(app: AppCtx, rt: ShapeRuntime, job: str, since: float) -> None:
    """A block that came up with no job named (first found warm by a task of ours, so no check ran: `_provision`
    dates it with no job) is named by the first check that answers on it since: its job, on the runtime and on its
    record. Until then every Globus Compute pilot of the account is taken for it (governance._block_job_unknown); after,
    only its own job is the session's (review round 2, S-a)."""
    rt.block.job = job
    earlier.record_up(app, rt, job, since)
    if rt.pilots is not None:
        rt.pilots = rt.pilots.without({rt.pilots.subject, job})

# How many jobs `AppCtx.job_seen_since` remembers: far more than one session meets. The oldest go first, never the job
# of a shape's confirmed or presumed block.
_JOBS_SEEN_MAX = 256

def _first_proof_at(answer: CanaryResult, now: float) -> float:
    """The earliest a check's answer proves its job was up, never later than `now`: when the worker answered (an
    answer read from the runner's cache can predate the call reading it), or an earlier answer of the same job that the
    runner set aside unread as stale (`up_since`)."""
    return min([now, *(t for t in (answer.answered_at, answer.up_since) if t)])

# How long before its answer arrives a check may have read the block's end (runner._CANARY_CMD): it reads its own clock
# in whole seconds (1 s), then its scheduler and GPU reads run, capped together at CANARY_READS_S (plus a KILL's
# second). A start counted back from that read is put this much earlier, so it is never later than the scheduler's but
# by the answer's own time in transit.
_START_SLACK_S = CANARY_READS_S + 2.0

def _scheduler_start(answer: CanaryResult, uec: dict) -> float | None:
    """When the block's scheduler job started, as the scheduler reports it, on this machine's monotonic clock: what the
    scheduler bills from. The check reads the block's end from inside it (`worker_remaining_s`: SLURM_JOB_END_TIME,
    `squeue %L`, PBS stime + walltime — the job's start plus its time limit; session_shell.REMAINING_SH), so its start
    is that end less the walltime, counted back from when the answer arrived, less _START_SLACK_S. Only durations
    enter it (the time left, the walltime): never the scheduler's wall clock against this machine's. None when it is
    not known — the check read no end, the config names no walltime, or the time left does not fit in it (the job's
    limit is not the walltime asked for, such as a facility template's own: counted back from it, the start would be
    late)."""
    wall = _parse_hhmmss(uec.get("walltime"))
    left, at = answer.worker_remaining_s, answer.answered_at
    if not wall or left is None or at is None or not 0 <= left <= wall:
        return None
    return at + left - wall - _START_SLACK_S

def _started_since_the_yes(rt: ShapeRuntime, began: float, now: float) -> bool:
    """Whether a job that started at `began` (`_scheduler_start`, its slack included) started after the user's yes
    to this block (`ShapeRuntime.confirmed_at`): only then is its start-up this session's to count. A job up before
    the yes — a block an earlier server or session left (a facility sends the yes's check to a block already up on
    the same config), a replacement already answering, a job met again after a stop, a switch or a bind elsewhere —
    has had that time counted elsewhere, or not by this session. Its age is set against the yes's, the larger of the
    monotonic and the wall clock's (`confirmed_wall`: the monotonic one stops while the machine sleeps)."""
    if rt.confirmed_at is None:
        return False
    yes = now - rt.confirmed_at
    if rt.confirmed_wall is not None:
        yes = max(yes, time.time() - rt.confirmed_wall)
    return now - began <= yes + _START_SLACK_S

def _saw_job(app: AppCtx, job: str | None, at: float) -> None:
    """Scheduler job `job` was proven up at `at` (a check or a command reported it): remember the first such time on
    this endpoint, never a later one."""
    if job is None:
        return
    app.job_seen_since.setdefault((app.state.endpoint_id, job), at)
    if len(app.job_seen_since) <= _JOBS_SEEN_MAX:
        return
    live = {(app.state.endpoint_id, j)
            for rt in app.shapes.values() for j in (rt.block.job, rt.presumed.job) if j}
    while len(app.job_seen_since) > _JOBS_SEEN_MAX and (spare := [k for k in app.job_seen_since if k not in live]):
        del app.job_seen_since[min(spare, key=app.job_seen_since.__getitem__)]

# How long past its walltime a job may still answer before the scheduler kills it (Slurm KillWait / OverTimeLimit, PBS's
# kill grace): only an answer later than this is a requeue. Safety first: a real requeue is then recognised one confirm
# later at worst (one more re-ask), never a job at its hard end taken for a fresh one.
_REQUEUE_GRACE_S = 30.0

def _answering_block_since(app: AppCtx, rt: ShapeRuntime, job: str | None, now: float) -> float:
    """When the block that has just answered started, for its walltime: when its scheduler job was first proven up on
    this endpoint (`AppCtx.job_seen_since`), whatever partition or account it is on — a job that answers again after an
    idle presumption, a stop or a switch away and back keeps its real age. A job not seen before started now. With
    either id unknown (not expected: every Slurm or PBS block has one), a block answering before the idle-presumed
    one's latest possible end keeps the older age, so its walltime is presumed early (a question) rather than missed.
    No job outlives its walltime: one that answers past it plus _REQUEUE_GRACE_S, counted from its first proof, was
    requeued under the same id (a preemption, a node failure, a PBS rerun) and runs a fresh walltime from that answer.
    `now` is when the block answered (a check's answer may be up to the runner's freshness window old), not the call's
    clock. "Latest possible end" is when it can still RUN — its walltime's end at most —, never `Presumed.until`'s
    charge allowance past it (the latest it can BILL to, `_bill_end`): a block answering in those 3 min is a new one
    (review round 2 of the charge allowance)."""
    old, old_job, until = rt.presumed.since, rt.presumed.job, rt.presumed.until
    if job is not None and (old is None or old_job is not None):  # by job: the earliest proof of it
        ages = [app.job_seen_since.get((app.state.endpoint_id, job), now)]
        if old is not None and old_job == job:
            ages.append(old)
        wall = _parse_hhmmss(rt.user_endpoint_config.get("walltime"))
        # (+ _START_SLACK_S: an age read from the scheduler is dated up to that much early, and a job at its hard end
        # is still never taken for a requeued one)
        if wall and now - min(ages) > wall + _REQUEUE_GRACE_S + _START_SLACK_S:  # requeued: its new first proof
            app.job_seen_since[(app.state.endpoint_id, job)] = now
            return now
        return min(ages)
    wall = _parse_hhmmss(rt.user_endpoint_config.get("walltime"))
    if old is not None and until is not None and wall:   # it can RUN no later than its walltime's end
        until = min(until, old + wall)
    return old if old is not None and until is not None and now < until else now

def _template_reads(app: AppCtx) -> None:
    """What the session reads from a facility endpoint's template for its compute config as it stands: the block's
    idle window and its size — one render (MEPFacility.idle_release_s and block_size make the same request)."""
    _idle_release_s(app)
    rt = app.shapes.get("compute")
    block_size(app, rt.user_endpoint_config if rt is not None else {})


async def warm_template_reads(app: AppCtx) -> None:
    """Render `_template_reads` off the event loop, so the reads on the loop that follow (the meter, the terms) find it
    kept. Nothing for a facility whose template is hpc-bridge's own."""
    if facility_uep(app).idle_release_s is not None:
        await asyncio.to_thread(_template_reads, app)


async def _require_login(app: AppCtx) -> None:
    """Raise LoginNeededError unless a Globus login is stored (`login_flow.login_required`: a local SQLite read, under
    a millisecond; never a prompt). Asked at `_provision`'s one boundary, each time a call is about to reach the Globus
    Compute service — never cached, so a login that leaves mid-process is met at the next call. No login flow (hermetic
    tests): no gating. The callers answer it with the login's link (server `_ensure_up_once`, `_ready_session`)."""
    if app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required):
        raise LoginNeededError(NO_LOGIN)


async def _provision(
    app: AppCtx, shape: str, *, force_canary: bool = False, confirm_spend: bool = False,
    reservation: str | None = None,
) -> ProvisionResult:
    """Provision/probe under the session profile and update the spend clock. Returns the
    block state. 'warm' means a WORKER answered a canary — not merely that the manager is
    online; that distinction is the cold-start gap this closes.

    Deterministic spend floor: a scheduler compute shape returns 'needs_confirmation' and starts
    NOTHING until spend is acknowledged (confirm_spend=True, or confirmed for the block that is still up — a reaped
    block voids it, and the call that finds the reap stops even with confirm_spend=True).
    The carve-out only applies to billable shapes — a login (LocalProvider) shape is free and
    provisions straight through.

    A bound facility whose configuration connect dropped (`AppCtx.dropped_binding`) is never bootstrapped: refused
    first, before any spend or state changes — ensure_endpoint_up and run_shell would otherwise run that config
    again.

    `reservation`: the ledger row this call's yes reserved for the block (governance.block_admission) — taken where the
    yes is recorded, by the block it confirms and no other (`start_clock`); the caller drops one not taken.

    The answers that only state terms (needs_confirmation, needs_account) need no Globus login; past them, with none
    stored, it raises LoginNeededError (`_require_login`) before anything reaches Globus or a yes is recorded. A yes
    whose block a stop let go of on the way there is not recorded either: YesSpent."""
    if (app.state.endpoint_id is None and app.dropped_binding is not None
            and app.dropped_binding[0] is app.facility):
        raise DroppedConfigError(app.dropped_binding[1])
    rt = _shape_runtime(app, shape)
    stops = app.compute_stops   # a stop with no endpoint up counts without this call's lock, while it waits below
    await warm_template_reads(app)
    _check_reaped(app, shape, rt)
    if rt.reap.why is not None and not rt.reap.told:
        # The call that finds the reap answers needs_confirmation even if it carried confirm_spend=True: that
        # acknowledgement was given without knowing the block was gone. The user is asked for the NEW block.
        rt.reap.told = True
        return "needs_confirmation"
    if _billable(rt) and not rt.spend_confirmed:
        if not confirm_spend:
            return "needs_confirmation"  # gate BEFORE bootstrap/probe/canary — no block, no charge
        # The ACCOUNT floor, beside the spend floor: a facility whose catalog entry says account_required gets
        # NOTHING until an allocation account is set (passed now, or sticky from an earlier call). Live 2026-09-09:
        # on NCSA Delta (account_required) the agent confirmed spend with no account — the user had offered a
        # LOGIN NAME — and the MEP submitted a GPU block Slurm could only reject, which a MEP has no channel to see,
        # so it read "allocating nodes…" for five minutes. Every channel carries the flag (an SSH facility in its
        # profile), and the account read is the one the block would be charged to: this session's choice or the
        # facility's configured default (the startup pin's), both in the shape's config.
        if facility_meta(app).account_required and not rt.user_endpoint_config.get("account"):
            return "needs_account"  # spend stays unconfirmed: the re-call with account= re-gates cleanly
        if earlier.must_ask(app, rt):
            # a block an EARLIER server left bills on this endpoint, this yes would not reuse it, and no spend question
            # of this process named it: ask first — a second block is never started unasked (hpc_bridge.earlier)
            return "needs_confirmation"
    # Every answer above only states terms: nothing reached Globus and nothing started, so none needs a login (the
    # price comes first). Below, the call reaches the Globus Compute service — a status read, a bootstrap's reuse
    # check, a check — and records a yes: a login must be stored first, or the SDK runs its own login on stdin.
    await _require_login(app)
    if _billable(rt) and not rt.spend_confirmed:
        check_not_let_go(app, stops)   # …it may have answered `down`; from here on it reads the yes, and does not
        # a replacement already up — on these terms: a kick met before a switch is the other terms' block
        kicked_up = (rt.reap.kicked and rt.last_canary is not None and rt.last_canary.ok
                     and (rt.switch.reap_terms is None or rt.switch.reap_terms == block_key(app, rt)))
        rt.spend_confirmed = True  # ack persists for this block (cleared when it is reaped, rejected or switched)
        start_clock(rt, app, reservation)
        rt.reap, rt.switch = Reap(), Switch()
        rt.unstarted = None
        new_request = not kicked_up  # this confirmation asks for a block (not one already answering)
        if new_request:  # its cold-start grace (#32) starts now, never on an earlier request's clock
            rt.block.cold_since = None
        rt.rejection = None  # a new request: the rejection it follows is history (re-ask answered)
        rt.confirmed_at = time.monotonic()  # a pilot that died before this is an earlier session's, not this block's
        rt.confirmed_wall = time.time()     # the same on the wall clock (the monotonic one stops while asleep)
        if app.state.endpoint_id is not None:  # its probes list this endpoint's pilots now; a re-bind reads them there
            app.ssh_left.pop(app.state.endpoint_id, None)
    else:
        new_request = False
    # what the block holds as the user saw it (the spend question's terms, or this call's own), else as it reads now:
    # read again once the endpoint's template is known (below)
    asked_size = rt.question_size or size_key(app, rt.user_endpoint_config) if new_request else None
    if app.state.endpoint_id is None and WATCH.get() is not None:
        raise WatchMoved   # a wait's look never bootstraps (bring_up._ensure_up_steps checked it under this lock)
    unbound = app.state.endpoint_id is None   # this call finds or starts the endpoint (below)
    stamped = False   # a bootstrap below stamps its own fresh start at once
    if app.state.endpoint_id is None:
        bootstrap = facility_ssh(app).bootstrap
        if bootstrap is not None:
            # A bootstrap may copy the stored login to the login node: never one Globus refuses to renew (a startup
            # pin or a call after a teardown reaches here without connect's gate). Forced, so a refresh token revoked
            # while its access token is still valid is caught too; a check that cannot reach Globus carries on. (A
            # MISSING one, which this check reads as "unchecked", was stopped above: `_require_login`.)
            if app.login_flow is not None:
                verdict, why = await asyncio.to_thread(app.login_flow.check_stored_login, force_refresh=True)
                if verdict == "expired":
                    raise LoginExpiredError(why)  # no SSH: the caller reports it (notices.phrases._hpc_bridge_error)
            handle = await bootstrap(app.profile)
            app.state = EndpointState(endpoint_id=handle.endpoint_id, reused=handle.reused)
            if not handle.reused and handle.endpoint_id:
                # started afresh: what its login node's checks taught was about a worker that is gone (#379) — said
                # before anything below can raise (review round 1 of #391, P1)
                _workers_started(app, handle.endpoint_id)
                app.check_learning.pop(handle.endpoint_id, None)
                stamped = True
    try:
        block, app.state = await ensure_warm(app.facility, app.profile, app.state)
        if unbound and app.state.endpoint_id and not app.state.reused and not stamped:
            # started afresh by this call through the facility's own provision (no bootstrap step): the same (#379)
            _workers_started(app, app.state.endpoint_id)
            app.check_learning.pop(app.state.endpoint_id, None)
        # Before the first runner for this endpoint exists: learn the worker_init the endpoint was configured with, so
        # its tasks carry that one (an SSH facility; once per endpoint id). Every path to an endpoint id passes here.
        adopt = facility_uep(app).adopt_endpoint
        if app.state.endpoint_id and inspect.iscoroutinefunction(adopt):
            await adopt(app.state.endpoint_id)
        if new_request and earlier.unread(app, app.state.endpoint_id):
            # THE one check before a billed block starts: other servers' records of the endpoint this bring-up knows
            # now (by its id, whatever path led here) are read first — off the lock, by the caller, which then decides
            # this yes again (review round 3: a failed connect, and a pin by another name, started a second block)
            rt.spend_confirmed, rt.earlier_unread = False, True
            _bank_warm_interval(rt, app)
            return "needs_confirmation"
        if (stale := _stale_size(app, rt)) is not None:
            # the size was asked before this endpoint's template was known (a startup pin, before its bootstrap), and
            # the endpoint it reached renders none of it: refuse before any check is sent, never drop it silently
            if new_request:
                rt.spend_confirmed = False
            raise StaleTemplateError(stale)
        if (asked_size is not None
                and (held := block_size(app, rt.user_endpoint_config)[0]).key() != asked_size):
            # The terms were read before this endpoint's template was known (a startup pin, before its bootstrap): what
            # the block would hold now is not what the user confirmed — never start it (review round 1: an
            # Expanse-shaped `shared` said "one core" at the question and the wire sent the proposed 8). Ask again.
            rt.spend_confirmed = False
            rt.unstarted = (f"the block's size was read again once this endpoint's template was known: the question "
                            f"named {_key_phrase(asked_size)}, and the block would hold {_size_phrase(held)}")
            rt.question_size = held.key()   # the re-ask names this size: a yes to it confirms it
            _bank_warm_interval(rt, app)
            return "needs_confirmation"
        if asked_size is not None:
            rt.question_size = None   # this confirmation covered it; the next question names its own
        if new_request:
            # a block an earlier server left running on exactly these terms is taken over (its block request: the check
            # lands on it), else a fresh one — after adopt: whether this endpoint's template allows it is known now
            reuse = (earlier.reuse_for(app, rt) if rt.block.since is None and not _on_runner(app, shape, rt)
                     else None)
            driver, drivers = None, DRIVERS.get()
            if reuse is not None and reuse.block.row is not None:   # a node job: it keeps its kind, whatever the flag
                try:
                    if drivers is None or rt.block.reservation is None:
                        raise NotTakenOver("this confirmation has no row of the ledger to count it on")
                    driver = drivers.adopt(rt.user_endpoint_config, rt.block.reservation, reuse.block.row)
                except NotTakenOver as exc:
                    # it goes on, counted as it was: no block is started beside it, and this yes stands for none
                    rt.spend_confirmed = False
                    earlier.not_taken_over(app, rt, reuse, str(exc))
                    _bank_warm_interval(rt, app)
                    return "needs_confirmation"
                reuse = reuse if driver is not None else None   # (over since it was read: a block of its own)
            if reuse is not None:
                earlier.adopt(app, rt, reuse)
                rt.block.driver = driver
            else:
                _fresh_block(app, shape, rt)
            earlier.record_request(app, rt)  # on the record before its check is sent: a later server finds the block
        checked = block == "warm"
        if checked:  # manager online -> confirm a worker is actually live
            block = await _confirm_worker(app, shape, force=force_canary)
            if WATCH.get() is None and (block != "warm" or app.state.endpoint_id in app.env_repair_tasks):
                # (never from a wait's look: it repairs nothing — the next call does)
                # (a repair a cancelled call left running is read here even when the check now passes: its outcome is
                # said, and the done-mark set, only once it is read)
                block = await _repair_broken_env(app, shape, rt, block)
    except Exception:
        # nothing could be checked: the caller reports `down` / an error — clock stopped (but D9's)
        _bank_unless_behind(app, shape, rt)
        raise
    if block == "warm" and _billable(rt) and not rt.spend_confirmed:
        # Defensive invariant: a billed block is dated and billed only once spend is confirmed for it. Today every
        # path in _confirm_worker that voids the confirmation (its reaps) already answers "provisioning"; this keeps a
        # future path from adopting a block the user has not confirmed.
        block = "provisioning"
    billed_as = block
    if checked and block != "warm" and _billable(rt) and rt.spend_confirmed and rt.block.since is not None:
        # A check that failed with an error left the confirmed block's identity in place (_confirm_worker). It is
        # billed as warm while it could still be up: its clock runs on, or restarts at once if this call's runner
        # rebuild banked it, so a same-job answer leaves no unbilled gap, and the idle presumption above ends it at its
        # release bound. A terminal verdict (a `down`: a rejected submit, which with one block means the confirmed one
        # is gone; no account; the conflict limit), or a block with no bound (an unknown idle window: nothing would
        # end the hold) stops the clock instead, at the latest the block could have lived. A `down` never leaves a
        # clock running.
        bound = _release_bound(app, shape, rt)
        if bound is not None and not _terminal_failure(rt):
            billed_as = "warm"
        else:
            _bank_warm_interval(rt, app, until=bound)
    # D9: a confirmed block nothing has answered on, billed as warm while its check may queue behind work of an earlier
    # block (`_billed_behind`). Everywhere else the bill starts at the block's earliest proof (below).
    behind = _billed_behind(app, shape, rt, checked=checked, answered=block == "warm")
    if behind:
        billed_as = "warm"
    if billed_as == "warm":
        if rt.block.since is not None and rt.warm_since is None and rt.block.clock_stopped_at is not None:
            # the block that kept its identity is up (or held) again after its clock was stopped without it being found
            # gone: the same block was billing all along, so the clock resumes where it stopped and the gap is billed.
            # (A different job would have been a reap; a block first confirmed now has no stop point to resume.)
            rt.warm_since = rt.block.clock_stopped_at
        rt.block.clock_stopped_at = None
    clock_was_off = rt.warm_since is None
    _settle_billing(rt, app, billed_as)
    if (behind and clock_was_off and rt.block.behind_from is None and rt.warm_since is not None
            and rt.confirmed_at is not None):
        # D9's clock starts at the confirmation, once: a clock banked and started again meanwhile (a runner rebuild)
        # runs on from then, never from the confirmation a second time
        rt.warm_since = rt.block.behind_from = min(rt.warm_since, rt.confirmed_at)
    if block == "warm" and rt.block.since is None:  # a block first confirmed warm: its age (for its walltime) and job
        # its own answer only: the runtime's last check may be another block's (one a reap or a refusal found gone)
        answer = rt.block.answer
        job = answer.worker_job if answer is not None else None
        now = time.monotonic()  # dated by its answer: a cached one may be older than this call
        answered = min(now, answer.answered_at) if answer is not None and answer.answered_at else now
        since = _answering_block_since(app, rt, job, answered)   # a requeue is judged by THIS answer's own time
        # A job that started after the user's yes started when the scheduler says, where the check read it: its bill
        # and its age count from there (the billed sweeps of 2026-12-12: from the first answer, every personal route's
        # meter read under its bill by the block's start-up). A job up before the yes (`_started_since_the_yes`), or
        # one whose start was not read, counts from this answer, as before.
        began = _scheduler_start(answer, rt.user_endpoint_config) if answer is not None else None
        if began is not None and not _started_since_the_yes(rt, began, now):
            began = None
        if clock_was_off and rt.warm_since is not None:
            # the bill starts at the block's earliest proof, not at this call that read it (the modelling review of
            # 2026-12, M2 C3): this answer's own time (a cached one is up to the runner's freshness window old), or an
            # earlier answer of the same job set aside as stale — never one from before the block started (a requeue
            # since: review round 1, the old run's stamp had dated the requeued run past its walltime at once)
            up = answer.up_since if answer is not None else None
            first = up if up is not None and up >= since else answered
            rt.warm_since = min(rt.warm_since, first if began is None else min(first, began))
        if (rt.presumed.since is not None and since == rt.presumed.since
                and rt.presumed.billed_until is not None):
            rt.warm_since = rt.presumed.billed_until  # the presumed block lived on: its spend clock continues
        if began is not None and began < since:
            # its walltime ends where the scheduler's does, so a bank to it never counts past the walltime; a job met
            # again later keeps this age
            since = began
            if job is not None:
                app.job_seen_since[(app.state.endpoint_id, job)] = began
        _take_left(app, rt, job)  # names only: a block a facility stop left is this one, or gone (#178)
        rt.block.since, rt.block.job, rt.block.scheduler_start = since, job, began
        earlier.record_up(app, rt, job, since)  # its job on the record: a later server checks it with the scheduler
        # the pilot the probes were about is this block now: a later re-bind names the block, never that pilot as queued
        if rt.pilots is not None:
            rt.pilots = rt.pilots.without({rt.pilots.subject, job})
    if block == "warm":
        _forget_presumed(rt)
        from . import stewards

        # a facility endpoint's block with a steward: its credential and the node program's install, by one task to
        # it once its first worker answered (scheduled, never awaited here; stewards off or no key: nothing)
        stewards.lay_down_soon(app, shape, rt)
    if checked and block != "warm" and _job_may_exist(rt):  # its job may be queued: held, never voided (#212)
        if rt.block.may_be_queued is None and rt.last_canary is not None:
            # marked on the durable record: a later server names it and never reuses it (earlier._reusable)
            earlier.hold_request(app, rt, queued_cause(rt.last_canary))
        rt.block.may_be_queued = rt.last_canary
    elif checked and block != "warm" and _rejected_now(rt):  # this call's check: the scheduler refused the submission
        _void_rejected(app, rt)
    if rt.reap.why is not None and not rt.reap.told:  # the check just found the block gone (_confirm_worker)
        rt.reap.told = True
        return "needs_confirmation"
    return block

async def _repair_broken_env(app: AppCtx, shape: str, rt: ShapeRuntime, block: BlockState) -> BlockState:
    """A check whose user endpoint could not start because its Python could not import (`broken_endpoint_env`): the
    environment the manager runs from is broken. Found on a manager reused over the web — zero SSH, so nothing checked
    its venv — after the user deleted ~/hpc-bridge (returning-user cell c09, 2026-10-30: "No module named 'jinja2'",
    then "fix the config/partition", then "likely REJECTED"). The facility repairs it ONCE per endpoint, here, where the
    failure is seen, never by an SSH check on the reuse path: its venv checked and rebuilt through the bring-up's own
    path, the manager restarted (`SlurmFacility.repair_endpoint_env`). Every runner is rebuilt and the check sent again.
    What it did — or why it could not — is kept for the answer (`AppCtx.env_repairs`). The spend gate is unchanged: this
    runs only inside a call that may already check this shape."""
    c = rt.last_canary
    cause = broken_endpoint_env(c.error) if c is not None and not c.ok else None
    eid = app.state.endpoint_id
    if cause is None and eid is not None and eid in app.env_repair_handoff and c is not None and not c.ok:
        # a repair waiting on the user's login is tried again whatever this check met (c08: the call after the user
        # opened the connection met a TRANSIENT conflict, and the repair, keyed on the import failure alone, waited on)
        cause = app.env_repair_handoff[eid][2]
    repair = facility_ssh(app).repair_endpoint_env
    if eid is None:
        return block
    task = app.env_repair_tasks.get(eid)   # one a cancelled call left running: read here
    if task is None:
        if (cause is None or not inspect.iscoroutinefunction(repair) or eid in app.env_repaired
                or app.env_repair_tries.get(eid, 0) >= _REPAIR_TRIES):
            return block
        held = _work_on_the_endpoint(app)
        if held:
            # a repair that restarts the manager ends every user endpoint it runs — a task on the compute block with
            # them (review round 1, 2026-10-31: a login-shape check met the broken venv while a compute task ran)
            app.env_repair_deferred[eid] = (
                f"the endpoint could not start a user endpoint ({cause}): its environment is broken. Repairing it "
                f"restarts the endpoint's manager, which would end {held}: the repair waits until that work is done "
                "(poll_task), and runs at the next check after it. ")
            return block
        app.env_repair_deferred.pop(eid, None)
        app.env_repair_tries[eid] = app.env_repair_tries.get(eid, 0) + 1
        # its own task, so a call cancelled between the manager's stop and its start does not cancel the repair with
        # it: the restart runs on, and the next check reads how it ended (review round 1). What ends or replaces the
        # endpoint cancels it first (`_abandon_env_repairs`), and it asks before it stops or starts anything
        # (`wanted`: review round 2 — one left running restarted the endpoint after a teardown said it was gone)
        # its workers are as good as restarted from here: a repair stops the manager before anything reads how it
        # ended, and a call cancelled meanwhile, or a re-bind that drops the task unread (`_abandon_env_repairs`), never
        # reaches the stamp after it (review round 2 of #391, C1) — a proof of life from before carries over to none
        _workers_started(app, eid)
        task = app.reconciler.start("endpoint repair", repair(app.profile, eid, wanted=_still_bound(app, eid)), key=eid,
                                    awaited=True)
        app.env_repair_tasks[eid] = task
    cause = cause or app.env_repair_causes.get(eid, "")
    app.env_repair_causes[eid] = cause
    try:
        done, new_eid = await asyncio.shield(task)
    except asyncio.CancelledError:
        if task.cancelled():
            app.env_repair_tasks.pop(eid, None)
            me = asyncio.current_task()
            if me is not None and not me.cancelling():
                return block   # the repair was abandoned (a teardown, a re-bind) — not this call: its check stands
        raise   # this call is cancelled; the repair runs on, and the next check reads it
    except Exception as exc:  # noqa: BLE001 - said in the answer; the check's own failure stays the state
        app.env_repair_tasks.pop(eid, None)
        if _repair_handoff(app, shape, eid, cause, str(exc)):
            app.env_repair_tries[eid] -= 1   # not an attempt: the next check tries, over the connection the user opens
            return block
        why = " ".join(str(exc).split())[:300]
        app.env_repair_handoff.pop(eid, None)
        again = (" hpc-bridge tries it once more at the next check." if app.env_repair_tries[eid] < _REPAIR_TRIES
                 else "")
        app.env_repairs[eid] = (f"the endpoint could not start a user endpoint ({cause}): its environment is broken, "
                                f"and hpc-bridge's repair failed: {type(exc).__name__}: {why}.{again} ")
        return block
    app.env_repair_tasks.pop(eid, None)
    app.env_repair_handoff.pop(eid, None)
    app.env_repaired.add(eid)   # done only once the facility verified it (a restart it claims is one that happened)
    envs.drop_runner(app)   # the manager restarted: the build runner is made afresh too (block environments, S7)
    app.env_repairs[eid] = (f"the endpoint could not start a user endpoint ({cause}): its environment was broken. "
                            f"hpc-bridge {done}. ")
    _workers_started(app, eid)   # the manager restarted (stamped at the repair's start too, C1): F1, narrowed to now
    if new_eid and new_eid != eid:
        app.env_repairs[new_eid] = app.env_repairs[eid]
        app.env_repaired.add(new_eid)
        app.state = replace(app.state, endpoint_id=new_eid)
        _workers_started(app, new_eid)
    grace = time.monotonic() + _REPAIR_CONFLICT_GRACE_S
    for other in app.shapes.values():
        other.runner_stale = True
        other.transient_conflicts, other.conflict_grace_until = 0, grace
    return await _confirm_worker(app, shape, force=True)


_REPAIR_CONFLICT_GRACE_S = 120.0   # after a repair, the service's "already in use" is the user endpoints starting again
_REPAIR_TRIES = 2   # repairs started per endpoint: one that did not finish (a manager that had not exited, a restart
# `list` did not show) is tried once more at the next check; a login handed to the user's terminal is not an attempt


def _still_bound(app: AppCtx, eid: str) -> Callable[[], bool]:
    """A repair's `wanted`: does the session still hold `eid` — the same facility, the endpoint still bound, and no
    teardown of it running? Asked by the facility before it stops or starts a manager."""
    fac = app.facility

    def wanted() -> bool:
        tearing = app.teardown_task is not None and not app.teardown_task.done() and app.teardown_eid == eid
        return app.facility is fac and app.state.endpoint_id == eid and not tearing
    return wanted


def _abandon_env_repairs(app: AppCtx) -> None:
    """What ends or replaces the endpoint (a teardown's claim, `_drop_all_shapes`: a re-bind, a detach) settles its
    repair first: every repair task is cancelled — never awaited here (a teardown claims with no await before it) — and
    kept in `AppCtx.env_repair_settling` until it has unwound (`_settle_env_repairs`). A cancelled repair is not an
    attempt (its try is given back), and a wait for work to end belongs to the binding that ends (review round 2)."""
    for eid, task in list(app.env_repair_tasks.items()):
        if not task.done():
            task.cancel()
            app.env_repair_tries[eid] = max(0, app.env_repair_tries.get(eid, 0) - 1)
            app.env_repair_settling.append(task)
    app.env_repair_tasks.clear()
    app.env_repair_deferred.clear()


_SETTLE_REPAIR_S = 10.0   # a cancelled repair unwinds at its next await (ssh_exec kills its ssh child on the way out)


async def _settle_env_repairs(app: AppCtx, timeout: float = _SETTLE_REPAIR_S) -> None:
    """Wait, bounded, for the repairs `_abandon_env_repairs` cancelled to unwind before the login node is touched again
    (a teardown's stop and delete, a new binding's bring-up). One that has not by then still starts nothing: it asks
    `wanted` first."""
    pending = [t for t in app.env_repair_settling if not t.done()]
    if pending:
        await asyncio.wait(pending, timeout=timeout)
    app.env_repair_settling = [t for t in app.env_repair_settling if not t.done()]


def _released_waiting(app: AppCtx) -> list[ShapeRuntime]:
    """Runtimes a release or a re-bind retired while a call was still inside its sync-wait on them, sent to the bound
    endpoint (`AppCtx.released_inflight`): that command runs there still. After a teardown or a re-bind elsewhere it
    is abandoned, as its tasks are. Counted by calls._block_work and by the repair's busy check."""
    eid = app.state.endpoint_id
    return [r for r in app.released_inflight
            if r.inflight and r.runner is not None and r.runner.endpoint_id == eid]


def _work_on_the_endpoint(app: AppCtx) -> str:
    """What of the session's work runs on the bound endpoint's user endpoints right now — a task behind a poll handle, a
    command inside its sync-wait (on a shape's runtime, or on one a release retired under it) — in words, or "" when
    none does."""
    live = [tid for tid, h in app.tasks.items() if not h.future.done()]   # any shape: all run under that manager
    waiting = sum(rt.inflight for rt in app.shapes.values()) + sum(r.inflight for r in _released_waiting(app))
    held = []
    if live:
        held.append(f"task(s) {', '.join(live[:4])}{' …' if len(live) > 4 else ''} still running")
    if waiting:
        held.append(f"{waiting} command(s) still waiting for their result")
    return " and ".join(held)


def _repair_handoff(app: AppCtx, shape: str, eid: str, cause: str, said: str) -> bool:
    """A repair whose SSH login asks for the USER — the key accepted and a one-time code pending, or a password /
    keyboard-interactive login on a facility whose endpoint this user already runs (c08, 2026-10-30: the key revoked,
    nersc's password + one-time code): the same handoff a connect makes (`_needs_preauth_result`), resumed by
    ensure_endpoint_up. The user opens the connection in their own terminal; hpc-bridge never handles the secret.
    True when it was handed off (kept in `AppCtx.env_repair_handoff`; the repair is tried again on the next check)."""
    from .facility.remote import is_interactive_auth_failure, key_accepted_second_factor_pending, offers_one_time_code

    target = facility_ssh(app).target
    if target is None or not getattr(target, "control_dir", None) or not (
            key_accepted_second_factor_pending(said) or is_interactive_auth_failure(255, said)):
        return False
    resume = call_words(app, "ensure_endpoint_up", f"shape={shape!r}")
    ask_preauth(app, facility_key(app), target, resume=resume)
    cmd = target.preauth_command()
    # the user's own terminal leads, as in every login handoff (`_needs_preauth_result`); the code in chat: a fallback
    code = (" (Only if they cannot run it and the facility takes a ONE-TIME CODE: the CURRENT code goes to "
            "complete_preauth(code) — refused where the login prompt says 'Password'.)"
            if offers_one_time_code(said) else "")
    app.env_repair_handoff[eid] = (cmd, (
        f"the endpoint could not start a user endpoint ({cause}): its environment is broken, and repairing it needs an "
        f"SSH login to {target.host} that asks for the user's own login (a password and/or a one-time code) — "
        f"hpc-bridge never handles that secret. The USER runs this in THEIR OWN terminal:\n    {cmd}\n"
        f"Once that connection is open, call {resume} again: the repair rides it.{code} Nothing was started or billed "
        "for the block yet. "), cause)
    return True


class StaleTemplateError(RuntimeError):
    """The session asked for a block size (cores, memory, GPUs, several nodes) that the bound endpoint's template does
    not render — it was configured before resource requests (facility/remote.py `takes_resources`)."""


def _stale_size(app: AppCtx, rt: ShapeRuntime) -> str | None:
    """Why the compute shape's size cannot reach its endpoint, or None: the session chose one (`app.compute_choice`: a
    slice key, or more than one node) and the bound SSH endpoint's template, now read, renders none of it. The
    validation refuses such a call up front once the template is known (terms.size_refusal); this is the one path
    that learns it only at the bring-up — a size asked of a startup pin before its bootstrap reused an older
    endpoint."""
    if not rt.user_endpoint_config.get("compute") or facility_uep(app).takes_resources is not False:
        return None
    asked = resources.needs_new_template(app.compute_choice)
    if not asked:
        return None
    return ("this endpoint was configured before hpc-bridge wrote a block's size into its template, so its blocks "
            f"would ignore the size this session asked for ({', '.join(resources.KEY_ARGS[k] for k in asked)}). "
            "Nothing was started. To size blocks: teardown_endpoint, then connect_facility, to configure it again — or "
            "leave the size out to run on the old one.")


def _rejected_now(rt: ShapeRuntime) -> bool:
    """The check just made (the last one) failed because the scheduler REJECTED the block's submission, on a billed
    shape whose spend was confirmed: a terminal verdict (`_terminal_failure`) for every block of that user endpoint,
    whatever its block count — the rejection reaches us only once all of them have failed. Never a submit that may
    have queued its job (`_job_may_exist`)."""
    c = rt.last_canary
    return (c is not None and not c.ok and _submit_rejected(c.error) and _billable(rt) and rt.spend_confirmed
            and not may_have_queued(c))

# What a held block (#212) is said to be wherever something would be sent to it.
HELD_BLOCK = ("the compute block is held: its last submit may have queued a job, and hpc-bridge sends nothing more to "
              "it")

def held_block(rt: ShapeRuntime | None) -> str | None:
    """THE rule of a hold (#212): nothing is sent to a held block request, and only a stop or a teardown ends a hold (a
    switch moves to another block request). Every send to the shape's block reads it: a check (`_confirm_worker`), a
    batch's row and its cancel marker (work_queue._admit, SessionBlock.stop_rows, run_batch); run_shell sends a
    command only to a block a check found warm, which a held one never is. Why nothing may be sent, or None."""
    return HELD_BLOCK if rt is not None and rt.block.may_be_queued is not None else None

def _job_may_exist(rt: ShapeRuntime) -> bool:
    """The check just made failed on a block submission whose submit command may have queued its job — it exited 0,
    printed a job receipt on either stream (runner.SubmitAnswer.may_have_queued; scheduler_ops._submission_refused's
    rule), or timed out (parsl does not kill it): runner.may_have_queued — on a billed shape whose spend was confirmed
    (#212). Never voided as a rejection is: the confirmation, the block's identity and its durable record stand for
    that job; `_provision` holds the block (`Block.may_be_queued`), so no further check is sent on it, and the answers
    stay `provisioning` (bring_up._cold_verdict)."""
    c = rt.last_canary
    return (c is not None and not c.ok and _submit_rejected(c.error) and may_have_queued(c)
            and _billable(rt) and rt.spend_confirmed)

def _void_rejected(app: AppCtx, rt: ShapeRuntime) -> None:
    """The scheduler REJECTED the block's submission (`_rejected_now`): no job id was issued, so no block was created
    and none will be from it — parsl's block-error handler failed every task of that user endpoint (our check among
    them: that failure is how the rejection reached us), a bad-state executor is never scaled out again, and the user
    endpoint stops itself. The spend confirmation covered that block, so it is dropped as a reap or a switch drops it:
    the next call without confirm_spend asks again (`needs_confirmation`), and the re-ask says why (`rt.rejection`,
    notices.spend._reask_prefix) — the same terms are refused again. A block confirmed earlier is gone too (the handler
    fires only once every block of that user endpoint has failed): `_provision` stopped its clock at its latest end
    above, and its identity goes here, so the block a new confirmation starts is not taken for an unasked replacement
    of it (a kicked reap). No pilot dies before our check any more: the check failed with the rest
    (`_check_resolved`). Callers hold app.lock."""
    c = rt.last_canary
    # what the re-ask and the stop refer back to: the submit command's answer the check carried, in brief
    error, submit, whole = (c.error, c.submit, c.block_error) if c is not None else (None, None, None)
    _void_request(app, rt, _submit_rejection_cause(error, submit, whole), _scheduler_refused(error, submit))

def _void_request(app: AppCtx, rt: ShapeRuntime, cause: str, by_scheduler: bool) -> None:
    """A block request whose submission failed and created no block (`_void_rejected`, `_void_lost_refusal`): its
    confirmation, block identity and durable record go, and `rt.rejection` keeps what the re-ask and the stop say of it
    (`cause`, in brief; `by_scheduler`: the scheduler refused these terms). Callers hold app.lock."""
    uec = rt.user_endpoint_config
    rt.rejection = Rejection(cause, uec.get("partition"), uec.get("account"), by_scheduler,
                             size=size_key(app, uec),  # what it held too: the same terms are refused again
                             walltime=uec.get("walltime"))
    rt.spend_confirmed = False
    end_block(rt, app, "refused")
    rt.block = Block()
    _forget_presumed(rt)
    _check_resolved(app, rt)
    earlier.end_request(app, rt, "rejected")  # no job was issued: nothing of it for a later server to name or release

def _void_candidates(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str, block: Block,
                     rows: list[dict]) -> list[SentCheck] | None:
    """Every task of ours that could still start block request `hpcb_block` of `rt`'s block (`block`, the `Block` the
    probe read) — the checks the endpoint keeps, the current runner's, and the record's on disk (`rows`, as
    `_read_checks` read them: another process's, or this one's before a restart; one this process wrote and no longer
    holds has resolved, as `_our_checks` rules; only that block request's rows are read, through `_row_check`, and a row
    whose block request cannot be read may be its), not known resolved — where a log-read void can stand
    (bring_up._void_logged_refusal, #212); None where it cannot: the runtime, endpoint or block moved on, the spend is
    not confirmed (or a rejection or a hold already settled it), the block was ever up or its clock runs, or one of
    those tasks is not a check with a task id and a time it was taken (a command runs the user's work; a check with no
    id may still be on its way to the service; one taken at a time the record does not hold readably has no age to
    judge — as `stopping._settle_by_evidence` rules). Callers hold app.lock."""
    if (app.state.endpoint_id != eid or app.shapes.get(shape) is not rt or not _same_block(rt, block)
            or not _billable(rt) or not rt.spend_confirmed or held_block(rt) or rt.rejection is not None
            or block.since is not None or block.warm_confirmed_at is not None or rt.warm_since is not None):
        return None
    n = _block_number(rt.user_endpoint_config.get("hpcb_block"))
    if n is None:
        return None
    wrote = app.persisted_checks.get(eid, (frozenset(), frozenset()))[0]
    on_disk: list[SentCheck] = []
    for r in rows:   # only this block request's rows are read
        if r["task_id"] in wrote or r["task_id"] in app.resolved_checks or r.get("block") is None:
            continue   # (no block request: a command, or a row older than block requests — never this one's)
        b = _block_number(r.get("block"))
        if b is None:
            return None   # a block request that cannot be read may be this one
        if b == n:
            on_disk.append(_row_check(r))
    found: dict[str, SentCheck] = {}
    for c in [*app.sent_checks.get(eid, []), *_current_checks(app, rt), *on_disk]:
        if c.block == n and not _locally_resolved(c) and _check_key(c) not in app.resolved_checks:
            found.setdefault(_check_key(c), c)
    checks = list(found.values())
    if not checks or any(c.what != "check" or c.tid is None or c.taken_at is None for c in checks):
        return None
    return checks

def _void_lost_refusal(app: AppCtx, rt: ShapeRuntime, eid: str, checks: list[SentCheck], answer: SubmitAnswer) -> None:
    """D1 (#212, the user's decision): a refusal only the block request's user endpoint log holds, read where the stop's
    own evidence settles every check of that request `lost` (bring_up._void_logged_refusal) — FINAL, like the stop's own
    verdict. The checks' `lost` is recorded ONCE, as a stop records its own (`_settle_checks`: off the record, never
    asked or looked at again), so ensure_endpoint_up, the re-ask and stop_endpoint reuse that one verdict and nothing
    reads the log afterwards; the confirmation is voided as a rejection voids it (`_void_request`), the scheduler's
    reply in brief as its cause; and the check's own answer is forgotten (`last_canary`), so no answer to the next
    request carries it. No undo. Callers hold app.lock."""
    lost: list[CheckState] = ["lost" for _ in checks]
    _settle_checks(app, eid, checks, lost)
    _void_request(app, rt, _submit_rejection_cause(None, answer), _scheduler_refused(None, answer))
    rt.last_canary = None

# -- our checks still queued on a compute user endpoint (#24's evidence) -----------------------------------------------

def _terms_of(rt: ShapeRuntime) -> tuple[str | None, str | None]:
    uec = rt.user_endpoint_config
    return uec.get("partition"), uec.get("account")

def _size_phrase(size: resources.Size) -> str:
    return resources.size_words(nodes=size.nodes, whole_node=size.whole_node, cores=size.cores,
                                memory_gb=size.memory_gb, memory_default=size.memory_default, gpus=size.gpus)


def _key_phrase(key: tuple[Any, ...]) -> str:
    nodes, whole, cores, mem, gpus = key
    return resources.size_words(nodes=nodes, whole_node=whole, cores=cores, memory_gb=mem, memory_default=False,
                                gpus=gpus)

def _runner_terms(runner: object, rt: ShapeRuntime) -> tuple[str | None, str | None]:
    """The partition and account a runner's checks asked for: its own config's (what it was built with — the shape's
    may have been switched since), else the shape's."""
    uec = getattr(runner, "user_endpoint_config", None)
    if isinstance(uec, dict) and uec.get("compute"):
        return uec.get("partition"), uec.get("account")
    return _terms_of(rt)

def _check_resolved(app: AppCtx, rt: ShapeRuntime) -> None:
    """Our check is no longer waiting for a pilot (a worker answered it, or the endpoint failed it with a rejected
    submission): the pilot that died before it is history."""
    rt.dead_pilot = None

def _note_dead_pilot(rt: ShapeRuntime, job: str, exit_status: str, jobs: frozenset[str]) -> None:
    """The pilot probe reported pilot `job` FINISHED (exit status `exit_status`) before any worker answered: record it
    on the shape, to name (the newest; every pilot job listed so far is known). Callers hold app.lock, on the runtime
    the probe was made for."""
    known = jobs | (rt.dead_pilot.known if rt.dead_pilot is not None else frozenset())
    rt.dead_pilot = DeadPilot(job=job, exit_status=exit_status, known=known | {job})

def _record_dead_pilot(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str, block: Block,
                       answered: float | None, job: str, exit_status: str, jobs: frozenset[str]) -> None:
    """The provisioning probe — run off the lock — found pilot `job` dead: record it, to name, on the block the probe
    was for (`block`, read before it: `_same_block`) — whether or not that block was seen up (a check that failed with
    an error keeps its record: review r2, S2) — unless a worker answered DURING the probe (`warm_confirmed_at` past
    `answered`, read before it): our check ran, so that pilot is history. After a switch, a reap, a rejection or a drop
    meanwhile it belongs to the block before, whose checks the endpoint already keeps: nothing to record on this shape
    (it names a pilot; the checks are the evidence). Callers hold app.lock."""
    if app.state.endpoint_id != eid or app.shapes.get(shape) is not rt or not _same_block(rt, block):
        return
    if rt.block.warm_confirmed_at is None or (answered is not None and rt.block.warm_confirmed_at <= answered):
        _note_dead_pilot(rt, job, exit_status, jobs)

def _record_pilots(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str, block: Block,
                   live: tuple[tuple[str, str, str, str], ...], subject: str | None, exact: bool = False) -> None:
    """The provisioning probe's live pilots (scheduler_ops.PilotProbe.live, and the one its verdict is about — `exact`:
    told by its user endpoint), recorded on the block it was for — as `_record_dead_pilot` guards it — so a switch
    (`_repoint`) or a reconnect (`_ssh_left`) can say what is still queued or held. Callers hold app.lock."""
    if app.state.endpoint_id != eid or app.shapes.get(shape) is not rt or not _same_block(rt, block):
        return
    rt.pilots = SeenPilots(jobs=live, at=time.monotonic(), subject=subject, exact=exact)

def _came_up(rt: ShapeRuntime) -> bool:
    """A worker answered on this shape's block (it was up), and no reap has been found since."""
    return rt.reap.why is None and (rt.block.since is not None or rt.block.warm_confirmed_at is not None
                                  or rt.block.last_proof_at is not None)

def _ssh_left(rt: ShapeRuntime | None) -> SshLeft | None:
    """What a re-bind leaves of an SSH endpoint's compute shape, to say (connect._left_checks_note): nothing cancels a
    block on a re-bind. A stop whose cancel was not confirmed leaves the same. The block, if it came up (it
    idle-releases after its last task), and the pilots the last probe saw live other than that block's own job (a
    block's pilot leaves the record once a worker answers on it, and when the block is found gone), and a held block's
    cause (#212: its submit may have queued a job). None: nothing of it is known in the scheduler."""
    if rt is None or not _billable(rt):
        return None
    up = rt.spend_confirmed and _came_up(rt)
    if (driver := rt.block.driver) is not None:
        if driver.gone() is not None or not driver.asked:
            return None
        return SshLeft(up=up, job=driver.native, name=driver.name)
    seen = rt.pilots.without({rt.block.job} if up else set()) if rt.pilots is not None else None
    held = queued_cause(rt.block.may_be_queued) if rt.block.may_be_queued is not None else None
    if not up and seen is None and held is None:
        return None
    return SshLeft(up=up, job=rt.block.job if up else None, pilots=seen, held=held)

def _check_key(c: SentCheck) -> str:
    """One task, however it was found: its task id once registered, else the key of its row on disk — for a future of
    this process, one derived from it (the same while it lives), so the row written at the submit and the future
    match."""
    return c.tid or c.row_key or f"{_OWN_NO_ID}{id(c.future)}"

# The prefix of this process's no-id row keys: a process token, not the pid (a restarted server in a container can get
# the same pid), so another process's never collides with this one's.
_OWN_NO_ID = f"no-id-{secrets.token_hex(6)}-"

def _counted_out(c: SentCheck) -> bool:
    """A batch row past `SentCheck.ceiling_at`: parsl gives a dead manager's tasks up well before it, and a user
    endpoint that ended with its block never reports their end, so a stop waits no longer, whatever the service says."""
    return c.what == "row" and c.ceiling_at is not None and time.time() >= c.ceiling_at

def _locally_resolved(c: SentCheck) -> bool:
    """Known resolved without asking the service: a worker answered it, the service failed it (TaskExecutionFailed is
    the service's own verdict), it was certainly never sent, or its time is over (`_counted_out`)."""
    if _counted_out(c):
        return True
    f = c.future
    if f is None or not f.done():
        return False
    if f.cancelled():
        return c.tid is None
    exc = f.exception()
    return exc is None or isinstance(exc, TaskExecutionFailed) or never_sent(f)

def _login_key(runner: Any) -> str | None:
    """The config a login runner sends (as dispatched), which names its user endpoint: another config is another
    user endpoint, so another worker, on the same endpoint id (a re-bind with other details=). None when unknown."""
    uec = getattr(runner, "user_endpoint_config", None)
    return json.dumps(uec, sort_keys=True, default=str) if isinstance(uec, dict) else None


def _workers_started(app: AppCtx, eid: str) -> None:
    """The endpoint `eid`'s workers started anew just now (a fresh start, a repair's restart of its manager): a proof
    of life from before is about a worker that is gone (`AppCtx.worker_since`, `_runner_for`)."""
    app.worker_since[eid] = time.monotonic()


def _retire_runner(app: AppCtx, rt: ShapeRuntime) -> None:
    """Close a shape's runner — and, for a billed shape, first hand the checks it sent that no worker has answered to
    the endpoint (`AppCtx.sent_checks`), with the terms they asked for and the pilot that died there: closing it drops
    only tasks never handed to the web service, so one still queued on a user endpoint can start a block there after
    this runtime is gone, and a stop must still see it. Callers hold app.lock."""
    runner: Any = rt.runner
    if runner is None:
        return
    eid = getattr(runner, "endpoint_id", None)
    if eid is not None and getattr(runner, "learns_wait", False) is True and callable(getattr(runner, "learnt", None)):
        wait, proof = runner.learnt()   # the next login runner on this endpoint starts from it (#379)
        app.check_learning[eid] = LoginLearning(wait, proof, _login_key(runner))
    # (a facility endpoint's stop never looks)
    if _billable(rt) and eid is not None and facility_caps(app).can_cancel_blocks:
        sent: list[tuple[Any, Any, float]] = getattr(runner, "sent_checks", list)()
        if sent:
            _keep_checks(app, eid, [SentCheck(future=f, client=client, terms=_runner_terms(runner, rt),
                                              dead=rt.dead_pilot, task_id=getattr(f, "task_id", None), sent_at=at,
                                              block=_sent_block(runner, f), taken_at=_taken_at(runner, f),
                                              taken_mono=_taken_at(runner, f, mono=True))
                                    for f, client, at in sent])
    runner.close()

# Past this many kept per endpoint, the ones KNOWN resolved (answered, failed by the service, never sent) go first,
# oldest first. One still unresolved is never dropped: a dropped one could make a later stop's `down` a lie.
_SENT_CHECKS_MAX = 64

def _keep_checks(app: AppCtx, eid: str, new: list[SentCheck]) -> None:
    """Add tasks to the endpoint's evidence (not twice), bound it without ever dropping an unresolved one, and write
    it to disk. Callers hold app.lock."""
    kept = app.sent_checks.setdefault(eid, [])
    known = {_check_key(c) for c in kept}
    for c in new:
        if _check_key(c) not in known:
            kept.append(c)
            known.add(_check_key(c))
    excess = len(kept) - _SENT_CHECKS_MAX
    if excess > 0:  # oldest first (kept is in arrival order), and only what is known resolved
        gone = {id(c) for c in [c for c in kept if _locally_resolved(c)][:excess]}
        kept[:] = [c for c in kept if id(c) not in gone]
    _persist_checks(app, eid)

def _persist_checks(app: AppCtx, eid: str) -> None:
    """Write the endpoint's unresolved tasks with a task id — the ones kept, and the current compute runner's — to disk,
    so a restarted server still sees them (state.SentCheckStore). The store MERGES: it adds these and removes only the
    tasks this process has seen resolve (the ones it wrote that are no longer unresolved here, and those its lookups
    resolved), so another process's rows on the same endpoint are kept. Written when that changed, or when the last
    write failed (said on stderr, and tried again on the next change). Only for an SSH endpoint: a facility endpoint's
    stop never looks. Callers hold app.lock."""
    if not facility_caps(app).can_cancel_blocks:
        return
    rt = app.shapes.get(DEFAULT_SHAPE)
    current = _current_checks(app, rt) if getattr(getattr(rt, "runner", None), "endpoint_id", None) == eid else []
    inflight = app.commands_sent.get(eid, [])
    inflight[:] = [c for c in inflight if not _locally_resolved(c)]  # finished: no longer on the record
    rows: dict[str, dict] = {}
    for c in [*app.sent_checks.get(eid, []), *current, *inflight]:
        key = _check_key(c)
        if (c.future is None and c.what != "row") or _locally_resolved(c) or key in app.resolved_checks:
            continue  # (one read back from the record is on it already: the process that sent it removes it; a batch
            # row may have no future and be on no record: one sent before a restart, or whose result watcher quit)
        # a task with no id yet (just submitted, or a submit that may have been taken) is written too, under a key of
        # its own: a server that restarts reads it as unknown (fail closed) — replaced by its id once the SDK has one
        rows[key] = {"task_id": key, "no_id": c.tid is None, "partition": c.terms[0], "account": c.terms[1],
                     "sent_at": c.sent_at, "what": c.what, "ceiling_at": c.ceiling_at, "block": c.block,
                     "taken_at": c.taken_at}
    mine = frozenset(rows)
    wrote, dropped = app.persisted_checks.get(eid, (frozenset(), frozenset()))
    drop = ((wrote | frozenset(app.resolved_checks)) - mine)
    if mine == wrote and drop <= dropped and eid not in app.checks_pending:
        return
    app.checks_pending[eid] = _RecordJob(list(rows.values()), mine, SentCheckStore().root)
    _schedule_flush(app, eid)

@dataclasses.dataclass(frozen=True)
class _RecordJob:
    """A write of an endpoint's record, as decided on the loop: its rows (None: the endpoint is gone — remove the
    record), their keys, and the record's directory AS IT WAS when the write was decided — never re-read in the worker,
    where the environment may have changed since (a later test, a later binding)."""
    rows: list[dict] | None
    mine: frozenset[str]
    root: Path

class _RecordThread:
    """The record's I/O runs on ONE thread of its own, never the loop's shared pool: a home directory that hangs (NFS)
    can hold that thread, but nothing else waits on it — reads are bounded (`_read_checks`), and the rest of
    hpc-bridge's blocking calls keep their pool. A DAEMON thread, started on first use: a write hung at exit never keeps
    the interpreter alive (the shutdown's flush is bounded)."""

    def __init__(self, name: str) -> None:
        self._name = name
        self._jobs: queue.SimpleQueue = queue.SimpleQueue()
        self._thread: threading.Thread | None = None
        self._guard = threading.Lock()

    def submit(self, fn: Any, *args: Any) -> Future:
        fut: Future = Future()
        self._jobs.put((fut, fn, args))
        with self._guard:
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._run, name=self._name, daemon=True)
                self._thread.start()
        return fut

    def _run(self) -> None:
        while True:
            fut, fn, args = self._jobs.get()
            if not fut.set_running_or_notify_cancel():
                continue
            try:
                fut.set_result(fn(*args))
            except BaseException as exc:  # noqa: BLE001 - handed to the waiting coroutine
                fut.set_exception(exc)

_STORE_POOL = _RecordThread("hpc-bridge-record")

async def _on_record_thread(fn: Any, *args: Any) -> Any:
    return await asyncio.wrap_future(_STORE_POOL.submit(fn, *args))

# The kinds of two of the reconciler's tasks, one of each per endpoint
_FLUSH, _WATCH_IDS = "sent-check record write", "sent-check id watcher"

def _schedule_flush(app: AppCtx, eid: str) -> None:
    """The file is written OFF the event loop (a thread), by one flusher per endpoint, latest state first: a lock
    service or a home directory that hangs (NFS) must never freeze the server. With no running loop (a synchronous
    caller), it is written here."""
    if app.reconciler.running(_FLUSH, eid):
        return
    try:
        app.reconciler.start(_FLUSH, _flush_checks(app, eid), key=eid)
    except RuntimeError:
        _write_pending(app, eid)

def _write_job(eid: str, job: _RecordJob, drop: frozenset[str]) -> bool:
    """One pending write, in the record's own directory as decided (`job.root`). Blocking."""
    store = SentCheckStore(job.root)
    if job.rows is None:
        store.remove(eid)
        return True
    return store.update(eid, job.rows, drop)

# A failed write is tried again by itself — 1 s, 2 s, 4 s … at most 60 s apart, 20 times — unless a newer one is
# pending by then (which replaces it): a change skipped while it was in flight must not wait for another change.
_RETRY_BASE_S = 1.0
_RETRY_MAX_S = 60.0
_RETRY_LIMIT = 20

def _done_job(app: AppCtx, eid: str, job: _RecordJob, drop: frozenset[str], ok: bool,
              before: tuple[frozenset[str], frozenset[str]] | None) -> None:
    if job.rows is None:
        return
    if ok:
        app.record_retries.pop(eid, None)
        return
    if before is None:  # not written: back to what is on the record
        app.persisted_checks.pop(eid, None)
    else:
        app.persisted_checks[eid] = before
    n = app.record_retries.get(eid, 0) + 1
    app.record_retries[eid] = n
    delay = min(_RETRY_MAX_S, _RETRY_BASE_S * 2 ** (n - 1))
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop is None or n > _RETRY_LIMIT:
        print(f"hpc-bridge: could not write the record of checks sent to endpoint {eid} (under {job.root}); tried "
              "again on the next change", file=sys.stderr)
        return
    print(f"hpc-bridge: could not write the record of checks sent to endpoint {eid} (under {job.root}); trying "
          f"again in {delay:g} s", file=sys.stderr)
    loop.call_later(delay, _retry_job, app, eid, job)

def _retry_job(app: AppCtx, eid: str, job: _RecordJob) -> None:
    if eid not in app.checks_pending:  # a newer write pending replaces this one
        app.checks_pending[eid] = job
    _schedule_flush(app, eid)

def _take_job(app: AppCtx, eid: str) -> tuple[_RecordJob, frozenset[str], tuple[frozenset[str], frozenset[str]] | None]:
    """The next write, and its removals computed NOW — against what the writes before it put on the record — so a row
    an earlier write added is removed by a later one that no longer has it, however the two were queued. What it
    writes counts as written from now (`persisted_checks`), so a change while it is in flight is not queued twice;
    a write that fails puts back what was there before (`_done_job`)."""
    job = app.checks_pending.pop(eid)
    before = app.persisted_checks.get(eid)
    wrote = before[0] if before is not None else frozenset()
    drop = (wrote | frozenset(app.resolved_checks)) - job.mine
    if job.rows is not None:
        app.persisted_checks[eid] = (job.mine, drop)
    return job, drop, before

def _write_pending(app: AppCtx, eid: str) -> None:
    while eid in app.checks_pending:
        job, drop, before = _take_job(app, eid)
        _done_job(app, eid, job, drop, _write_job(eid, job, drop), before)

async def _flush_checks(app: AppCtx, eid: str) -> None:
    """Write the endpoint's pending record state, on the record's thread, until none is left (a newer one replaces an
    older)."""
    while eid in app.checks_pending:
        job, drop, before = _take_job(app, eid)
        _done_job(app, eid, job, drop, await _on_record_thread(_write_job, eid, job, drop), before)

async def _flush_all(app: AppCtx, timeout: float = 10.0) -> None:
    """Wait — at most `timeout` — for every pending write of the record: at a teardown's end and the server's shutdown
    (and in tests)."""
    if tasks := app.reconciler.running(_FLUSH):
        await asyncio.wait(tasks, timeout=timeout)

async def _read_checks(eid: str, timeout: float = 5.0) -> tuple[list[dict], str | None]:
    """The record on disk, read in a thread, within `timeout`: out of time, nothing is known — fail closed."""
    try:
        return await asyncio.wait_for(_on_record_thread(SentCheckStore().read, eid), timeout=max(timeout, 0.1))
    except TimeoutError:
        return [], "it could not be read in time"

# Resolutions seen this session, by task id: never asked again (AppCtx.resolved_checks), bounded — oldest out first.
_RESOLVED_MAX = 4096

def _trim_resolved(app: AppCtx) -> None:
    excess = len(app.resolved_checks) - _RESOLVED_MAX
    for tid in list(app.resolved_checks)[:max(0, excess)]:
        app.resolved_checks.pop(tid, None)

def _forget_checks(app: AppCtx, eid: str) -> None:
    """The endpoint is gone (a teardown): nothing of it can start a block any more — its record goes too (written off
    the loop, like every write), the commands sent there with it. Callers hold app.lock."""
    app.sent_checks.pop(eid, None)
    app.commands_sent.pop(eid, None)
    app.persisted_checks.pop(eid, None)
    app.checks_pending[eid] = _RecordJob(None, frozenset(), SentCheckStore().root)
    _schedule_flush(app, eid)

def _current_checks(app: AppCtx, rt: ShapeRuntime | None) -> list[SentCheck]:
    """The current compute runner's sent, unanswered checks, as evidence items."""
    if rt is None or rt.runner is None or not _billable(rt):
        return []
    return [SentCheck(future=f, client=client, terms=_runner_terms(rt.runner, rt), dead=rt.dead_pilot,
                      task_id=getattr(f, "task_id", None), sent_at=at, block=_sent_block(rt.runner, f),
                      taken_at=_taken_at(rt.runner, f), taken_mono=_taken_at(rt.runner, f, mono=True))
            for f, client, at in getattr(rt.runner, "sent_checks", list)()]


def _sent_block(runner: object, fut: Any) -> int | None:
    """The block request a runner's check was sent for (GlobusRunner.sent_block, read at its send), if it is one."""
    get = getattr(runner, "sent_block", None)
    return _block_number(get(fut)) if callable(get) else None

def _taken_at(runner: object, fut: Any, *, mono: bool = False) -> float | None:
    """When this process first saw a runner's check's task id (GlobusRunner.taken_at, or `taken_mono` on the monotonic
    clock), if it has."""
    get = getattr(runner, "taken_mono" if mono else "taken_at", None)
    at = get(fut) if callable(get) else None
    return float(at) if isinstance(at, (int, float)) and not isinstance(at, bool) else None

def _note_checks_sent(app: AppCtx, shape: str, rt: ShapeRuntime) -> None:
    """A check went out (called at its submit, and again once its wait ends — cancelled too): write the endpoint's
    evidence, the current runner's included, to disk — a server that restarts before this runner is retired must still
    see it — and watch for its task id. Callers hold app.lock."""
    eid = app.state.endpoint_id
    if eid is not None and shape == DEFAULT_SHAPE and facility_caps(app).can_cancel_blocks:
        _persist_checks(app, eid)
        _watch_ids(app, eid)

def _note_command_sent(app: AppCtx, shape: str, rt: ShapeRuntime, fut: Any, client: Any, ceiling_s: float) -> None:
    """A command went to the compute block: on the record until it finishes, so a server that restarts while it runs
    still sees it (its stop then asks the service, and refuses while it is running). Only for a billed shape on an SSH
    endpoint; not on a block with a driver, whose job no command of ours starts."""
    eid = app.state.endpoint_id
    if (rt.block.driver is not None or eid is None or shape != DEFAULT_SHAPE or not _billable(rt)
            or not facility_caps(app).can_cancel_blocks):
        return
    at = time.time()
    app.commands_sent.setdefault(eid, []).append(
        SentCheck(future=fut, client=client, terms=_terms_of(rt), task_id=None, sent_at=at, what="command",
                  ceiling_at=at + ceiling_s + _LOST_TASK_GRACE_S))
    _persist_checks(app, eid)
    _watch_ids(app, eid)

def _unheld_commands(app: AppCtx, eid: str | None) -> list[SentCheck]:
    """The commands of ours on endpoint `eid` still on the record of commands sent (`AppCtx.commands_sent`) that no
    live poll handle holds (matched by future: a handle whose future is still pending is the busy refusal's,
    calls._block_work) and that are not known resolved (`_locally_resolved`, `AppCtx.resolved_checks`). One whose
    result the client lost and that no poll has taken in yet (`_lives_on`; a poll keeps it in `AppCtx.sent_checks`,
    `_keep_lost_command`), its handle untouched so the poll answers as it would; one whose handle a poll dropped as
    orphaned while the task stayed queued at the service, the manager back since; one whose handle a re-bind dropped
    while it ran (`_drop_all_shapes`). Review round 7, F2: those last two were in no list, and a stop said `down`.
    Evidence like a kept one — the task may run on, and the endpoint start a block for it — for the stop, its note, a
    bind elsewhere and the block's clock (`_our_checks`, `_commands_out`, `_unresolved_count`)."""
    held = {id(h.future) for h in app.tasks.values() if not h.future.done()}
    return [c for c in app.commands_sent.get(eid or "", [])
            if c.future is not None and id(c.future) not in held and not _locally_resolved(c)
            and _check_key(c) not in app.resolved_checks]

def _commands_out(app: AppCtx, eid: str | None) -> list[SentCheck]:
    """THE commands of ours on endpoint `eid` that may still run though this process cannot fetch their result: kept
    (`AppCtx.sent_checks`: a lost one a poll took in, or a row read back from disk) or on the record of commands sent
    with no live handle (`_unheld_commands`), not known resolved. One list for the stop (its lookup:
    stopping._lost_command_refusal), its note (calls._stop_would_refuse) and the block's clock (`_lost_work`,
    `_lost_ceilings`), so none of them can disagree with another (review round 7, F1 and F2)."""
    return [c for c in [*app.sent_checks.get(eid or "", []), *_unheld_commands(app, eid)]
            if c.what == "command" and _check_key(c) not in app.resolved_checks]

def _lost_commands(app: AppCtx, checks: list[SentCheck]) -> list[SentCheck]:
    """The commands among `checks` that still hold a stop (stopping._lost_command_refusal, which looks each up and
    refuses while the service says one runs): inside their ceiling (`SentCheck.ceiling_at`), not known resolved. Past
    its ceiling one no longer holds anything — something must let a stop release in the end — but a `down` still waits
    for it to resolve."""
    now = time.time()
    return [c for c in checks if c.what == "command" and (c.ceiling_at is None or now < c.ceiling_at)
            and _check_key(c) not in app.resolved_checks]

def _lost_commands_on(app: AppCtx, eid: str | None) -> list[SentCheck]:
    """`_commands_out` inside their ceiling (`_lost_commands`): what makes the stop look up, its note say it may refuse,
    and the block's clock count work on the block."""
    return _lost_commands(app, _commands_out(app, eid))

def _lost_work(app: AppCtx, shape: str) -> bool:
    """A command of ours on the bound endpoint may still run though no handle waits on it (`_lost_commands_on`): work on
    its compute block, as a running task is (review round 7, F1: its handle carried the failure's stamp, `done_at`, so
    the block read idle from the failure on). Counted per endpoint, not per block: after a partition switch, a command
    sent on the block before it counts as work on the block after it too, which errs high — never low."""
    return shape == DEFAULT_SHAPE and bool(_lost_commands_on(app, app.state.endpoint_id))

def _lost_ceilings(app: AppCtx, shape: str) -> list[float]:
    """The ceilings (monotonic) of `_commands_out` on the bound endpoint, inside them or past: the latest each command
    may have run on its block. Past its ceiling one is no longer work there (`_lost_work`), but its ceiling is its last
    activity, so the idle bound counts from it — never from the failure before it."""
    if shape != DEFAULT_SHAPE:
        return []
    shift = time.monotonic() - time.time()
    return [c.ceiling_at + shift for c in _commands_out(app, app.state.endpoint_id) if c.ceiling_at is not None]

def _note_command_done(app: AppCtx, fut: Any) -> None:
    """A command's result arrived (or was given up): off the record."""
    eid = app.state.endpoint_id
    if eid is not None and eid in app.commands_sent:
        app.commands_sent[eid] = [c for c in app.commands_sent[eid] if c.future is not fut]
        _persist_checks(app, eid)

def _watch_ids(app: AppCtx, eid: str) -> None:
    """Write a task's id to the record as soon as the SDK has it (it arrives from the Executor's submit thread, after
    the submit call returned): looked for every 50 ms, then less often, for two minutes at most."""
    if not app.reconciler.running(_WATCH_IDS, eid):
        with contextlib.suppress(RuntimeError):   # no running loop (a synchronous caller)
            app.reconciler.start(_WATCH_IDS, _watch_ids_loop(app, eid), key=eid)

async def _watch_ids_loop(app: AppCtx, eid: str) -> None:
    delay, give_up = 0.05, time.monotonic() + 120.0
    while time.monotonic() < give_up:
        await asyncio.sleep(delay)
        delay = min(delay * 2, 2.0)
        rt = app.shapes.get(DEFAULT_SHAPE)
        waiting = [c for c in [*_current_checks(app, rt), *app.commands_sent.get(eid, [])]
                   if c.tid is None and c.future is not None and not c.future.done()]
        _persist_checks(app, eid)
        if not waiting:
            return

def _our_checks(app: AppCtx, eid: str, rt: ShapeRuntime | None,
                disk: tuple[list[dict], str | None]) -> tuple[list[SentCheck], str | None]:
    """Every task of ours a stop must see resolve before `down`: the ones the endpoint kept (from retired runners, lost
    commands, and — after a restart or from another process — read back from disk by task id), the ones the current
    compute runner sent, and the commands on the record that no live handle holds (`_unheld_commands`: a row this
    process wrote is skipped below, so they were in none of them); and why the record on disk cannot be trusted to list
    them all, if it cannot (it could not be read, or a submit on it can be neither looked up nor aged out: `_unplaced`
    — fail closed). `disk`: the record as `_read_checks` read it (off the loop). Callers hold app.lock."""
    kept = app.sent_checks.setdefault(eid, [])
    current = [*_current_checks(app, rt), *_unheld_commands(app, eid)]
    known = {_check_key(c) for c in [*kept, *current]}
    rows, problem = disk
    wrote = app.persisted_checks.get(eid, (frozenset(), frozenset()))[0]
    for row in rows:  # a restart (or another process) left them: adopt what is not known, nor known resolved
        if row["task_id"] in wrote:  # this process wrote it: what it no longer holds has resolved
            continue
        if row["task_id"] not in known and row["task_id"] not in app.resolved_checks:
            if _unplaced(row):
                # never adopted (read as sent at the epoch, it was dropped as unsent and the stop said `down`), and left
                # on the record, so every stop says so until teardown_endpoint — as for a record that cannot be read
                problem = problem or "a submit on it has no time it was sent that hpc-bridge can read"
                continue
            kept.append(_row_check(row))   # (a time it holds that cannot be read is not known: it is looked up)
            known.add(row["task_id"])
    if not kept:
        app.sent_checks.pop(eid, None)
    in_kept = {_check_key(c) for c in kept}
    return [*kept, *[c for c in current if _check_key(c) not in in_kept]], problem

def _row_number(value: object) -> float | None:
    """A time the record on disk holds: a finite JSON number, else None (not known). The store checks only a row's task
    id, so a field may be anything JSON holds — a word, a numeric string, a bool, NaN, an infinity, a whole number too
    large for a float — and reading it never raises (#212 Part 2, review rounds 1-3)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:   # a whole number too large for a float (json reads any)
        return None
    return number if math.isfinite(number) else None

def _row_check(row: dict) -> SentCheck:
    """A task of ours read back from the record on disk (state.SentCheckStore), as evidence: no future; its terms, its
    block request and when its task id was first seen, as written (a time `_row_number` cannot read is not known: a
    command with no known ceiling holds a stop with no end, a check with no known taken time is never judged by the
    evidence; a partition or an account that is no string is none — the notices hash them); one written at its submit,
    before the service answered with an id, keyed by its row (`row_key`)."""
    no_id = row.get("no_id") is True
    partition, account = row.get("partition"), row.get("account")
    return SentCheck(future=None, terms=(partition if isinstance(partition, str) else None,
                                         account if isinstance(account, str) else None),
                     task_id=None if no_id else row["task_id"], row_key=row["task_id"] if no_id else None,
                     sent_at=_row_number(row.get("sent_at")) or 0.0,
                     what="command" if row.get("what") == "command" else "row" if row.get("what") == "row" else "check",
                     ceiling_at=_row_number(row.get("ceiling_at")), block=_block_number(row.get("block")),
                     taken_at=_row_number(row.get("taken_at")))

def _unplaced(row: dict) -> bool:
    """An id-less row (a submit written before the service answered with an id) with no `sent_at` `_row_number` can
    read — absent, null or odd: nothing can look it up, and with no time the bound that drops it (`_NO_ID_BOUND_S`)
    cannot run either. The one row that makes the record untrusted (`_our_checks`)."""
    return row.get("no_id") is True and _row_number(row.get("sent_at")) is None

def _unresolved_count(app: AppCtx, eid: str | None, disk: tuple[list[dict], str | None]) -> int:
    """How many tasks of ours an endpoint may still hold, without asking the service: the ones kept in memory not known
    resolved, plus those on disk (`disk`, as `_read_checks` read it) not among them — and one more when the record
    cannot be trusted. Known resolved: by its own future, or by a lookup of this session (`AppCtx.resolved_checks`:
    review round 7, N1 — a stop's lookup found one ended, and it was still counted). Callers hold app.lock."""
    if eid is None:
        return 0
    kept = [*app.sent_checks.get(eid, []), *_unheld_commands(app, eid)]   # (a command no handle holds, too)
    known = {_check_key(c) for c in kept}
    rows, problem = disk
    return (sum(1 for c in kept if not _locally_resolved(c) and _check_key(c) not in app.resolved_checks)
            + (1 if problem else 0)
            + sum(1 for row in rows if row["task_id"] not in known and row["task_id"] not in app.resolved_checks
                  and not _counted_out(_row_check(row))))

def _keep_lost_command(app: AppCtx, shape: str, rt: ShapeRuntime | None, fut: Any, client: Any, *,
                       ceiling_s: float | None = None, sent_at: float | None = None) -> None:
    """A command whose future FAILED on the client's side alone — not the service's verdict (TaskExecutionFailed), on
    a task the web service registered (a task id): e.g. "SDK thread quit unexpectedly.", which fails every open future
    while the tasks live on. Its handle is gone, but the endpoint may still run it — or start a block for it after a
    stop — so it is kept as evidence like a check. Not once a lookup of this session found it ended
    (`AppCtx.resolved_checks`: review round 7, N1 — a poll after the stop that found it kept it again). Only for a
    billed shape on an SSH endpoint. Callers hold app.lock."""
    eid = app.state.endpoint_id
    if (eid is None or rt is None or not _billable(rt) or not facility_caps(app).can_cancel_blocks
            or shape != DEFAULT_SHAPE):
        return
    if not _lives_on(fut) or str(fut.task_id) in app.resolved_checks:
        return
    at = sent_at if sent_at is not None else time.time()
    # past its ceiling (it is killed at its walltime once running) plus the grace a queued one gets, it can no longer
    # make a stop refuse: it still counts as evidence while the service says it is queued
    ceiling = at + ceiling_s + _LOST_TASK_GRACE_S if ceiling_s is not None else None
    if eid in app.commands_sent:
        app.commands_sent[eid] = [c for c in app.commands_sent[eid] if c.future is not fut]
    _keep_checks(app, eid, [SentCheck(future=fut, client=client, terms=_terms_of(rt), task_id=str(fut.task_id),
                                      sent_at=at, what="command", ceiling_at=ceiling)])

# `lost`: the service still says pending, but the check's own compute user endpoint is gone for good — it went into
# bad state after the check was sent and shut down, and its report of the failure never reached the service (a
# globus-compute-endpoint race): it can never run, nor start a block (stopping._settle_by_evidence). Set by a stop, or
# by ensure_endpoint_up on the same evidence where that user endpoint's log holds the scheduler's refusal (#212:
# `_void_lost_refusal`); either way recorded once (`_settle_checks`) and never looked at again.
CheckState = Literal["ok", "failed", "pending", "unknown", "unsent", "lost"]

# A task whose submit failed in a way that leaves it unclear whether the web service took it (no task id: a timeout, a
# 5xx, a malformed answer) reads `unknown` for this long after it was sent, then is dropped with a line on stderr — an
# entry with no id can never be looked up. Taken, it reaches its user endpoint within seconds; a fresh user endpoint
# scales out on its first 5 s pass, and once its first pilot is cancelled or dies parsl gives the task up at its next
# 60 s status poll (bad state). 300 s covers the user endpoint's start (tens of seconds), that poll and pass, and the
# failure reaching the service, with margin. Only where that holds — an endpoint that gives each block request its own
# compute user endpoint (`drop_no_id`): on one of an earlier plugin, which keeps one user endpoint, nothing gives such
# a task up, so it stays `unknown` (that endpoint's stop names teardown_endpoint as the only way to end it anyway).
_NO_ID_BOUND_S = 300.0
_DROPPED_NO_ID: set[int] = set()

def _local_state(c: SentCheck, now: float, *, drop_no_id: bool = True) -> CheckState | None:
    """What a task's own future says, or None when the service must be asked (by task id). `drop_no_id`: an id-less task
    whose submit may have been taken is dropped after `_NO_ID_BOUND_S` (a fresh-user-endpoint endpoint only)."""
    if _counted_out(c):
        return "failed"
    f = c.future
    if f is not None and f.done() and not f.cancelled():
        exc = f.exception()
        if exc is None:
            return "ok"
        if isinstance(exc, TaskExecutionFailed):
            return "failed"  # the service's verdict, delivered to the future
    if c.tid is not None:
        return None
    if f is None and c.row_key is not None:  # a submit's row read back with no id: whether it was taken is unknown
        if not drop_no_id or now - c.sent_at < _NO_ID_BOUND_S:
            return "unknown"
        return "unsent"
    if f is None or never_sent(f):
        return "unsent"
    if not f.done():
        return "pending"  # still being submitted
    if not drop_no_id or now - c.sent_at < _NO_ID_BOUND_S:
        return "unknown"  # the submit failed after the service may have taken it
    if id(f) not in _DROPPED_NO_ID:
        _DROPPED_NO_ID.add(id(f))
        print(f"hpc-bridge: a {c.what} whose submit failed without a task id ({type(f.exception()).__name__}) is no "
              f"longer counted by stop_endpoint, {int(now - c.sent_at)} s after it was sent", file=sys.stderr)
    return "unsent"

def _status_state(task: object) -> CheckState:
    """A task dict as the SDK returns it (`{"pending", "status", …}`): pending while `pending` is not False; then
    `success` (with a result, or with none: it finished) is `ok`, anything else `failed`."""
    if not isinstance(task, dict):
        return "unknown"
    if task.get("pending", True) is not False:
        return "pending"
    return "ok" if str(task.get("status", "")).lower() == "success" else "failed"

def _task_state(client: Any, tid: str) -> CheckState:
    """One task, by id (`Client.get_task`). SDK 4.18 RAISES `TaskExecutionFailed` for a task the endpoint failed with an
    exception — a check failed by bad state, a REJECTED submission, a dead first pilot: that is the service's verdict,
    `failed`. A `SerdeError` arises only for a finished task's result this process cannot read: it finished, `ok`.
    Anything else (transport, auth, an unexpected answer) says nothing: `unknown`, read as still queued."""
    try:
        task = client.get_task(tid)
    except TaskExecutionFailed:
        return "failed"
    except SerdeError:
        return "ok"
    except Exception:  # noqa: BLE001 - a lookup that fails says nothing: the honest side is "still queued"
        return "unknown"
    return _status_state(task)

# The most tasks one round asks about one by one (after the batch call), per client: the SDK serialises its requests
# (Client._request_lock), at 0.2-0.5 s each, so 32 fit in a round's time. The rest are asked in the next round — a
# resolution is never asked again (AppCtx.resolved_checks), so each round makes progress.
_MAX_SINGLE_LOOKUPS = 32

def _lookup_into(client: Any, tids: list[str], out: dict[str, CheckState], deadline: float,
                 resolved: dict[str, str] | None = None) -> None:
    """Several tasks of one client, written into `out` AS THEY ARE READ — so an answer read before the round's deadline
    is kept whatever happens after: one batch call where the SDK can (`get_batch_result`), then, for a task it leaves
    out (it drops one the service failed with an exception, logging it), `get_task` alone, at most
    `_MAX_SINGLE_LOOKUPS` of them and none once `deadline` (monotonic) has passed — so a round outliving its wait
    leaves at most one request of ours holding the SDK's lock. `resolved`: where each resolution goes too, as it is
    read — one that arrives after the round's caller stopped waiting is still never asked again. Blocking: run it off
    the loop."""
    if client is None:
        return

    def put(t: str, st: CheckState) -> None:
        out[t] = st
        if resolved is not None and st in ("ok", "failed"):
            resolved[t] = st

    batch = getattr(client, "get_batch_result", None)
    if callable(batch) and len(tids) > 1:
        try:
            got = batch(list(tids))
        except Exception:  # noqa: BLE001 - transport / auth: nothing to read for any of them this round
            return
        if isinstance(got, dict):
            for t in tids:
                if t in got:
                    put(t, _status_state(got[t]))
    asked = 0
    for t in tids:
        if t in out:
            continue
        if asked >= _MAX_SINGLE_LOOKUPS or time.monotonic() >= deadline:
            return
        asked += 1
        put(t, _task_state(client, t))

def _lookup_states(client: Any, tids: list[str]) -> dict[str, CheckState]:
    """`_lookup_into`, whole: every task's state (`unknown` for one not read)."""
    out: dict[str, CheckState] = {}
    _lookup_into(client, tids, out, time.monotonic() + _LOOKUP_TIMEOUT_S)
    return {t: out.get(t, "unknown") for t in tids}

# The most one round of lookups may take (a web call per client; the SDK's own timeouts are longer).
_LOOKUP_TIMEOUT_S = 20.0

async def _check_states(checks: list[SentCheck], fallback: Any = None, timeout: float = _LOOKUP_TIMEOUT_S, *,
                        known: dict[str, str] | None = None, drop_no_id: bool = True) -> list[CheckState]:
    """Where each task of ours stands: `ok` (it ran), `failed` (the endpoint gave it up: a rejection, a bad state after
    its first pilot died or was cancelled), `pending` (still queued: the endpoint can start a block for it), `unsent`
    (the service never took it, or an id-less one past `_NO_ID_BOUND_S` where `drop_no_id`), or `unknown` (it could not
    be read: read as pending). First each task's own future, then `known` (resolutions seen before: never asked again),
    then the service by task id — batched per client (`fallback`: the client for a task read back from disk), all
    within `timeout`; an answer read in that time is kept, one not read is `unknown`. Resolutions found are added to
    `known`."""
    now = time.time()
    states: list[CheckState | None] = [_local_state(c, now, drop_no_id=drop_no_id) for c in checks]
    if known is not None:
        states = [st if st is not None or c.tid not in known else known[c.tid]  # type: ignore[misc]
                  for c, st in zip(checks, states, strict=True)]
    groups: dict[int, tuple[Any, list[str]]] = {}
    for c, st in zip(checks, states, strict=True):
        if st is None and c.tid is not None:
            client = c.client if c.client is not None else fallback
            groups.setdefault(id(client), (client, []))[1].append(c.tid)
    found: dict[str, CheckState] = {}
    if groups:
        deadline = time.monotonic() + max(timeout, 0.01)
        tasks = [asyncio.ensure_future(asyncio.to_thread(_lookup_into, cl, list(dict.fromkeys(ts)), found, deadline,
                                                         known))
                 for cl, ts in groups.values()]
        await asyncio.wait(tasks, timeout=max(timeout, 0.01))  # what arrived in time is kept; the rest stay unknown
    out = [st if st is not None else found.get(c.tid or "", "unknown") for c, st in zip(checks, states, strict=True)]
    if known is not None:
        for c, st in zip(checks, out, strict=True):
            if c.tid is not None and st in ("ok", "failed"):
                known[c.tid] = st
    return out

def _settle_checks(app: AppCtx, eid: str, checks: list[SentCheck], states: list[CheckState]) -> None:
    """After a stop looked: the endpoint keeps only the tasks still queued (or unknown), on disk too. Callers hold
    app.lock."""
    done = ("ok", "failed", "unsent", "lost")
    resolved = {_check_key(c) for c, s in zip(checks, states, strict=True) if s in done}
    for c, st in zip(checks, states, strict=True):  # removed from the record by this process (it saw them resolve)
        if st in done and (c.tid or c.row_key):
            app.resolved_checks[_check_key(c)] = st
    kept = [c for c in app.sent_checks.get(eid, []) if _check_key(c) not in resolved]
    if kept:
        app.sent_checks[eid] = kept
    else:
        app.sent_checks.pop(eid, None)
    _persist_checks(app, eid)
    _trim_resolved(app)

def _fresh_block(app: AppCtx, shape: str, rt: ShapeRuntime) -> None:
    """A confirmation that asks for a NEW block gets its own compute user endpoint: a fresh `hpcb_block` token in the
    config, which the web service keys user endpoints on, so this block's pilot is that endpoint's first. A first
    pilot cancelled by a stop, or dead before it connects, reads MISSING to parsl, which then fails our queued check
    (bad state) instead of starting another block for it; a later pilot of an old user endpoint does not (live
    2026-10-16, `queued_check_relaunch`). Only where it is safe and ours: an endpoint hpc-bridge stood up whose template
    lets an idle compute user endpoint exit (`fresh_ueps`; a facility's own endpoint keeps its template, and one of an
    earlier plugin would keep every such endpoint running), a billed shape, and no block of ours up on it — a
    confirmation over a block already answering, or with our work on it, must not move to a new user endpoint and
    abandon that block. The runner is rebuilt for the new config. Which kind of block it is — Parsl's, or a scheduler
    job hpc-bridge submits itself (`Block.driver`) — is decided here, once per yes (`DRIVERS`). Its steward
    (hpc_bridge.stewards): the placement the call prepared before its lock (`stewards.PREPARED`) is taken here, in the
    same config — its key set, or none; with stewards off nothing changes. Callers hold app.lock.

    A facility endpoint keeps its template, so no block request is drawn there: the config is the user endpoint. Its
    steward key (stewards.use_facility_block) is one per session and terms — a record of this session on the same terms
    taken over with its own key (whatever the flag), else the call's prepared placement — set only where no block of
    ours is up on the config as it is (the same guard, stewards.key_may_change: a key changed under a block would
    abandon it). `stewards.facility_send_key` is the one answer to which key that is; must_ask reads it too."""
    from . import stewards

    if not facility_caps(app).owns_template:
        if _billable(rt) and rt.user_endpoint_config.get("compute"):
            before = rt.user_endpoint_config.get(stewards.KEY)
            stewards.use_facility_block(app, shape, rt)
            if rt.user_endpoint_config.get(stewards.KEY) != before:
                rt.runner_stale = True
        return
    if not _billable(rt) or rt.block.since is not None or _on_runner(app, shape, rt):
        return
    drivers = DRIVERS.get()
    if drivers is not None and rt.block.reservation is not None:
        rt.block.driver = drivers.fresh(rt.user_endpoint_config, rt.block.reservation)
    if rt.block.driver is None and not facility_uep(app).fresh_ueps:
        return

    # a whole number (digits only once the template renders it `| int`, whatever a config carries): the user endpoint's
    # own log names it from its start (the template's endpoint_setup line), which is how a stop finds that endpoint
    rt.user_endpoint_config["hpcb_block"] = n = secrets.randbelow(_BLOCK_MAX - 1) + 1
    if rt.block.driver is not None:
        stewards.set_key(rt.user_endpoint_config, None)   # none: the job runs the node program itself
    else:
        stewards.use_block(app, rt.user_endpoint_config, n)   # its steward rides this config for the block's whole life
    rt.runner_stale = True
    rt.block.own_endpoint = True   # its check queues behind no earlier block's work (_billed_behind)


def _batch_rows_refusal(app: AppCtx, shape: str, what: str) -> str | None:
    """A block switch (`what`: the change, said) refused while batch rows are in flight on the compute block, naming
    them and how to end them, as stop_endpoint is (live_work.in_flight_note): the run_shell task handles do not count
    them, and on SSH the old block idles out only after them — two blocks billing (review R2-H). None: nothing holds
    it."""
    if shape != "compute":
        return None
    held = live_work.in_flight_note(app, then="ask for the new block again", paused=False)
    return None if held is None else f"can't change {what}: {held}."

def _apply_partition(app: AppCtx, shape: str, rt: ShapeRuntime, partition: str | None) -> str | None:
    """Point this shape's next provision at `partition`, invalidating a stale runner. Returns a
    rejection notice (and applies nothing) when a task is still running on the shape: the change would
    mark the runner stale, and the next _runner_for would close its Executor and cancel that task — so
    make the caller poll_task/stop_endpoint first. Otherwise returns None.

    No-op when `partition` is None (keep the facility/profile default) or unchanged, or for the
    login shape, which has no partition. A real change means a different scheduler block (_repoint): the
    confirmation covered the old block only, the cached runner is stale (its Executor captured the old partition at
    build time — _runner_for rebuilds it), and nothing cancels the old block (an SSH endpoint's idle-releases on its
    own, min_blocks=0; a facility endpoint's is left billing and named). The selection persists for the session, a
    stop included."""
    if partition is None or not rt.user_endpoint_config.get("compute"):
        return None
    if rt.user_endpoint_config.get("partition") == partition:
        app.compute_choice["partition"] = partition  # named, though unchanged: the session's choice now (its source)
        return None
    live = _live_task_handles(app, shape)
    if live:
        return (f"can't change partition to {partition!r}: a task is still running "
                f"(task_id={live[0][0]!r}) on shape {shape!r}. poll_task it to completion first (stop_endpoint "
                "refuses while it runs).")
    # a command inside its sync-wait: the swap would orphan it, and its count would vouch for the new block
    if rt.inflight:
        return (f"can't change partition to {partition!r}: a command is still running on shape {shape!r} "
                "(inside run_shell's wait). Let it return, then change it.")
    if (held := _batch_rows_refusal(app, shape, f"partition to {partition!r}")) is not None:
        return held
    _repoint(app, shape, rt, {"partition": partition})
    return None

def _apply_account(app: AppCtx, shape: str, rt: ShapeRuntime, account: str | None) -> str | None:
    """Point this shape's next provision at `account` (the chosen allocation) — the account
    analogue of _apply_partition. Returns a rejection notice (and applies nothing) when a task is still
    running on the shape (the runner swap would cancel it). compute-shape only; the config_template
    renders `account` from user_endpoint_config with the profile default, so a selection here overrides
    it. A change is a different block (_repoint); the selection persists for the session, a stop included."""
    if account is None or not rt.user_endpoint_config.get("compute"):
        return None
    if rt.user_endpoint_config.get("account") == account:
        app.compute_choice["account"] = account  # named, though unchanged: the session's choice now (its source)
        return None
    live = _live_task_handles(app, shape)
    if live:
        return (f"can't change account to {account!r}: a task is still running "
                f"(task_id={live[0][0]!r}) on shape {shape!r}. poll_task it to completion first (stop_endpoint "
                "refuses while it runs).")
    # a command inside its sync-wait: the swap would orphan it, and its count would vouch for the new block
    if rt.inflight:
        return (f"can't change account to {account!r}: a command is still running on shape {shape!r} "
                "(inside run_shell's wait). Let it return, then change it.")
    if (held := _batch_rows_refusal(app, shape, f"account to {account!r}")) is not None:
        return held
    _repoint(app, shape, rt, {"account": account})
    return None

def _apply_walltime(app: AppCtx, shape: str, rt: ShapeRuntime, walltime: str | None) -> str | None:
    """Point this shape's next block at `walltime` (HH:MM:SS, checked: terms.walltime_arg) — the walltime analogue of
    _apply_partition, refused (nothing applied) while work of ours holds the block. compute-shape only (the login node
    has no block walltime). A change is a different block (_repoint: spend is asked again); the walltime persists for
    the session, a stop included, and every bound read from the shape's config — the task ceiling of the runner rebuilt
    for it, the walltime presumption, the billing bound — reads the new block's."""
    if walltime is None or not rt.user_endpoint_config.get("compute"):
        return None
    now = rt.user_endpoint_config.get("walltime")
    # the same length is the same block, however the config spells it (a details= "1:00:00", Slurm's "1-00:00:00"):
    # no switch, and the session keeps the config's own text, so the block's key and its config hash stay as they are
    if now == walltime or (now and _parse_hhmmss(now) == _parse_hhmmss(walltime)):
        app.compute_choice["walltime"] = now  # named, though unchanged: the session's choice now (its source)
        return None
    live = _live_task_handles(app, shape)
    if live:
        return (f"can't change walltime to {walltime!r}: a task is still running "
                f"(task_id={live[0][0]!r}) on shape {shape!r}. poll_task it to completion first (stop_endpoint "
                "refuses while it runs).")
    if rt.inflight:
        return (f"can't change walltime to {walltime!r}: a command is still running on shape {shape!r} "
                "(inside run_shell's wait). Let it return, then change it.")
    if (held := _batch_rows_refusal(app, shape, f"walltime to {walltime!r}")) is not None:
        return held
    _repoint(app, shape, rt, {"walltime": walltime})
    return None

def _apply_resources(app: AppCtx, shape: str, rt: ShapeRuntime, updates: dict[str, Any]) -> str | None:
    """Point this shape's next block at a size (resources.requested's updates: cores, memory, GPUs per node, nodes,
    whole node; None clears a key) — the analogue of _apply_partition and _apply_account. A real change is a different
    block (`_repoint`): the confirmation covered the old size only, the old block is handled as a partition switch
    handles it, and the size persists for the session (`app.compute_choice`), a stop included. Refused (nothing
    applied) while a task or a command in its sync-wait is on the shape, as a partition change is. A value named again
    unchanged is the session's choice now (BlockTerms' size_source). The caller has validated it against the partition
    (terms.size_refusal); the login shape has no size."""
    if not updates or not rt.user_endpoint_config.get("compute"):
        return None
    uec = rt.user_endpoint_config
    changed = {k: v for k, v in updates.items() if uec.get(k) != v}
    # a batch-derived block's worker count (resources.WORKERS) is that block's alone: never the session's choice
    chosen = {k: v for k, v in updates.items() if k != resources.WORKERS}
    if not changed:
        app.compute_choice.update(chosen)  # named, though unchanged: the session's choice now (its source)
        return None
    after = dict(uec)
    for k, v in updates.items():
        if v is None:
            after.pop(k, None)
        else:
            after[k] = v
    if (size_key(app, after) == size_key(app, uec)
            and after.get(resources.WORKERS) == uec.get(resources.WORKERS)):   # other workers: another block
        # The same block in other words (cores=8 when 8 is the proposed slice; whole_node=True on a whole-node
        # partition): the session's choice now, no switch — the block that is up stays the confirmed one (review
        # round 1: it was taken for a different block, left to idle and billed, and a new one asked for).
        for k, v in updates.items():
            if v is None:
                uec.pop(k, None)
            else:
                uec[k] = v
        app.compute_choice.update(chosen)
        return None
    what = ", ".join(f"{resources.KEY_ARGS.get(k, k)}={v!r}" for k, v in updates.items()
                     if k in changed and (v is not None or k not in (resources.WHOLE, resources.WORKERS)))
    live = _live_task_handles(app, shape)
    if live:
        return (f"can't change the block's size ({what}): a task is still running (task_id={live[0][0]!r}) on shape "
                f"{shape!r}. poll_task it to completion first (stop_endpoint refuses while it runs).")
    if rt.inflight:
        return (f"can't change the block's size ({what}): a command is still running on shape {shape!r} (inside "
                "run_shell's wait). Let it return, then change it.")
    if (held := _batch_rows_refusal(app, shape, f"the block's size ({what})")) is not None:
        return held
    app.compute_choice.update({k: v for k, v in chosen.items() if k not in changed})
    _repoint(app, shape, rt, changed)
    return None

def _repoint(app: AppCtx, shape: str, rt: ShapeRuntime, updates: dict[str, Any]) -> None:
    """A real partition, account, size or walltime change (`updates`: config key -> value; None clears the key), once
    nothing of ours holds the block: a different block.

    The spend confirmation covered the old terms' block only, so it is dropped: the call answers needs_confirmation
    unless it carries confirm_spend=True itself, and the answer says what became of the old block
    (`rt.switch`; notices.spend._reask_prefix). Nothing here cancels that block: on an SSH endpoint
    it idle-releases on its own (min_blocks=0) and stop_endpoint cancels it; on a facility endpoint it is left billing
    and remembered for naming (_leave_switched, #178). Either way whatever block of ours is known up there is billed
    once, to the latest it can bill (_leave_block). A block with a driver of its own is ended by the call that switches,
    off this lock, once its node says that nothing runs there (`FacilityContext.leaving`): the next command goes to the
    new block, so the old one would bill for nothing. A finished command the wrong-block guard refused is taken in first
    (`_settle_refusals`): the replacement it found is such a block. If the old job is met again later, it keeps its age
    (dated by its job) and bills afresh from that confirmation: switching back and forth over-counts, never under.
    Task handles from before the switch stop vouching for this shape's block (a fresh `Block`; `block_epoch` names the
    switch in later wording). The new value is the session's choice (`app.compute_choice`)."""
    _settle_refusals(app, shape, rt)
    _check_reaped(app, shape, rt)  # a reap that already happened must not hide behind the switch
    # a re-ask's "the size was read again … the block would hold X" names a block this change replaces: the terms
    # after it are the new ones, said as such (review round 2: it was still said after cores=4)
    rt.unstarted = None
    # every derived block a batch's answer quoted was quoted on the terms this change replaces: a yes to one is asked
    # again (review round 3: 65 CPUs quoted on one partition started on another after ensure_endpoint_up moved it)
    app.batch_quoted.clear()
    uec = rt.user_endpoint_config
    terms = block_key(app, rt)  # partition, account, what the block holds, walltime: what the confirmation covered
    confirmed = _billable(rt) and rt.spend_confirmed
    sized = any(k in resources.SIZE_KEYS for k in updates)
    timed = "walltime" in updates
    if facility_caps(app).can_cancel_blocks:  # an SSH endpoint: a block idles out — banked to its latest end, unnamed
        _leave_block(app, shape, rt, how="switch", remember=False)
    elif (left := _leave_switched(app, shape, rt)) is not None:  # a facility endpoint: it bills on, and is named
        rt.switch.left = left
    if confirmed:
        rt.spend_confirmed = False
        rt.switch.terms = terms
        rt.switch.size_moved, rt.switch.walltime_moved = sized, timed
        # what the old terms' block does now (notices.spend._switch_fate): a block that came up idle-releases after its
        # last task; one that never did may sit HELD, which never starts or idle-releases
        rt.switch.left_up, rt.switch.left_pilots = _came_up(rt), rt.pilots
    elif rt.reap.why is not None and rt.switch.reap_terms is None:
        rt.switch.reap_terms = terms  # spend is asked anyway (a reap): remember the reap's terms
    elif rt.switch.terms is not None:  # a later switch of an already-switched shape: what it moved too
        rt.switch.size_moved = rt.switch.size_moved or sized
        rt.switch.walltime_moved = rt.switch.walltime_moved or timed
    # A check of the old terms still queued may have asked their user endpoint for a block that can still land: the
    # old runner is retired NOW, before the terms change, and the endpoint keeps its checks (`_retire_runner`) — with
    # the old terms and the pilot that died there, if one did — so a stop still sees, cancels and names them. (A switch
    # is refused while our work is on the block, so no task of ours is cut off by it.)
    if facility_caps(app).can_cancel_blocks:
        _retire_runner(app, rt)
        rt.runner = None
    _bank_warm_interval(rt, app)  # (a no-op once the block was left)
    if resources.WORKERS not in updates:
        # a batch-derived block's worker count is that block's alone: ANY other block — another size, partition or
        # account — runs without it unless its own ask names one (review R2-E)
        uec.pop(resources.WORKERS, None)
    for key, value in updates.items():
        if value is None:
            uec.pop(key, None)
        else:
            uec[key] = value
        if key != resources.WORKERS:   # a derived block's workers are that block's alone, never the session's
            app.compute_choice[key] = value
    if uec.get("compute"):   # the route's default GPUs follow the partition, unless the session chose its own
        with_default_gpus(app, uec, asked=resources.GPUS in app.compute_choice)
    rt.runner_stale = True
    if (driver := rt.block.driver) is not None:
        rt.switch.ends = True
        if driver.gone() is None:
            app.leaving.append(driver)
    # a different partition or account is a different block: not the old one's age, nor its cold-start clock (its grace
    # starts with its own request, #32), and the old one's tasks are no news about it
    rt.block = Block()
    rt.pilots = None  # the new terms' block request gets a probe of its own
    _forget_presumed(rt)
    rt.block_epoch += 1

def _settle_refusals(app: AppCtx, shape: str, rt: ShapeRuntime) -> None:
    """Before a switch lets go of the block: a finished command of this runtime that the wrong-block guard refused, not
    polled yet, found a replacement block — take that in now, as its poll would have (`_wrong_block_outcome`: a kicked
    reap), so the switch leaves the replacement billed and named, not the block that is gone. The handle stays: its
    poll still says the command did not run. A reap found here was told to no one: the calling call answers
    needs_confirmation with it (`reap.told` left False), as any call that finds a reap does."""
    for h in list(app.tasks.values()):
        if (h.shape == shape and h.guard is not None and h.future.done() and not h.future.cancelled()
                and _same_block(rt, h.block)
                and (refused := _guard_refusal(_finished_outcome(h), h.guard)) is not None):
            was = rt.reap.why
            _wrong_block_outcome(app, shape, rt, h.guard, refused, reset=h.reset, at=h.done_at, epoch=h.epoch)
            if was is None and rt.reap.why is not None:
                rt.reap.told = False

def _check_queued(rt: ShapeRuntime) -> bool:
    """A check (canary) of ours is still queued on the endpoint: its runner holds one unresolved, or the last check
    timed out and nothing has proved a block live since. On a facility endpoint the facility starts (or keeps) a
    billed block for it, whatever this session does next — nothing here can cancel it (#178)."""
    if getattr(rt.runner, "canary_pending", False) is True:
        return True
    c = rt.last_canary
    return check_out_still(c) and rt.block.warm_confirmed_at is None

def _work_on_block(app: AppCtx, shape: str, rt: ShapeRuntime) -> bool:
    """Work of ours may still be on the block: a task whose end is not stamped yet (running, or presumed lost but never
    resolved), a call still inside its sync-wait, or a command whose result this process cannot fetch, inside its
    ceiling (`_lost_work`: review round 7, F1). Its idle window cannot have started, so the idle bound says nothing
    about when it ends: the block is banked to its walltime's end ("busy"), as with a running task — a lost command
    may still be queued behind other work there, so its ceiling is no bound while it lasts."""
    return (bool(rt.inflight) or any(h.done_at is None for h in app.tasks.values() if h.shape == shape)
            or _lost_work(app, shape))

def _resolve_left(app: AppCtx, shape: str, rt: ShapeRuntime, now: float,
                  how: str) -> tuple[LeftBlock, float | None] | None:
    """The block this shape leaves running on a facility endpoint — and where its spend clock stands, from which a stop
    banks it to its latest end — or None when there is none to name. Read BEFORE the shape's state is dropped, in this
    order (#178):
    1. the block confirmed warm (`block.job`; its identity survives a failed check);
    2. else the new block a check found answering after a reap (`reap.kicked`: the check's own job), from its answer;
    3. else a block whose check answered after its caller stopped waiting (`canary_answer`: read now, never waited on);
    4. else the block the idle presumption took for gone (`presumed.job`), to its latest end;
    5. else a check still queued (`_check_queued`): no block seen yet, no job id.
    A held block (#212: its submit may have queued a job) is a "held" entry in place of 2–5, and carries the cause on 1
    (`held`: that job may be queued beside the block).
    A check still queued is flagged on 1, 2 and 4. The latest end (`until`, `bound`) is the idle bound — last activity +
    idle window + _RELEASE_BOUND_S, capped at the walltime's end and the charge allowance (`_bill_end`) — or that
    walltime bound alone when the idle window is unknown, or when work of ours may still be on the block
    (`_work_on_block`: no idle window has started). `ends_by`, when it can no longer run, is its walltime's end."""
    if not _billable(rt):
        return None
    uec = rt.user_endpoint_config
    wall = _parse_hhmmss(uec.get("walltime"))
    idle = _idle_window(app)
    queued = _check_queued(rt)
    held = queued_cause(rt.block.may_be_queued) if rt.block.may_be_queued is not None else None
    base = LeftBlock(endpoint_id=app.state.endpoint_id, job=None, until=None, left_at=now, how=how,
                     check_queued=queued, partition=uec.get("partition"), account=uec.get("account"),
                     multi=not _single_block(rt), held=held, steward=_key_box(uec))

    def answered(seen: float, job: str | None, check_queued: bool) -> LeftBlock:  # a block seen only by a check
        until = seen + idle + _RELEASE_BOUND_S if idle else None
        bound = "idle" if idle else ("walltime" if wall else None)
        ends = seen + wall if wall else None  # it started before it answered: its walltime ends before this
        if wall:   # …and it bills no later than that end and the charge allowance
            until = min(until, _bill_end(seen, wall)) if until is not None else _bill_end(seen, wall)
        return replace(base, job=job, until=until, bound=bound, ends_by=ends, check_queued=check_queued)

    if rt.block.since is not None:
        ends = rt.block.since + wall if wall else None
        billed = _bill_end(rt.block.since, wall) if wall else None   # the latest it can bill to, by its walltime
        if _work_on_block(app, shape, rt):
            until, bound = billed, ("busy" if billed is not None else None)
        else:
            until, bound = _release_bound(app, shape, rt), "idle"
            if until is None:
                until, bound = billed, ("walltime" if billed is not None else None)
        # the clock is banked first (_leave_block): from where it stopped
        return replace(base, job=rt.block.job, until=until, bound=bound, ends_by=ends, verified=True), None
    if held is not None:   # no block seen: the job its submit may have queued (#212), its id unknown, its end too
        return replace(base, kind="held"), None
    canary = rt.last_canary
    if rt.reap.kicked and canary is not None and canary.ok:
        # not adopted (no age, no clock) until the user confirms it — but it has been billing since it answered
        seen = min(now, canary.answered_at) if canary.answered_at else now
        return answered(seen, canary.worker_job, queued), seen
    late = getattr(rt.runner, "canary_answer", lambda: None)()
    if isinstance(late, CanaryResult) and late.ok:
        # our check answered after its caller stopped waiting: the block it started (or ran on) is up, unbilled so far
        if late.worker_user:
            app.worker_user = late.worker_user
        seen = min(now, late.answered_at) if late.answered_at else now
        _saw_job(app, late.worker_job, seen)
        return answered(seen, late.worker_job, False), seen
    if rt.presumed.since is not None:
        ends = rt.presumed.since + wall if wall else None
        return (replace(base, job=rt.presumed.job, until=rt.presumed.until, bound="idle", ends_by=ends,
                        verified=True), rt.presumed.billed_until)
    if queued:
        return replace(base, kind="check"), None  # a queued check never expires: the queue wait is unbounded
    return None

def never_asked(rt: ShapeRuntime) -> bool:
    """Was nothing ever sent for this shape's block (its bring-up failed first)? No block can come of it then."""
    return rt.runner is None and rt.last_canary is None and rt.block.since is None

def _leave_block(app: AppCtx, shape: str, rt: ShapeRuntime, *, how: str, remember: bool = True) -> LeftBlock | None:
    """A facility-endpoint stop, detach, reconnect or switch lets go of this shape's block, which keeps billing (no
    cancel channel there, #178): resolve it (`_resolve_left`), stop its spend clock and bank it ONCE to its latest end —
    the honest upper bound, beyond now when that is still ahead — and remember it in `app.left_blocks`, where it is
    only ever NAMED again (a later stop, a teardown, a re-bind note), never billed or dated. A refused command not yet
    polled is taken in first (`_settle_refusals`): the block left is then the replacement it found. A block D9's clock
    runs on is counted on, from its own record (`_carry_behind`). Callers hold app.lock."""
    _settle_refusals(app, shape, rt)
    _carry_behind(app, shape, rt)
    now = time.monotonic()
    _prune_left(app, now)
    found = _resolve_left(app, shape, rt, now, how)
    if found is None:
        end_block(rt, app, "refused" if never_asked(rt) else "left")
        return None
    left, billed = found
    if rt.block.since is not None:  # the confirmed block: stop its clock where a drop would (now, or its presumed end)
        _bank_warm_interval(rt, app, until=_presumed_release_at(app, shape, rt))
        billed = rt.block.clock_stopped_at
    # The job's high-water mark: how far a bank of ours has already counted this job. The tail adds only the part
    # beyond it, so stop/re-confirm cycles of one block never recount a span its earlier tail counted (each cycle can
    # still count its own confirmation-to-stop clock twice: session_spend is an upper bound).
    key = (left.endpoint_id, left.job) if left.job else None
    mark = app.billed_to.get(key) if key is not None else None
    start = billed if billed is None or mark is None else max(billed, mark)
    counted = billed
    if left.until is not None and start is not None and left.until > start:
        accrue(rt, app, node_hours(left.until - start, _block_nodes(rt, app)))
        counted = left.until
    if key is not None and counted is not None:
        app.billed_to[key] = counted if mark is None else max(mark, counted)
    end_block(rt, app, "left", queued=left.check_queued or left.kind == "held")
    if remember:  # an SSH switch is banked the same way, but never named: a stop there cancels it
        _remember_left(app, left)
    return left

def _remember_left(app: AppCtx, left: LeftBlock) -> None:
    """Keep `left` in `app.left_blocks`, replacing an entry for the same job — or, unnamed, the same kind on the same
    partition and account: the most recent queued check per partition and account is kept (one facility user endpoint
    each), so checks left on other partitions stay named. A held entry (#212) replaces none and is replaced by none:
    each stands for a job of its own that may be queued."""
    def same(b: LeftBlock) -> bool:
        if b.endpoint_id != left.endpoint_id or b.kind != left.kind or left.kind == "held":
            return False
        if left.job is not None or b.job is not None:
            return b.job == left.job
        return (b.partition, b.account) == (left.partition, left.account)
    app.left_blocks = [b for b in app.left_blocks if not same(b)] + [left]

def _leave_switched(app: AppCtx, shape: str, rt: ShapeRuntime) -> LeftBlock | None:
    """A partition or account switch on a facility endpoint: leave the old block (`_leave_block`, banked once), then let
    go of everything that still points at it — the old runner (closed: its unread late answer belongs to the old
    partition), the last check and a reap's kick — so no later stop reads that block again and files it under the new
    partition (review of a6de41e, X). Returns the block left, for the spend question to name."""
    left = _leave_block(app, shape, rt, how="switch")
    _bank_warm_interval(rt, app)  # (a no-op once _leave_block banked it)
    _retire_runner(app, rt)
    rt.runner, rt.runner_stale = None, False
    rt.last_canary, rt.reap.kicked = None, False
    return left

def _prune_left(app: AppCtx, now: float | None = None) -> list[LeftBlock]:
    """Drop the left BLOCKS that cannot still be running — past their walltime's end — and return the rest. A queued
    check is never dropped: the queue wait is unbounded, and the facility keeps starting blocks while it waits; its
    entry stays dated instead ("left queued at …; it may have run since")."""
    now = time.monotonic() if now is None else now
    app.left_blocks = [b for b in app.left_blocks if b.ends_by is None or b.ends_by > now]
    return app.left_blocks

def _left_spend_stopped(blocks: list[LeftBlock], now: float) -> bool | None:
    """`spend_stopped` for a facility-endpoint stop or detach: never True (nothing here cancels a block). False while a
    block it left may still bill or a check of ours is queued (the facility starts or keeps a block for it); None when
    every block is presumed released by now, or none is known."""
    if any(_left_state(b, now) in ("up", "queued") or b.check_queued for b in blocks):
        return False
    return None

def _left_block_state(blocks: list[LeftBlock], now: float) -> BlockState:
    """`block_state` for a facility-endpoint stop or detach: the block's PRESUMED state, never 'cold' while one may
    still run — 'warm' (a block may still bill), 'provisioning' (a check of ours queued: the facility may be starting
    one), else 'cold'."""
    states = {_left_state(b, now) for b in blocks}
    if "up" in states:
        return "warm"
    return "provisioning" if "queued" in states or any(b.check_queued for b in blocks) else "cold"

def _left_job(blocks: list[LeftBlock], now: float) -> str | None:
    """`block_job_id`: the first named block that may still bill (the stop's own first), else the first named at all."""
    for b in blocks:
        if b.job and _left_state(b, now) == "up":
            return b.job
    return next((b.job for b in blocks if b.job), None)

def _take_left(app: AppCtx, rt: ShapeRuntime, job: str | None) -> None:
    """A block first confirmed warm answers for the entries a facility stop, detach, reconnect or switch left on this
    endpoint (#178) — for NAMING only: the same job is that block, now this shape's again; with one block at most, an
    entry on the same partition and account (the same facility user endpoint, so a queued check of it too) is gone,
    since the endpoint started this block only after it went. Either way it leaves `app.left_blocks`, so no later
    notice names a stale job. Nothing is billed or dated from it: the block confirmed now bills from its answer — from
    its job's start only when that job started after this confirmation's yes (`_provision`), so a job met again is
    never counted again from its start (session_spend is an upper bound, and may count the overlap of that answer and
    the left block's bank twice). A held entry (#212) stays: the job it stands for is a scheduler job of its own, not
    this block — only a stop or a teardown ends it."""
    eid, uec = app.state.endpoint_id, rt.user_endpoint_config
    app.left_blocks = [
        b for b in app.left_blocks
        if b.kind == "held" or not (b.endpoint_id == eid and ((job is not None and b.job == job) or (
            _single_block(rt) and _same_uep(b, uec))))
    ]


def _key_box(uec: dict) -> str | None:
    """The steward key's mailbox a config carries (hpc_bridge.stewards.KEY), or None."""
    from . import stewards

    key = uec.get(stewards.KEY)
    return str(key.get("mailbox")) if isinstance(key, dict) and key.get("mailbox") else None


def _same_uep(b: LeftBlock, uec: dict) -> bool:
    """A left block is of the facility user endpoint config `uec` asks for: the same partition and account — and the
    same steward key, which on a facility endpoint is one per session and terms (hpc_bridge.stewards), so a block of
    another key is another user endpoint even on the same partition and account."""
    return (b.partition, b.account, b.steward) == (uec.get("partition"), uec.get("account"), _key_box(uec))

def _known_block_job(app: AppCtx, rt: ShapeRuntime | None) -> tuple[str | None, bool]:
    """The scheduler job of a CONFIRMED block of this shape's partition and account, not presumed gone, for the
    five-minute allocating notice to name — and whether it is this shape's own block (`block.job`, whose cancel the
    notice gives); else the newest confirmed block a stop or switch left on the same partition and account that may
    still bill (named, never given a cancel: it may be gone). (None, False): none. Never another partition's job, a
    presumed-gone one, or one only a check saw — the user could cancel someone else's job (#178)."""
    if rt is None:
        return None, False
    if rt.block.job:
        return rt.block.job, True
    now, uec = time.monotonic(), rt.user_endpoint_config
    for b in reversed(_prune_left(app, now)):
        if (b.endpoint_id == app.state.endpoint_id and b.job and b.verified
                and _same_uep(b, uec)
                and (b.until is None or b.until > now)):
            return b.job, False
    return None, False

async def _drop_compute_shape(app: AppCtx, *, released: bool = True) -> float:
    """Drop the billed (compute) shape so a later run re-provisions a FRESH block (its runner now
    points at the released block) and stop its spend clock. Keep the login shape (if any), the
    manager, the endpoint_id, and the login-node pin — the endpoint stays online and reusable. Done
    regardless of cancel confirmation: the runner is dead either way — with the release not confirmed
    (`released` False: a teardown's), banked to the block's latest end, not to now.
    Returns the spend the dropped shape had accrued; it is ALSO folded into `app.released_spend`, which
    _total_session_spend() counts — so callers must not add the return value again (0.1.18)."""
    async with app.lock:
        app.compute_stops += 1
        return _drop_compute_shape_locked(app, released=released)

def _drop_compute_shape_locked(app: AppCtx, *, released: bool = True) -> float:
    """_drop_compute_shape for a caller that already holds app.lock — a stop that must check what holds the block and
    drop it in ONE locked step, so no dispatch can be counted in between. `released` False: an SSH stop or teardown
    that could not confirm the block gone (a cold channel, a refused cancel, out of time, or a block that came up
    after the stop's last cancel), so the block may idle on — banked to its latest end, beyond now when that is still
    ahead, as a re-bind banks the block it leaves (`_leave_block`; review round 6: it was banked to that instant) — and
    kept in `AppCtx.ssh_left`, for a re-bind, a stop of another facility and a refusal to name: one nothing was seen of
    yet, too (it was asked for, and may come up)."""
    compute = app.shapes.get(DEFAULT_SHAPE)
    if compute is not None and not released:
        asked = SshLeft(up=False) if _billable(compute) and compute.spend_confirmed else None
        if app.state.endpoint_id is not None and (left := _ssh_left(compute) or asked) is not None:
            app.ssh_left[app.state.endpoint_id] = left
        _leave_block(app, DEFAULT_SHAPE, compute, how="stop", remember=False)
    until = _presumed_release_at(app, DEFAULT_SHAPE, compute) if compute is not None else None
    # the released block's poll handles are now dead (not one whose driver still looks for what its command left)
    _drain_shape_tasks(app, DEFAULT_SHAPE, driven=False)
    compute = app.shapes.pop(DEFAULT_SHAPE, None)
    _retain_inflight(app, compute)
    if compute is None:
        return 0.0
    # stop the spend clock — at the presumed release if the block idled out or hit its walltime long ago
    _bank_warm_interval(compute, app, until=until)
    # (one `_leave_block` let go of above has said "left"; one never sent for is no block)
    end_block(compute, app, "refused" if never_asked(compute) else "released")
    _retire_runner(app, compute)  # its checks still queued stay with the endpoint, for the stop that follows
    app.released_spend += compute.spend_accrued  # still part of the session: _total_session_spend counts it
    return compute.spend_accrued

def _forget_identity_verdicts(app: AppCtx) -> None:
    """A new Globus login may be a different identity, on every facility of the session: drop every sticky no-account
    verdict and make the runners rebuild (their Executors were built on the old credential)."""
    from .login import reset_identity_label

    reset_identity_label()  # the cached "who am I" may name the previous identity
    for on in app.views():
        on.worker_user = None  # ...and so may the local account the facility mapped it to
        for rt in on.shapes.values():
            if rt.no_account:
                rt.no_account = None
                rt.last_canary = None
            rt.runner_stale = True
        envs.drop_runner(on)   # the build runner's Executor too (block environments: review S7)
        if on.steward_local is not None:
            on.steward_local.token = None   # the previous login's exchange token: never written as the new one's…
            on.steward_local.written.clear()   # …and the one it wrote in a home is due, however long it has left
    for runner in app.swarm_logins.values():   # …and the login runners of the swarms elsewhere: made again when needed
        runner.close()
    app.swarm_logins.clear()

async def _ensure_warm_runner(app: AppCtx, shape: str) -> ProvisionResult | None:
    """Ensure a worker is live and the shape's runner is bound to it; returns the block state
    if NOT warm (caller returns a cold_start), else None. _provision -> _confirm_worker
    (re)creates the runner and proves a worker answered, so on 'warm' the runner is ready."""
    block = await _provision(app, shape, force_canary=False)
    return None if block == "warm" else block

def _busy_session(app: AppCtx, shape: str, session_id: str) -> str | None:
    """task_id of a task still running on this (shape, session_id), else None. A busy session can't
    take a second command: the two would concurrently mutate the same on-disk cwd/env on the worker.
    (A prior command that became a poll handle; one still inside its sync-wait has no handle yet, and is
    `AppCtx.sessions_waiting`'s — commands._ready_session checks both.)"""
    for tid, h in _live_task_handles(app, shape):
        if h.session_id == session_id:
            return tid
    return None

def _register_task(app: AppCtx, shape: str, session_id: str, command: str, fut, ceiling_s: float, *,
                   client_cancelled: bool = False, runtime: ShapeRuntime | None = None, reset: bool = False,
                   submission: Submission | None = None, guard: session_shell.Guard | None = None,
                   env: Any = None, block: Block | None = None) -> str:
    """Register a still-running task as a poll handle and return its id. Caller holds app.lock — or calls it in one
    synchronous step with no await around it (a cancelled call, which must not wait for the lock), which nothing can
    interleave with either. `runtime`: the shape runtime it was dispatched on (a released block's runtime is never
    rebuilt for it). `block`: the `Block` that runtime held when the command went out (default: the one it holds now)
    — its result is proof of life for that block only (`_same_block`), so a block a reap or a rejection started during
    the sync-wait is never vouched for. `guard`: its wrong-block guard (the job and nonce), so a refusal found when it
    is polled is still the replacement found. `env`: its env's (nonce, activation) — block environments — so a refusal
    found when it is polled is still a command that never ran (review S9)."""
    app.task_seq += 1
    task_id = f"{shape}-{app.task_seq}"
    sent_on = runtime if runtime is not None else app.shapes.get(shape)
    if block is None and sent_on is not None:
        block = sent_on.block
    handle = TaskHandle(
        future=fut,
        shape=shape,
        session_id=session_id,
        command=command,
        submitted_at=time.monotonic(),
        ceiling_s=ceiling_s,
        client_cancelled=client_cancelled,
        runtime=runtime,
        reset=reset,
        submission=submission,
        guard=guard,
        epoch=sent_on.block_epoch if sent_on is not None else 0,
        env=env,
        block=block,
    )

    def _stamp(_f: object) -> None:  # runs on the SDK's thread when the task resolves; one float assignment
        if handle.done_at is None and not fut.cancelled():  # a cancel (teardown) is not activity on the block
            handle.done_at = time.monotonic()

    fut.add_done_callback(_stamp)  # an already-done future calls it at once
    app.tasks[task_id] = handle
    return task_id

def _resolve_task(app: AppCtx, task_id: str) -> ShellOutcome | None:
    """Under the caller's app.lock: shape a terminal outcome if the task is gone/cancelled/finished
    (popping it — the atomic claim, so a concurrent poll gets a benign miss), else None if it's still
    running. Refreshes worker liveness / spend on a finished task. (A handle whose verdict a look by task id read
    carries it in a future of our own, dated by when it ended: `_settle_handle`.)"""
    handle = app.tasks.get(task_id)
    if handle is None:
        return ShellOutcome(
            phase="failed", block_state="warm", exit_code=None,
            notice=f"no task {task_id!r} — already retrieved, or its block ended (stop / partition / switch).",
        )
    fut = handle.future
    if fut.cancelled():
        app.tasks.pop(task_id, None)
        return ShellOutcome(
            phase="failed", block_state="warm", exit_code=None,
            notice=f"task {task_id!r} was cancelled when its block was torn down.",
        )
    if not fut.done():
        return None  # still running
    app.tasks.pop(task_id, None)  # atomic claim under the lock
    out = _finished_outcome(handle)
    # its future failed on the client's side alone (not the service's verdict): the task may live on — evidence
    runner = getattr(handle.runtime, "runner", None)
    if stream_broke(fut) and callable(renew := getattr(runner, "renew", None)):
        renew("the result stream failed on this machine's side", fut)   # its Executor's next send: a new one
    _keep_lost_command(app, handle.shape, handle.runtime, fut, getattr(runner, "task_client", lambda: None)(),
                       ceiling_s=handle.ceiling_s, sent_at=time.time() - (time.monotonic() - handle.submitted_at))
    _note_command_done(app, fut)
    if handle.guard is not None and (refused := _guard_refusal(out, handle.guard)) is not None:
        # refused on a replacement block, however late it is polled (a client-cancelled call's command included)
        return _wrong_block_outcome(app, handle.shape, handle.runtime, handle.guard, refused, reset=handle.reset,
                                    at=handle.done_at, epoch=handle.epoch)
    if handle.env is not None:   # block environments: its env refused it on the node — it ran nothing (review S9)
        nonce, act = handle.env
        if (ref := envs.refusal(out.exit_code, out.stderr_snippet, nonce)) is not None:
            out.phase, out.notice = envs.refused(app, ref, act, out.stderr_snippet or "")
    current = app.shapes.get(handle.shape)
    # proof of life for the block it ran on — not a reason to rebuild a released shape, nor news about a newer block
    # (a released runtime, or a switch, a reap or a rejection since it was sent: another `Block`)
    if _on_live_block(current, handle.block):
        _note_dispatch(current, out, at=handle.done_at)
    else:
        out.block_state = "cold"  # its block was released, switched away from, or ended while it ran
    if handle.client_cancelled and handle.stop is not None:   # a command stopped with its call: said so
        note = f"This is {cancelled_words(handle.stop)}."
        out.notice = f"{out.notice} {note}" if out.notice else note
    return _with_submission_notice(out, handle.submission, handle.shape)

def _finished_outcome(handle: TaskHandle) -> ShellOutcome:
    """A finished handle's result, shaped exactly as execute() would shape it."""
    try:
        res = handle.future.result()  # done -> returns at once (or raises the task's own exception)
    except Exception as exc:  # noqa: BLE001 - a failed task is an outcome, not a raise
        return dispatch.failure_outcome(exc, "warm")
    return dispatch.complete_outcome(res, "warm")

async def _endpoint_gone(app: AppCtx) -> bool:
    """True when nothing can resolve a pending task any more: the endpoint the task was dispatched
    to is unbound, or its manager reports offline/deleted. A KILLED BLOCK under a LIVE endpoint is
    not this — Parsl relaunches the block and the task eventually runs, so polling stays correct."""
    eid = app.state.endpoint_id
    if eid is None:
        return True
    try:
        return not await app.facility.manager_online(eid)
    except Exception:  # noqa: BLE001 - a status hiccup must not condemn a live task; keep polling
        return False
