"""Commands on a shape: run_shell, poll_task, reset_session and login_shell, their dispatch, and the login worker's
channel for hpc-bridge's own reads (split from server.py, consolidation Stage 7)."""
from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import secrets
import time
from collections.abc import Callable
from typing import Any, Literal, NamedTuple, TypeVar, cast

from . import (
    bring_up,
    calls,
    counterpart_driver,
    dispatch,
    earlier,
    envs,
    footprint,
    ledger_session,
    live_work,
    login_gate,
    sched_channel,
    sched_jobs,
    scheduler_ops,
    session_shell,
    stewards,
    task_polls,
    warmth,
)
from .agents import IMPLICIT, Agent
from .block_runner import BlockRunner
from .config import (
    PROVISION_GRACE_S,
    _task_ceiling_s,
)
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    Block,
    LoginRun,
    ShapeRuntime,
    TaskHandle,
    _no_facility_bound,
    facility_caps,
    facility_ssh,
)
from .cost import (
    _billable,
)
from .lifecycle import BlockState
from .login import NO_LOGIN, LoginNeededError
from .models import (
    BatchStatus,
    ConnectFacilityResult,
    EndpointStatus,
    LoginFootprint,
    LoginShellResult,
    ShellOutcome,
    Submission,
)
from .notices.block import (
    _block_left_s,
    _login_check_notice,
)
from .notices.connect import _no_facility_notice
from .notices.outcomes import (
    _busy_session_outcome,
    _cold_outcome,
    _looking_for_result_outcome,
    _needs_account_outcome,
    _needs_confirmation_outcome,
    _never_sent_outcome,
    _no_facility_outcome,
    _orphaned_outcome,
    _past_ceiling_outcome,
    _released_under_outcome,
    _reserved_session_outcome,
    _running_outcome,
    _scheduler_submit_notice,
    _shape_reject_outcome,
    _with_submission_notice,
)
from .notices.phrases import (
    personal_route_pointer,
)
from .runner import (
    stream_broke,
    wait_result,
)
from .session_shell import Session
from .shapes import LOGIN_WORKERS
from .warmth import (
    _busy_session,
    _endpoint_gone,
    _ensure_warm_runner,
    _live_task_handles,
    _note_dispatch,
    _register_task,
    _resolve_task,
    _shape_reject,
    _shape_runtime,
)


def _login_runner(app: AppCtx) -> LoginRun:
    """The free login-shape channel the scheduler ops ride (`LoginWorker`). Resolves `_run_shell` at call time from
    this module's namespace, so a test that patches `commands._run_shell` still reaches every scheduler op. Runs in
    `_INTERNAL_SESSION`, and is not an agent call: cancelled, its command is not tracked."""
    async def run(cmd: str) -> ShellOutcome:
        return await _run_shell(app, cmd, session_id=calls._INTERNAL_SESSION, shape="login")
    return run


class _Read(NamedTuple):
    """An internal read (`_login_reader`): the endpoint it was made for, whether it waits for none of the login
    worker's work (`idle_only`: no work out there at all), and whether it goes out only while a login worker is free
    (`spare`: fewer of the login shape's commands out than its workers, shapes.LOGIN_WORKERS)."""

    on: str | None
    idle_only: bool
    spare: bool = False


def _login_reader(app: AppCtx, on: str | None = None, *, idle_only: bool = True) -> LoginRun:
    """The login-shape channel for a read that must never provision (queues' estimates): bound to endpoint `on`
    (default: the one bound NOW), its command goes out only while that same endpoint is still bound and its login
    shape is up — and, with `idle_only`, while its one worker runs nothing else (a read would wait behind it) — else it
    comes back `failed`
    with nothing sent. Never a warm-up, a canary, a repair or a bootstrap: no SSH, and no other facility's login node
    after a re-bind (`_not_up_for_read`, under app.lock in the dispatch's own locked step). The other internal reads
    (earlier.refresh, the pilot probe) could take it in place of `_login_runner` in one line (idle_only=False to keep
    queuing behind the worker)."""
    read = _Read(on if on is not None else app.state.endpoint_id, idle_only)

    async def run(cmd: str) -> ShellOutcome:
        return await _run_shell(app, cmd, session_id=calls._INTERNAL_SESSION, shape="login", read=read)
    return run


def _not_up_for_read(app: AppCtx, shape: str, read: _Read) -> str | None:
    """Why an internal read (`_login_reader`) cannot go out now, or None. Callers hold app.lock."""
    rt = app.shapes.get(shape)
    if read.on is None or app.state.endpoint_id != read.on:
        return "not read: the endpoint it was asked of is no longer bound"
    if rt is None or rt.runner is None or rt.runner_stale or rt.block.warm_confirmed_at is None:
        return "not read: the login shape is not up, and a read never brings it up"
    if read.idle_only and (rt.inflight > 0 or _live_task_handles(app, shape)):
        return "not read: the login worker is busy"
    if read.spare and rt.inflight + len(_live_task_handles(app, shape)) >= LOGIN_WORKERS:
        return "not read: every login worker is busy"
    return None


def _login_idle(app: AppCtx) -> bool:
    """The bound endpoint's login shape is up and its one worker runs nothing (`_not_up_for_read`'s idle read): a look,
    without app.lock — what a catch-up on connect waits for before its read (governance.catch_up); the dispatch checks
    the endpoint again under the lock."""
    return _not_up_for_read(app, "login", _Read(app.state.endpoint_id, True)) is None


class LoginWorker:
    """hpc-bridge's own commands on the bound endpoint's login worker (context.LoginChannel): what
    `AppCtx.login_channel` is, so the modules under this one (batch, governance, bring_up) send them without importing
    it."""

    def runner(self, app: AppCtx) -> LoginRun:
        return _login_runner(app)

    def reader(self, app: AppCtx, on: str | None = None) -> LoginRun:
        return _login_reader(app, on)

    def busy(self, app: AppCtx) -> str | None:
        return _busy_session(app, "login", calls._INTERNAL_SESSION)

    def idle(self, app: AppCtx) -> bool:
        return _login_idle(app)


async def _login_shell(app: AppCtx, command: str, agent: Agent = IMPLICIT) -> LoginShellResult:
    # No lock: read-only login-node command, independent of the provision/runner state machine.
    login_exec = facility_ssh(app).login_exec
    if login_exec is None and not facility_caps(app).has_login_channel:
        return LoginShellResult(
            exit_code=1,
            notice="This facility is a compute-only multi-user endpoint: there is no SSH and no login "
            "node to shell into (the facility maps your Globus identity to a local account over "
            "AMQP). Use run_shell(shape='compute') — the block stays warm between calls. "
            + personal_route_pointer(app),
        )
    if login_exec is None:
        return LoginShellResult(exit_code=1, notice=_no_facility_notice(app))
    # a hand submit in a swarm: never run
    if (refused := await calls._swarm_door(app, agent, command, "login")) is not None:
        return LoginShellResult(exit_code=1, notice=refused[1])
    sub = await _detect_submission(command, "login")  # the same login node, over SSH: a job submitted here is billed
    gate = sched_jobs.gate_envelope(app, sub)
    if gate is not None:   # review A6: a fresh SSH runs outside the hold — the envelope's jobs go through run_shell
        return LoginShellResult(
            exit_code=1,
            notice=(f"Refused, NOTHING ran: this command submits a batch job by hand while envelope {gate['id']} is "
                    "open, and login_shell runs over a fresh SSH, outside the hold that adopts such a job into the "
                    "envelope. Use submit_job (the envelope admits it), or run_shell(command, shape='login') — it "
                    "asks, then submits HELD and adopts each job."),
        )
    try:
        rc, out, err = await login_exec(command)
    except Exception as exc:  # noqa: BLE001 - never crash the tool; report structurally
        return LoginShellResult(exit_code=1, notice=f"login_shell error: {type(exc).__name__}: {exc}"[:300])
    return LoginShellResult(
        exit_code=rc, stdout=out, stderr_snippet=err,
        notice=(_scheduler_submit_notice(sub, inside_block=False, phase="complete", exit_code=rc, stdout=out)
                if sub else None),
    )


async def _ready_session(
    app: AppCtx, shape: str, session_id: str, agent: Agent = IMPLICIT, *, agent_call: bool = False,
    read: _Read | None = None,
) -> tuple[BlockRunner, Session, ShapeRuntime, session_shell.Guard | None] | ShellOutcome:
    """The shared preamble of run_shell and reset_session: reject an unsupported shape, validate the
    session id, provision + bind the runner atomically under app.lock, and refuse to dispatch when
    the block is cold, the spend is unconfirmed, or a live task owns the session. Returns the runner,
    session and shape state — with the dispatch counted in `rt.inflight` under the lock, which the caller
    MUST undo when its sync-wait ends (`_dispatch_counted`, or `_uncount` if something raises before it) — and the
    dispatch's wrong-block guard (the block job it must run in, read in the same locked step, and a fresh nonce; None:
    unguarded), or the outcome to hand back. With no facility bound it refuses first: the implicit local default must
    never be provisioned in place of the facility the agent forgot to connect. With no Globus login stored, an answer
    that only states terms (needs_confirmation) is given as ever; a call that would reach Globus gets the login gate
    (`login_gate._login_for`, an agent's call) or the words (hpc-bridge's own).

    `agent_call`: the agent's own command. Its session is marked as waiting (`AppCtx.sessions_waiting`, by session id:
    a session's files are the same for every shape) and a second agent command there meanwhile is refused (code review
    2026-12, #18). hpc-bridge's own calls share their sessions on purpose (the internal one, a swarm's): read-only,
    they never change its cwd or env, and they queue as before — refused, a read would come back empty, read as data."""
    if _no_facility_bound(app):
        return _no_facility_outcome(app)
    if reject := _shape_reject(app, shape):
        return _shape_reject_outcome(reject)
    session = Session(session_id, app.scratch_root)  # validates session_id before provisioning
    for again in (False, True):
        try:
            if read is None:
                await warmth.advance(app, shape)
            return await _ready_locked(app, shape, session, session_id, agent, agent_call=agent_call, read=read)
        except LoginNeededError:
            # no Globus login stored, met at warmth._provision's boundary: nothing reached Globus, nothing was counted.
            # The agent's call gets the login's link (and, once it is stored or lands, is made once more); hpc-bridge's
            # own calls are not made to wait for a browser — they get the words, as the Client builders give them
            # (the block as this process last knew it: never `cold` for one that may bill — the login left mid-process)
            if not agent_call or again:
                return ShellOutcome(phase="failed", block_state=calls._standing_block(app, shape), notice=NO_LOGIN)
            if (needs := await login_gate._login_for(app)) is not None:
                return ShellOutcome(phase="failed", block_state=calls._standing_block(app, shape), notice=needs)
    raise AssertionError("unreachable")  # pragma: no cover - the second pass returns


async def _ready_locked(
    app: AppCtx, shape: str, session: Session, session_id: str, agent: Agent, *, agent_call: bool,
    read: _Read | None = None,
) -> tuple[BlockRunner, Session, ShapeRuntime, session_shell.Guard | None] | ShellOutcome:
    """`_ready_session`'s locked step and its answer: provision + bind the runner, count the dispatch, or say why not.
    Raises LoginNeededError (from `warmth._provision`) before anything is counted. `read` (an internal read,
    `_login_reader`): nothing is provisioned — the command goes out only on the warm runner already bound, in the same
    locked step that checks it (`_not_up_for_read`)."""
    busy = None
    busy_cancelled = False
    busy_stop: str | None = None
    guard: session_shell.Guard | None = None
    async with app.lock:  # provision + bind the runner atomically (no race with a concurrent stop)
        # a jobs or pool tool call's command goes to the endpoint the call started on, or nowhere: checked here, in the
        # step a connect_facility (which holds this lock) cannot slip past (sched_channel.CALL_ENDPOINT, review round 2)
        if (was := sched_channel.CALL_ENDPOINT.get()) is not None and app.state.endpoint_id != was.endpoint:
            refused = ShellOutcome(phase="failed", block_state=calls._standing_block(app, shape),
                                   notice=sched_channel.NOT_SENT)
            refused._endpoint_changed = True
            return refused
        if (other := calls._agent_not_covered(app, shape, agent)) is not None:   # another conversation's yes
            return calls._another_agents_yes_outcome(app, shape, other, agent)
        if read is not None:   # an internal read (`_login_reader`): it never provisions
            if (why := _not_up_for_read(app, shape, read)) is not None:
                return ShellOutcome(phase="failed", block_state=calls._standing_block(app, shape), notice=why)
            not_warm = None
        else:
            not_warm = await _ensure_warm_runner(app, shape)
        rt = _shape_runtime(app, shape)
        runner = rt.runner
        if not_warm is None:
            busy = _busy_session(app, shape, session_id)
            if busy is None and agent_call and session_id in app.sessions_waiting:
                return _busy_session_outcome(None, shape, session_id)   # its command is still in its sync-wait
            if busy is None:
                if agent_call:
                    app.sessions_waiting.add(session_id)   # handed back with the count
                # the worker is about to be busy with this: a canary meanwhile is not a reap probe — on this block only
                # (`Block.waiting`: a reap during the wait starts another, which this call is no news about)
                rt.inflight += 1
                rt.block.waiting += 1
                rt.driven += rt.block.driver is not None
                # The confirmed block's job: the command runs only there. Within CANARY_TTL_S no check ran first, so
                # this guard is what keeps it off a replacement the user never confirmed (session_shell).
                guard = warmth._new_guard(rt)
            else:
                busy_cancelled, busy_stop = app.tasks[busy].client_cancelled, app.tasks[busy].stop
    if not_warm == "needs_confirmation":  # billed shape, spend not acknowledged (or its block reaped) -> don't dispatch
        out = _needs_confirmation_outcome(app, rt, agent.consent)
        out.notice = earlier.spend_lead(app, rt) + (out.notice or "")   # an earlier server's block still billing here
        return out
    if not_warm == "needs_account":  # account-required facility, no account -> don't dispatch, nothing started
        return _needs_account_outcome(app, rt)
    if not_warm is not None:
        return await _cold_answer(app, shape, rt, not_warm)
    if busy is not None:  # a live task owns this session's cwd/env -> don't dispatch a second command
        return _busy_session_outcome(busy, shape, session_id, client_cancelled=busy_cancelled,
                                     internal=session_id == calls._INTERNAL_SESSION, stop=busy_stop)
    assert runner is not None  # _ensure_warm_runner returns None only after binding the runner
    return runner, session, rt, guard


# How long run_shell's cold answer reuses the last pilot probe's words on a still-cold block before probing again: the
# probe is a login-shape round trip (two, with its check), and an agent may poll run_shell every few seconds.
_COLD_PROBE_REUSE_S = 60.0
# ...and how long its own probe may take: the login shape has ONE worker, and a command of the agent's on it would hold
# the probe for the whole sync-wait. Cut off at this, or skipped while the login shape has work in flight, the answer
# is the plain cold start and nothing is recorded (the next answer probes again). The probe's internal dispatch is not
# tracked, so cancelling it leaves nothing behind but the read-only command.
_COLD_PROBE_WAIT_S = 15.0


async def _cold_answer(app: AppCtx, shape: str, rt: ShapeRuntime, block: BlockState) -> ShellOutcome:
    """run_shell's and reset_session's answer on a shape that is not warm (`_cold_outcome`). A billed block still
    cold past the cold-start grace says what ensure_endpoint_up's answer says of its pilot (#32, #213) — queued, HELD,
    already FINISHED, or none in the scheduler and likely REJECTED, with the reply its user endpoint logged — so an
    agent polling run_shell learns it too, not "allocating nodes…" forever (Perlmutter report, 2026-10-29): the last
    probe of this cold spell on these terms while it is under `_COLD_PROBE_REUSE_S` old (ensure_endpoint_up's or an
    earlier answer's), else a probe of its own, bounded by `_COLD_PROBE_WAIT_S` and skipped while the login shape is
    busy. On the probe's read alone the phase stays cold_start. Where it quoted a refusal of these terms (`probe_said`
    keeps whether it did, until its look is spent: `_look_owed`), the answer may instead be the void
    ensure_endpoint_up's would be (`_void_logged_refusal`, #212's D1: the same look, words and recorded verdict), said
    `failed` with the block cold, as a REJECTED check is (`_cold_outcome`): a poll does not leave the old yes for the
    runner to send a check again on. The look is skipped while the login shape is busy as it would start (read again
    then: the probe took up to `_COLD_PROBE_WAIT_S`), and stays owed for the next poll. The grace clock starts here too,
    as on ensure_endpoint_up's first cold poll."""
    out = _cold_outcome(block, rt.last_canary, app=app, rt=rt)
    if out.phase == "cold_start" and (driver := rt.block.driver) is not None:   # it knows: nothing more to read
        out.notice = driver.cold().words
        return out
    if out.phase == "cold_start" and shape == "login" and (words := _login_check_notice(rt.last_canary)):
        out.notice = words   # no allocation on a login node: what the service says of its check, once looked up
    eid = app.state.endpoint_id
    if (out.phase != "cold_start" or not eid or not _billable(rt) or not rt.spend_confirmed
            or not facility_caps(app).can_meter_scheduler):
        return out
    async with app.lock:
        if app.shapes.get(shape) is not rt or app.state.endpoint_id != eid:
            return out
        now = time.monotonic()
        probed = rt.block   # the block the probe reads (read before it, as the probe reads it)
        if probed.cold_since is None:
            probed.cold_since = now
        since = probed.cold_since
        elapsed, seen = now - since, rt.probe_said
        busy = calls._login_busy(app)
    if elapsed < PROVISION_GRACE_S:
        return out
    if seen is not None and seen[0] is probed and seen[1] >= since and now - seen[1] < _COLD_PROBE_REUSE_S:
        found, refused = seen[2], seen[3]
    elif busy:  # its one worker is running a command: a probe would wait behind it
        found, refused = "", False
    else:
        try:
            found, probe = await asyncio.wait_for(bring_up._probe_cold_block(app, shape, rt, eid, elapsed),
                                                  _COLD_PROBE_WAIT_S)
        except TimeoutError:
            found, probe = "", None
        refused = probe is not None and probe.refused
    if refused:
        async with app.lock:   # as the look would start: the agent may have started a login command meanwhile
            look = not calls._login_busy(app) and bring_up._look_owed(rt, probed)
        if look and (voided := await bring_up._void_logged_refusal(app, shape, rt, eid, probed)) is not None:
            return ShellOutcome(phase="failed", block_state="cold", notice="scheduler compute shape: " + voided)
    if found:
        out.notice = f"{out.notice} {found}" if out.notice else found
    return out


async def _detect_submission(command: str, shape: str) -> Submission | None:
    """The scheduler job `command` starts by hand (sbatch/qsub/salloc, or srun outside a block), or None. The spend
    floor never sees one: the login shape is free, and from inside a block it is a new job beside the block. Worked
    out BEFORE the dispatch is counted (never between the count and the submit), off the event loop and outside
    app.lock, and never raising — recognising a submission must not fail or stall the command. A command the reading
    cannot finish (`scheduler_ops.Unanalysable`: nested too deep to read) reads as no submit here: no advisory, as
    before. Only a swarm's doors refuse it (`_swarm_door`)."""
    try:
        return await asyncio.to_thread(scheduler_ops._submission, command, inside_job=shape != "login")
    except Exception:  # noqa: BLE001 - advisory: a lexer surprise, or a command too deep to read, leaves it as it was
        return None


async def _dispatch_counted(
    app: AppCtx, rt: ShapeRuntime, runner: BlockRunner, shape: str, session_id: str, command: str,
    payload: Callable[[], str], *, agent_call: bool, reset: bool = False, submission: Submission | None = None,
    guard: session_shell.Guard | None = None, result_key: str | None = None, env: Any = None,
    stop_key: str | None = None, sync_wait: float | None = None,
) -> ShellOutcome:
    """Submit `payload()` — a dispatch _ready_session counted in `rt.inflight` — wait the bounded sync-wait OFF the
    lock, and hand the count back on EVERY path. A failed submit is a dispatch failure like any other. A command still
    running past the wait comes back as a poll handle (`command` is what the handle records).

    A SENT task stays tracked while it can still report: the endpoint it was sent to is still bound and its shape's
    runner is the one it went out on (`tracked`). That holds even when a stop released the block and dropped the shape
    meanwhile — Executor.shutdown cancels only UNSENT tasks, and the SDK's result watcher still resolves sent ones —
    so the task keeps its handle (poll_task returns it; stop refuses honestly while it runs), but the dropped runtime is
    never rebuilt for it and nothing is noted on it. A teardown or re-bind abandons tasks (`_drop_all_shapes`), and a
    runner swapped for a new endpoint drains them (`_runner_for`); there it is reported, not tracked.

    `agent_call`: the agent's own run_shell / reset_session. If the CLIENT cancels it (Esc in Claude Code →
    notifications/cancelled → `_heartbeat` cancels this coroutine), in the sync-wait or queued for the lock after it,
    its command is not cancelled with it: untracked, a stop would answer a false 'down', a forced canary would queue
    behind it and read as a reap, and a second command could clobber the session. So the count is handed to a poll
    handle marked `client_cancelled` in ONE synchronous step (no await: a cancelled call must not wait for the lock, and
    nothing interleaves without one), and the cancellation propagates. An internal call (the scheduler ops, which run
    in their own login session, `_INTERNAL_SESSION`) that is cancelled is not tracked, as before. `reset`: the dispatch
    is a reset_session (its running notice says so).

    `guard`: the wrong-block guard `payload` carries (session_shell: the block job and this dispatch's nonce). A result
    the guard refused did NOT run: it becomes the reap of the confirmed block (warmth._wrong_block_outcome), here or —
    through the handle, which records the guard — whenever a poll resolves it, a client-cancelled call's command
    included. `env`: the session env's (nonce, activation) the payload carries (block environments), kept on the handle
    the same way — a refusal polled later is still a command that never ran (review S9).

    `sync_wait`: a shorter sync-wait than the runner's (an internal call that must hand back a poll handle within a
    bound of its own: `_stop_cancelled`).

    `stop_key`: the command is a stoppable login-shape command of the agent's (session_shell `wrap(stoppable=True)`,
    with this result key). A client cancel then also STOPS it (`_start_stop`, started in the same synchronous step as
    the handle: the pilot of 2026-12-16 — the cancelled command had held the login worker, and the cancel the agent sent
    next queued behind it until the job it was meant for ended).

    (A cancel BEFORE the submit — still in _ready_session — propagates from there with nothing counted or sent; the
    submit is synchronous, so once anything was sent the future is in hand.)"""
    counted: ShapeRuntime | None = rt  # the in-flight count _ready_session took, until it is handed back
    fut: Any = None  # the SDK future, once sent
    sub = submission  # the scheduler job the command submits by hand, if any (_run_shell finds it before the count)
    # the block it goes out on: its answer is proof of life for that block only — a reap or a rejection during the
    # sync-wait starts another, which it is no news about (warmth._same_block)
    sent_block = rt.block
    driver = sent_block.driver

    def tracked() -> bool:   # (a block with a driver of its own answers whatever became of the runner)
        return (rt.runner is runner or driver is not None) and runner.endpoint_id == app.state.endpoint_id

    try:
        try:
            # submit; wait a bounded time OFF the lock, else hand back a handle
            fut = (runner.submit(payload()) if driver is None else
                   driver.send(payload(), session=session_id, key=result_key, ceiling=runner.walltime))
            # on the record while it runs (#24): a server that restarts mid-command must still see it
            warmth._note_command_sent(app, shape, rt, fut, getattr(runner, "task_client", lambda: None)(),
                                      runner.walltime)
            if driver is not None:   # (and for a later server, whose stop asks the node what it runs)
                fut.record = functools.partial(
                    task_polls.record_interactive, app, fut.task_id, shape=shape, session_id=session_id,
                    result_key=result_key, handle=None, block_row=driver.row)
                fut.record()
            res = await wait_result(fut, runner.timeout if sync_wait is None else min(runner.timeout, sync_wait))
        except concurrent.futures.CancelledError:
            # NOT this call (the client's cancel is asyncio's, handled below): the SDK cancelled the task before
            # sending it — its runner was closed under the call
            out = _never_sent_outcome(app)
        except TimeoutError as exc:
            if fut is None:  # the submit itself timed out: nothing was sent
                out = dispatch.failure_outcome(exc, "warm")
            else:  # still running past the sync-wait -> a poll handle, NOT a kill
                async with app.lock:
                    _hand_back(rt, sent_block)  # the handle takes over as the liveness signal, in the same locked step
                    counted = None
                    if not tracked():
                        return _released_under_outcome(app, None, runner.walltime, own_job=driver is not None)
                    task_id = _register_task(app, shape, session_id, command, fut, runner.walltime, runtime=rt,
                                             reset=reset, submission=sub, guard=guard, env=env, block=sent_block)
                    released = app.shapes.get(shape) is not rt
                    ended = released or not warmth._on_live_block(rt, sent_block)   # (ended while it waited)
                    out = _with_submission_notice(
                        _running_outcome(app, task_id, runner.walltime, reset=reset,
                                         block_state="cold" if ended else "warm",
                                         block_left_s=None if ended else _block_left_s(rt),
                                         from_start=rt.block.scheduler_start is not None,
                                         kills=getattr(runner, "kills_at_ceiling", True)), sub, shape)
                    gid = getattr(fut, "task_id", None)
                    if isinstance(gid, str) and ledger_session.is_task_uuid(gid):
                        out.globus_task_id = gid
                        task_polls.record_interactive(app, gid, shape=shape, session_id=session_id,
                                                      result_key=result_key, handle=task_id,
                                                      block_row=driver.row if driver is not None else None,
                                                      ticket=getattr(fut, "ticket", None))
                    if released:  # released under the call: tracked, but don't revive the shape
                        return _released_under_outcome(app, out, runner.walltime, own_job=driver is not None)
                    if not ended:
                        _note_dispatch(rt, out)  # the worker took our task -> it's alive
                    return out
        except Exception as exc:  # noqa: BLE001 - the submit or the task failed: a structured outcome, never a raise
            if stream_broke(fut) and callable(renew := getattr(runner, "renew", None)):
                renew("the result stream failed on this machine's side", fut)   # its Executor's next send: a new one
            out = dispatch.failure_outcome(exc, "warm")
        else:
            out = dispatch.complete_outcome(res, "warm")
            if driver is not None:
                task_polls.forget_interactive(app, fut.task_id)
        async with app.lock:
            _hand_back(rt, sent_block)
            counted = None
            if fut is not None:  # a future that failed on the client's side alone: the task may live on — evidence
                warmth._keep_lost_command(app, shape, rt, fut, getattr(runner, "task_client", lambda: None)(),
                                          ceiling_s=runner.walltime)
                warmth._note_command_done(app, fut)  # its result is in: off the record
            if guard is not None and (refused := warmth._guard_refusal(out, guard)) is not None:
                # refused on a replacement block: nothing ran, so no submission and no proof of life — the reap
                return warmth._wrong_block_outcome(app, shape, rt, guard, refused, reset=reset)
            out = _with_submission_notice(out, sub, shape)  # the command ran (or may have): its job is spend
            if app.shapes.get(shape) is not rt:  # released under the call: say so, and don't revive the shape
                sent = fut is not None and not fut.cancelled()
                return (_released_under_outcome(app, out, runner.walltime, own_job=driver is not None) if sent
                        else out)
            if warmth._on_live_block(rt, sent_block):
                _note_dispatch(rt, out)
                # a facility block with a steward, its credential due: a rotation rides right behind this answer
                # (stewards.rotate_soon: scheduled, sent only if the block is idle within seconds; else nothing)
                stewards.rotate_soon(app, shape, rt)
            else:
                out.block_state = "cold"  # its block ended while it waited: its answer, but no news about the next
            return out
    except asyncio.CancelledError:
        if counted is not None:  # cancelled before the count was handed back
            _hand_back(rt, sent_block)
            counted = None
            if agent_call and fut is not None and not fut.done() and tracked():  # still running and reachable
                tid = _register_task(app, shape, session_id, command, fut, runner.walltime, client_cancelled=True,
                                     runtime=rt, reset=reset, submission=sub, guard=guard, env=env, block=sent_block)
                if stop_key is not None:
                    _start_stop(app, tid, session_id, stop_key)   # no await: the cancellation propagates at once
                if driver is not None:
                    driver.cancel(fut)   # (nor here)
                    app.tasks[tid].stop = "block"
        raise
    finally:
        if counted is not None:  # an exception escaped before the count was handed back
            _hand_back(counted, sent_block)
        # the session is free for its next command: this one has returned, or is a poll handle that holds it now
        if agent_call:
            app.sessions_waiting.discard(session_id)


def _uncount(app: AppCtx, rt: ShapeRuntime, session_id: str, *, agent_call: bool) -> None:
    """Hand back what `_ready_session` counted for a dispatch that never reached `_dispatch_counted`: something between
    them raised (a ledger write, an env's activation). Left, the session read as still waiting for good, with no task
    to poll, and the shape's in-flight count leaked (review round 2). Nothing awaits between the count and here, so the
    block counted is still the shape's."""
    _hand_back(rt, rt.block)
    if agent_call:
        app.sessions_waiting.discard(session_id)


def _hand_back(rt: ShapeRuntime, block: Block) -> None:
    """Hand back one dispatch's count (`_ready_session`): the runtime's, and the block's it went out on."""
    rt.inflight -= 1
    rt.driven -= block.driver is not None
    block.waiting = max(0, block.waiting - 1)
# A stop's bound, from its send to its verdict: the stop itself takes session_shell.STOP_GRACE_S and a few seconds; the
# rest is for the login shape's free worker to take it (shapes.LOGIN_WORKERS: one more than an agent command needs).
STOP_WAIT_S = 60.0
_STOP_STATES = {"done": "stopped", "queued": "queued", "ended": "ended", "gone": "gone"}


def _start_stop(app: AppCtx, task_id: str, session_id: str, key: str) -> None:
    """Start the stop of the client-cancelled login-shape command `task_id` (`_stop_cancelled`) as a task of its own.
    Synchronous, with no await: a cancelled call starts it on its way out and propagates its cancellation at once. The
    task runs in a detached context (sched_channel.detached_context): no answer is waiting for it, so it rides no SSH
    connection — it goes to the login shape's free worker, or nowhere."""
    handle = app.tasks.get(task_id)
    if handle is None:
        return
    handle.stop = "sending"
    handle.stop_task = app.reconciler.start_or_none(
        "stop of a cancelled command", _stop_cancelled(app, handle, session_id, key), key=task_id,
        context=sched_channel.detached_context())
    if handle.stop_task is None:
        handle.stop = "unsent: the server is closing"


async def _stop_verdict_first(app: AppCtx, task_id: str) -> None:
    """A client-cancelled login-shape command whose stop is still on its way: wait for the stop's verdict before
    anything reads the task. The stop KILLs the command's wrapper as its last step and says its verdict after, so the
    command's result comes back FIRST — and the answer that claims it is the last one to name the task: without the
    verdict it said only "hpc-bridge is stopping it", never what the stop found (a KILLed salloc whose allocation may
    bill, a PARTIAL stop) — review round 1 at 434b7d12, item 1. Bounded by the stop's own bound (it always ends with a
    verdict, "unknown" at worst); a wait cut short (the caller cancelled) leaves the stop running."""
    handle = app.tasks.get(task_id)
    stop = getattr(handle, "stop_task", None)
    if handle is None or handle.stop != "sending" or stop is None or stop.done():
        return
    await asyncio.wait({stop}, timeout=STOP_WAIT_S + 10.0)


async def _stop_cancelled(app: AppCtx, handle: TaskHandle, session_id: str, key: str) -> None:
    """Stop one client-cancelled login-shape command — `session_id`'s command with result key `key`, and nothing else
    (session_shell.stop_command: it kills only the process tree of the wrapper that carries that key, this user's) —
    over the login shape's channel as an internal read (`_Read`, never waiting for the login worker to be idle): it
    never provisions, never brings up a cold login shape, never goes to an endpoint bound since. Its verdict lands on
    the handle (`TaskHandle.stop`), which every later answer naming the task says; the command's own result still
    comes back through its task. A stop that could not be sent, or whose verdict did not come back, says so there:
    never "stopped" without the stop's own word."""
    # the endpoint the command went to (its runner's): the stop goes there, or nowhere (`_Read`: a re-bind since)
    eid = getattr(getattr(handle.runtime, "runner", None), "endpoint_id", None) or app.state.endpoint_id
    if eid is None:
        handle.stop = "unsent: no endpoint is bound"
        return
    try:
        script = session_shell.stop_command(Session(session_id, app.scratch_root), key)
        deadline = time.monotonic() + STOP_WAIT_S
        # its own sync-wait, a third of its bound (the login runner's is 120 s, past the stop's 60 s: review round 3 of
        # #386, item 1): a slow login node hands back a poll handle in time, polled for its verdict within the bound —
        # never lost as "unknown" while it still runs
        out = await asyncio.wait_for(
            _run_shell(app, script, session_id=calls._CONTROL_SESSION, shape="login", read=_Read(eid, False),
                       sync_wait=STOP_WAIT_S / 3), STOP_WAIT_S)
        while out.phase == "running" and out.task_id and (left := deadline - time.monotonic()) > 0:
            out = await asyncio.wait_for(_poll_task(app, out.task_id, wait=min(left, 30.0)), left + 5.0)
    except TimeoutError:
        handle.stop = f"unknown: hpc-bridge's stop did not answer within {STOP_WAIT_S:.0f} s"
        return
    except Exception as exc:  # noqa: BLE001 - a stop is best effort: its failure is said on the handle, never raised
        handle.stop = " ".join(f"unsent: {type(exc).__name__}: {exc}".split())[:240]
        return
    verdict = session_shell.stop_verdict(out.stdout)
    if verdict is None:
        why = " ".join(str(out.notice or f"its channel answered {out.phase}").split())[:200]
        handle.stop = f"{'unsent' if sched_channel._sent_nothing(out) else 'unknown'}: {why}"
        return
    state, rest = verdict
    if state == "gone" and rest.startswith("replaced"):   # its pid is another command line now: an exec, maybe
        handle.stop = "gone: replaced"
    elif state == "done" and "sched-killed" in rest:      # a salloc/srun ignored TERM: its allocation may bill on
        handle.stop = "stopped: sched-killed"
    elif state == "partial":                              # TERM sent, the table unread after: some may still run
        handle.stop = "partial: sched" if "sched-" in rest else "partial"
    else:
        handle.stop = _STOP_STATES.get(state) or f"failed: {rest or 'it said nothing more'}"


# ---- hpc-bridge's own footprint on the login node (the pilot of 2026-12-16, its H9 and product finding 4) ------------
# A read is reused this long (`AppCtx.footprint`) — a read that failed too (a negative entry): a status polled often
# sends one `ps` a minute at most, never one a poll (review round 1 of #386, F1).
FOOTPRINT_REUSE_S = 60.0
# …and bounded by this: one `ps` on the node, sent only while a login worker is free (`_Read.spare`), so it never waits
# behind the agent's commands; past it the answer says "not read just now".
FOOTPRINT_WAIT_S = 4.0
_NOT_READ = ("hpc-bridge's own processes on the login node: not read just now (a read goes out only while a login "
             "worker is free; the next answer may carry it).")
_NOT_READ_LEFT = ("What the stop leaves on the login node: not read (no read during this stop came back; a read before "
                  "it is never said as what it left).")


def _footprint_eligible(app: AppCtx) -> str | None:
    """The endpoint a footprint read is for — one hpc-bridge stood up over SSH whose login shape is up now — else
    None (no read, and nothing said)."""
    eid = app.state.endpoint_id
    rt = app.shapes.get("login")
    if (eid is None or facility_ssh(app).login_exec is None or not facility_caps(app).has_login_channel or rt is None
            or rt.runner is None or rt.runner_stale or rt.block.warm_confirmed_at is None):
        return None
    return eid


def _footprint_held(app: AppCtx, eid: str) -> tuple[bool, LoginFootprint | None]:
    """(a read of `eid` within FOOTPRINT_REUSE_S is held, what it read — None for a read that failed)."""
    held = app.footprint
    if held is not None and held[0] == eid and time.monotonic() - held[1] < FOOTPRINT_REUSE_S:
        return True, cast("LoginFootprint | None", held[2])
    return False, None


async def _login_footprint(app: AppCtx, *, fresh: bool = False, bound: float | None = None
                           ) -> LoginFootprint | None:
    """hpc-bridge's own processes on the login node (hpc_bridge.footprint), from ONE read there — only on an endpoint
    hpc-bridge stood up over SSH whose login shape is up now: the read rides the login shape as an internal read
    (`_Read`: it never brings a cold login shape up, never provisions, never signs in, never goes to another endpoint)
    in hpc-bridge's control session, and only while a login worker is free (`spare`): with both busy it is not sent at
    all. Bounded by `bound`; reused for FOOTPRINT_REUSE_S — a failed read as well, as a negative entry — unless `fresh`
    (a stop's answer reads it again). None when there is no such read: nothing is then said of it, never a guess."""
    eid = _footprint_eligible(app)
    if eid is None:
        return None
    held, fp = _footprint_held(app, eid)
    if held and not fresh:
        return fp
    bound = FOOTPRINT_WAIT_S if bound is None else bound
    got: LoginFootprint | None = None
    if bound >= 0.5:
        try:
            out = await asyncio.wait_for(_run_shell(app, footprint.script(eid), session_id=calls._CONTROL_SESSION,
                                                    shape="login", read=_Read(eid, False, True)), bound)
            got = footprint.parse(getattr(out, "stdout", None))
        except Exception:  # noqa: BLE001 - a footprint is said only as read: a failed or slow read says nothing
            got = None
    if got is None and held and fresh:
        return fp   # a fresh read that did not come back: what was read within the minute stands, as read then
    if app.state.endpoint_id == eid:
        app.footprint = (eid, time.monotonic(), got)   # a failed read held too: no read a poll
    return got


def _footprint_soon(app: AppCtx) -> None:
    """A footprint read for the NEXT answer (status never waits for one): started in the background when nothing is
    held for the bound endpoint and none is on its way; its result (or its failure) is held as any read's."""
    eid = _footprint_eligible(app)
    busy = app.footprint_task is not None and not app.footprint_task.done()
    if eid is None or _footprint_held(app, eid)[0] or busy:
        return
    app.footprint_task = app.reconciler.start_or_none("login footprint read", _login_footprint(app), key=eid,
                                                      context=sched_channel.detached_context())


_AnswerT = TypeVar("_AnswerT", EndpointStatus, ConnectFacilityResult, BatchStatus)
# connect_facility's answers that say nothing of a login node up: no read for them (it would find none, or not yet)
_NO_FOOTPRINT_PHASES = frozenset({"needs_login", "needs_preauth", "needs_facility_details", "proposed_facility_details",
                                  "choose_route", "unsupported", "failed", "provisioning"})


async def _with_footprint(app: AppCtx, out: _AnswerT, *, left: bool = False, fresh: bool = False,
                          wait: bool = True, bound: float | None = None, since: float | None = None) -> _AnswerT:
    """`out` with hpc-bridge's login-node footprint (`_login_footprint`) in its `login_footprint` and one sentence of
    its notice: its own `words`, after "Left on the login node:" on a stop's answer (`left`: what the stop leaves
    there — the endpoint stays for reuse). `wait` False (status): never waits — what is held, else "not read just now"
    and a read started for the next answer (`_footprint_soon`). Where a read was possible but none came back, the
    notice says it was not read (the skill: never a guess). Nothing at all where no read is possible. The words are
    rendered NOW from the read's time ("read 40 s ago": `footprint.said`), and a stop's answer (`left`) counts only a
    read made since `since` (the stop's start, epoch seconds) — never one from before it as what it left (review round
    2 of #386, C4)."""
    eid = _footprint_eligible(app)
    if eid is None:
        return out
    if left and since is None:
        since = time.time()   # a stop's answer: only a read made during this call is what it left
    if wait:
        fp = await _login_footprint(app, fresh=fresh, bound=bound)
    else:
        fp = _footprint_held(app, eid)[1]
        if fp is None:
            _footprint_soon(app)
    # read before this stop: not what it left (`read_at` keeps whole seconds: a second's slack)
    if fp is not None and left and since is not None and (footprint.ago(fp.read_at) or 0.0) > time.time() - since + 1.0:
        fp = None
    if fp is None:
        miss = _NOT_READ_LEFT if left else _NOT_READ   # ("hpc-bridge" stays lower-case, a sentence's start too)
        out.notice = f"{out.notice} {miss}" if out.notice else miss
        return out
    fp = footprint.said(fp)
    out.login_footprint = fp
    words = f"Left on the login node: {fp.words}." if left else f"{fp.words}."
    if words.startswith("no "):
        words = "N" + words[1:]
    out.notice = f"{out.notice} {words}" if out.notice else words
    return out


@calls._fills_spend
async def _run_shell(
    app: AppCtx, command: str, session_id: str = "default", shape: str = DEFAULT_SHAPE, *, agent_call: bool = False,
    confirm_spend: bool = False, agent: Agent = IMPLICIT, read: _Read | None = None, sync_wait: float | None = None,
) -> ShellOutcome:
    """`agent_call`: the agent's own command (the run_shell tool) — a client cancel keeps it tracked, and the internal
    session is off limits. Internal callers (the scheduler ops on the login shape) leave it False.

    `confirm_spend` (batch phase 2a, D2): the user's yes to a hand sbatch / qsub that this session's open envelope
    gated — it then runs as it is, and the jobs that appear while it runs are adopted (`sched_jobs.reconcile_hand`).
    It never confirms a
    block (ensure_endpoint_up does).

    `read` (an internal read, `_login_reader`): never provisions — see `_not_up_for_read`."""
    if agent_call and session_id.startswith(calls._RESERVED_SESSION_PREFIX):
        return _reserved_session_outcome(session_id)
    # Before the dispatch is counted: once it is, nothing may await before its submit (a stop queued behind it must
    # find the command sent), and a cancel here propagates with nothing counted or sent.
    sub = await _detect_submission(command, shape)
    gate = sched_jobs.gate_envelope(app, sub) if agent_call else None
    if gate is not None and not confirm_spend:
        return sched_jobs.gated_outcome(app, gate, sub)  # type: ignore[arg-type]
    if gate is not None:
        return calls._said_landed(app, await _run_held(app, command, session_id, shape, gate, agent=agent))
    # block environments: the session's env, for the agent's own commands only (never hpc-bridge's internal session).
    # One still being built on the login node runs nothing yet — answered before anything is counted or sent.
    use = envs.for_command(app) if agent_call else envs.ForCommand()
    if use.building or use.failed is not None:
        return _env_outcome(app, shape, use)
    ready = await _ready_session(app, shape, session_id, agent, agent_call=agent_call, read=read)
    if isinstance(ready, ShellOutcome):
        # its session was never readied: nothing handed to a worker (sched_channel._sent_nothing)
        ready._sent_nothing = True
        return calls._said_landed(app, ready) if agent_call else ready
    runner, session, rt, guard = ready
    try:
        # an agent's command also leaves its rc and output tail in the session dir (poll_task by Globus task id
        # outlives the service's 30-minute window and a restart that lost the handle: batch phase 1)
        key = secrets.token_hex(8) if agent_call else None
        nonce = secrets.token_hex(8)
        env_sh = envs.activation_sh(use.act, nonce) if use.act is not None else None
        shared = live_work.shared_worker_note(app, rt) if agent_call and shape == DEFAULT_SHAPE else None
        # a billed shape's ceiling kills the command (runner._under_ceiling): the session dir says by when it is over
        kill_after = runner.walltime if getattr(runner, "kills_at_ceiling", False) else None
        # an agent's login-node command stops with its call (Esc): it can be found and stopped by its key alone
        stop_key = key if agent_call and shape == "login" else None
    except BaseException:
        _uncount(app, rt, session_id, agent_call=agent_call)
        raise
    out = await _dispatch_counted(app, rt, runner, shape, session_id, command,
                                  lambda: session_shell.wrap(command, session, guard=guard, result_key=key,
                                                             env_sh=env_sh, kill_after_s=kill_after,
                                                             stoppable=stop_key is not None),
                                  agent_call=agent_call, submission=sub, guard=guard, result_key=key,
                                  env=(nonce, use.act) if use.act is not None else None, stop_key=stop_key,
                                  sync_wait=sync_wait)
    if use.act is not None and (ref := envs.refusal(out.exit_code, out.stderr_snippet, nonce)) is not None:
        out.phase, out.notice = envs.refused(app, ref, use.act, out.stderr_snippet or "")
    if agent_call and (note := envs.take_note(app)):   # a pending env built (or not) since the last answer: said once
        out.notice = f"{out.notice} {note}" if out.notice else note
    if agent_call:
        out.env_failed = envs.take_failed(app)   # …and a failed one in its own field too (review G1)
    if shared:
        out.notice = f"{out.notice} {shared}" if out.notice else shared
    return calls._said_landed(app, out) if agent_call else out


def _env_outcome(app: AppCtx, shape: str, use: envs.ForCommand) -> ShellOutcome:
    """run_shell's answer when the session's env cannot take a command now (nothing ran, nothing was counted): still
    being rebuilt on the login node (`env_building`), or its rebuild failed (`failed`, in the words of what failed:
    the installer, or the runner — review U9)."""
    rt = app.shapes.get(shape)
    warm = rt is not None and rt.block.warm_confirmed_at is not None
    if use.building:
        return ShellOutcome(phase="env_building", block_state="warm" if warm else "cold",
                            notice=envs.building_words(use.info))
    key = use.info.key if use.info is not None else "?"
    return ShellOutcome(phase="failed", block_state="warm" if warm else "cold",
                        notice=(f"Nothing ran: the session's env {key} is not there — {use.failed} Ask for it again "
                                "with ensure_endpoint_up(env=…), choose another, or none with env={}."))


async def _run_held(app: AppCtx, command: str, session_id: str, shape: str, envelope: dict, *,
                    agent: Agent = IMPLICIT) -> ShellOutcome:
    """D2 after the user's yes (round 3, the user's decision): the hand submit runs UNMODIFIED, inside one remote shell
    that lists the user's jobs immediately before it and — into the session dir — immediately after it ends
    (`sched_jobs.hand_command`); its `hand` ledger row is written in the same locked step as the dispatch's count, with
    no await between (`sched_jobs.open_hand`). Whatever the outcome, the jobs that appeared are adopted after the fact
    (`sched_jobs.finish_hand`) — or, for a command still running, by the next call once it ends; never cancelled by
    hpc-bridge on its own. With nothing submitted, #176's advisory is kept."""
    ready = await _ready_session(app, shape, session_id, agent, agent_call=True)
    if isinstance(ready, ShellOutcome):
        return ready
    runner, session, rt, guard = ready
    try:
        hand = sched_jobs.open_hand(app, envelope, session)   # sync: nothing awaits between the count and the submit
        key = secrets.token_hex(8)
        held = sched_jobs.hand_command(app, hand, command)
        kill_after = runner.walltime if getattr(runner, "kills_at_ceiling", False) else None
    except BaseException:
        _uncount(app, rt, session_id, agent_call=True)
        raise
    out = await _dispatch_counted(app, rt, runner, shape, session_id, command,
                                  lambda: session_shell.wrap(held, session, guard=guard, result_key=key,
                                                             kill_after_s=kill_after),
                                  agent_call=True, submission=None, guard=guard, result_key=key)
    out, found = await sched_jobs.finish_hand(app, hand, out)
    if not found:
        sub = await _detect_submission(command, shape)
        out = _with_submission_notice(out, sub, shape)
    return out


@calls._fills_spend
async def _reset_session(
    app: AppCtx, session_id: str = "default", shape: str = DEFAULT_SHAPE, *, agent_call: bool = False,
    agent: Agent = IMPLICIT,
) -> ShellOutcome:
    if agent_call and session_id.startswith(calls._RESERVED_SESSION_PREFIX):
        return _reserved_session_outcome(session_id)
    ready = await _ready_session(app, shape, session_id, agent, agent_call=agent_call)
    if isinstance(ready, ShellOutcome):
        return calls._said_landed(app, ready) if agent_call else ready
    runner, session, rt, guard = ready
    # A reset is a task like any other: queued behind work on the worker it can outlive the sync-wait (a poll handle)
    # or be cancelled mid-wait (tracked) — untracked, it would keep the endpoint asking for a block after a stop. It is
    # guarded like a command: on a replacement block it would be work there unasked, and a reset that "succeeded" there
    # would refresh the trust window and hide the replacement from the next check.
    out = await _dispatch_counted(app, rt, runner, shape, session_id, "reset_session",
                                  lambda: session_shell.reset_command(session, guard=guard),
                                  agent_call=agent_call, reset=True, guard=guard)
    return calls._said_landed(app, out) if agent_call else out


@calls._fills_spend
async def _poll_task(app: AppCtx, task_id: str, wait: float = 0.0,
                     collect: task_polls.Collect | None = None) -> ShellOutcome:
    """Retrieve a running task's result (or report it still running). Optionally block up to `wait`
    seconds for it OFF the lock, then re-check under the lock. `collect`: what brings a batch's own row in, for a
    batch row's Globus task id (`task_polls.poll_uuid`).

    A pending future is only 'running' if something can still resolve it. If the endpoint behind the
    task is offline/gone (torn down by us or by someone else, a facility outage), the future never
    resolves and an agent would poll forever — seen live 2026-08-19: 25 polls over 20 minutes after
    another process deleted the endpoint. So a pending task on a dead endpoint is reported as a
    terminal `failed` (orphaned) and its handle dropped. One still pending past its ceiling (counted from its
    submit) is still `running` — it may be queued behind another task or a relaunching block, or lost — and the
    notice says so and what, for its shape, can abandon it. A client-cancelled login-shape command whose stop is still
    on its way is read only once the stop has its verdict (within the stop's own bound: `_stop_verdict_first`)."""
    wait = max(0.0, min(wait, 600.0))  # a bounded courtesy wait; never an unbounded tool hang
    if task_id not in app.tasks and ledger_session.is_task_uuid(task_id):
        # a Globus task id: the live handle that carries it, else a batch row or an interactive task in the ledger —
        # which a new server answers too (batch phase 1)
        handle_id = next((tid for tid, h in app.tasks.items() if getattr(h.future, "task_id", None) == task_id), None)
        if handle_id is None:
            async with app.lock:
                found = _earlier_command(app, task_id)
            if isinstance(found, ShellOutcome):
                return found
            handle_id = found
        if handle_id is not None:
            task_id = handle_id
        elif (by_uuid := await task_polls.poll_uuid(app, task_id, collect)) is not None:
            return by_uuid
    # a stop of its command still on its way (a client-cancelled login-shape call): its verdict first, so whichever
    # answer claims the result says what the stop did
    await _stop_verdict_first(app, task_id)
    async with app.lock:
        resolved = _resolve_task(app, task_id)
        if resolved is not None:
            return resolved
        handle = app.tasks[task_id]  # resolved is None => the still-running handle is present
        ceiling_s, cancelled, reset = handle.ceiling_s, handle.client_cancelled, handle.reset
    # A poll_task call cancelled anywhere below drops nothing: the handle is only ever popped once the task resolved
    # (or its endpoint is gone), and a cancellation propagates past every await here.
    if wait > 0:
        # in slices, each on the handle's CURRENT future: another call may settle it from a look meanwhile, into a
        # future of our own (warmth._settle_handle) — the SDK's it captured would never resolve (review round 4)
        until = time.monotonic() + wait
        while (left := until - time.monotonic()) > 0:
            cur = app.tasks.get(task_id)
            if cur is None or cur.future.done():
                break
            try:
                await wait_result(cur.future, min(left, 1.0))
            except Exception:  # noqa: BLE001 - the re-resolve reads the true state (done / failed / cancelled)
                pass
        async with app.lock:
            resolved = _resolve_task(app, task_id)
            if resolved is not None:
                return resolved
            still = app.tasks.get(task_id)  # re-read: a rebuild may have re-registered the task
            if still is not None:
                ceiling_s = still.ceiling_s
    # Its result may be at the service though the result stream never brought it (a laptop asleep, a dropped
    # connection): one look by its task id (at most every runner.LOOK_EVERY_S), off the lock
    if (looked := await _look_up_task(app, task_id)) is not None:
        return looked
    # Still pending: can anything resolve it? (web call — off the lock; then claim under the lock)
    # (a block with a driver of its own answers without the endpoint, and says itself when a command is lost)
    if (handle.block is None or handle.block.driver is None) and await _endpoint_gone(app):
        async with app.lock:
            resolved = _resolve_task(app, task_id)  # it may have raced to done in the meantime
            if resolved is not None:
                return resolved
            orphan = app.tasks.pop(task_id, None)
            if orphan is not None:
                rt = app.shapes.get(orphan.shape)
                if rt is not None and (orphan.runtime is None or orphan.runtime is rt):
                    # its endpoint is gone: the block's clock stops with the verdict — but D9's, which one status read
                    # never stops (review round 3, N5: after a reap the earlier block's task shares the runtime)
                    warmth._bank_unless_behind(app, orphan.shape, rt)
                return _orphaned_outcome(app, task_id)
    still = app.tasks.get(task_id)
    # its block was released under it (its runtime is no longer the shape's) or ended since it was sent (a reap, a
    # rejection, a switch: another `Block`): what it runs on reads cold, as in the call's own result
    current = app.shapes.get(handle.shape)
    if handle.block is not None and (over := handle.block.over()) is not None:
        return _looking_for_result_outcome(task_id, over.why)
    block: Literal["warm", "cold"] = "warm" if warmth._same_block(current, handle.block) else "cold"
    if still is not None and warmth._past_ceiling(still):
        return _past_ceiling_outcome(app, task_id, ceiling_s, shape=still.shape, session_id=still.session_id,
                                     facility_mep=facility_caps(app).facility_endpoint, block_state=block,
                                     lost_in=still.ceiling_s + warmth._LOST_TASK_GRACE_S
                                     - (time.monotonic() - still.submitted_at),
                                     own_job=handle.block is not None and handle.block.driver is not None)
    return _running_outcome(app, task_id, ceiling_s, client_cancelled=cancelled, reset=reset, block_state=block,
                            block_left_s=_block_left_s(current) if block == "warm" else None,
                            from_start=current is not None and current.block.scheduler_start is not None,
                            kills=handle.shape != "login", stop=handle.stop if still is None else still.stop)


def _earlier_command(app: AppCtx, task_id: str) -> str | ShellOutcome | None:
    """A poll handle for a command an earlier server sent to a block with a driver of its own, by the task id its answer
    carried: looked for again where it ran (`counterpart_driver.earlier_command`). An answer, where this session has to
    connect first. None: it is not one. Under the caller's app.lock."""
    found = counterpart_driver.earlier_command(app, task_id)
    if found is None:
        return None
    if isinstance(found, str):
        return ShellOutcome(phase="running", block_state="cold", task_id=task_id, notice=found)
    t, driver, sent = found
    rt = app.shapes.get(str(t["shape"]))
    block = rt.block if rt is not None and rt.block.driver is driver else Block(driver=driver)
    return _register_task(app, str(t["shape"]), str(t["session_id"]), "", sent,
                          _task_ceiling_s(rt.user_endpoint_config if rt is not None else {}), runtime=rt, block=block)


async def _look_up_task(app: AppCtx, task_id: str) -> ShellOutcome | None:
    """A poll handle's task looked up at the web service by its task id (the runner's `look_up`: a read, never a
    send) — for a result the Executor's result stream did not bring. Its outcome when the service holds one (a success
    or a failure), settled into the handle as a future of our own, dated by when it ended (warmth._settle_handle) and
    said as read from the service; None while the service has it pending, when it was looked up within
    runner.LOOK_EVERY_S, or when it cannot be read. A future the SDK failed on the client's side alone is not looked up
    here: it resolves as a lost command, as before (warmth._keep_lost_command)."""
    handle = app.tasks.get(task_id)
    rt = getattr(handle, "runtime", None) if handle is not None else None
    runner = getattr(rt, "runner", None) or getattr(app.shapes.get(handle.shape) if handle else None, "runner", None)
    look_up = getattr(runner, "look_up", None)
    if handle is None or not callable(look_up) or handle.future.done():
        return None
    sdk_future = handle.future
    look = await look_up(sdk_future)
    if look is None or look.state not in ("success", "failed"):
        return None
    async with app.lock:
        if app.tasks.get(task_id) is not handle:
            return None   # another poll claimed it meanwhile: this one reads as it would have
        if handle.future is sdk_future:
            warmth._settle_handle(app, handle, look)
        # (else another call settled it meanwhile: its own future carries the verdict — review round 4)
        out = warmth._resolve_task(app, task_id)
    if out is not None:
        note = ("its result was read from Globus Compute by its task id: the result stream to this server had not "
                "delivered it (hpc-bridge opened a new one for what comes next)")
        out.notice = f"{out.notice} ({note})" if out.notice else f"{note[:1].upper()}{note[1:]}."
    return out
