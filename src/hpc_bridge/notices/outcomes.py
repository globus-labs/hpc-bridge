"""The ShellOutcome factories run_shell, poll_task and reset_session answer with when a command did not simply run and
return: a cold or failed block, spend not confirmed or no account, a session that is busy or reserved, a task still
running or past its ceiling, released under the call, never sent or orphaned, an error — and the note a command that
started a scheduler job by hand gets."""
from __future__ import annotations

from ..config import SYNC_WAIT_S
from ..context import AppCtx, ShapeRuntime
from ..lifecycle import BlockState
from ..models import ShellOutcome, Submission
from ..runner import HANDLES_UNREAD, CanaryResult, _no_account_failure, _submit_rejected
from ..scheduler_ops import _submission_refused
from ..terms import block_terms
from .block import (
    _dispatch_error_suffix,
    _held_off_notice,
    _login_expired_notice,
    _no_account_notice,
    _rejected_notice,
    _submit_rejected_notice,
)
from .connect import _no_facility_notice
from .phrases import BUSY_IN_CALL_HEAD, BUSY_INTERNAL_HEAD, _hpc_bridge_error, _scheduler_cmds
from .spend import _needs_account_notice, _needs_confirmation_notice


def _cold_outcome(block: BlockState, canary: CanaryResult | None = None, *, app: AppCtx | None = None,
                  rt: ShapeRuntime | None = None) -> ShellOutcome:
    """run_shell's answer when the shape is not warm: a terminal failure its last check carried, else the cold start.
    `app`/`rt`: the shape's endpoint and runtime, which a REJECTED answer names the terms and the log of (server
    `_ready_session` passes them)."""
    if canary is not None and canary.login_expired:  # nothing can be sent: not a cold start to wait out
        return ShellOutcome(phase="failed", block_state=block, notice=_login_expired_notice(canary.error))
    if canary is not None and _no_account_failure(canary.error):
        from ..login import globus_identity_label

        return ShellOutcome(phase="failed", block_state=block,
                            notice=_no_account_notice(None, canary.error, globus_identity_label(fetch=False)))
    if canary is not None and _submit_rejected(canary.error):
        notice = (_rejected_notice(app, rt, canary) if app is not None and rt is not None else
                  _submit_rejected_notice(canary.error, submit=canary.submit, whole=canary.block_error))
        return ShellOutcome(phase="failed", block_state=block, notice="scheduler compute shape: " + notice)
    if canary is not None and canary.error == HANDLES_UNREAD:   # held off after a sleep: nothing is allocating
        return ShellOutcome(phase="cold_start", block_state=block, est_wait_s=60, notice=_held_off_notice())
    return ShellOutcome(
        phase="cold_start",
        block_state=block,
        est_wait_s=60,
        notice="allocating nodes…" + _dispatch_error_suffix(canary),
    )


def _needs_account_outcome(app: AppCtx, rt: ShapeRuntime) -> ShellOutcome:
    """A billed shape on an account-required facility with no account: the command is NOT dispatched and no block
    is started. Its `block` and notice name the terms, as ensure_endpoint_up's do."""
    terms = block_terms(app, rt)
    return ShellOutcome(
        phase="needs_account",
        block_state="cold",
        block=terms,
        notice=_needs_account_notice(app, terms),
    )


def _needs_confirmation_outcome(app: AppCtx, rt: ShapeRuntime, agent_id: str | None = None, *,
                                notice: str | None = None) -> ShellOutcome:
    """A billed shape whose spend wasn't acknowledged: the command is NOT dispatched and no
    block is started by it. The agent must run the budget gate and confirm via ensure_endpoint_up.
    After a reap found by a check, that check may already be bringing a block up — say so in block_state. Its `block`
    and the head of its notice name the terms, in the words ensure_endpoint_up's use. `agent_id`: the conversation asked
    (`Agent.consent`; default: the call's). `notice`: the question, where the caller has its own."""
    terms = block_terms(app, rt)
    return ShellOutcome(
        phase="needs_confirmation",
        block_state="provisioning" if rt.reap.kicked else "cold",
        block=terms,
        notice=notice or _needs_confirmation_notice(app, rt, terms, said="Spend not confirmed, so nothing ran. ",
                                                    agent_id=agent_id),
    )

# A task whose call the client cancelled: the agent never saw its id, so a notice naming one says where it came from.
_CLIENT_CANCELLED = "the command of a call the client cancelled — cancelling a call does not stop its command"
_CANCELLED_HEAD = "the command of a call the client cancelled"


def cancelled_words(stop: str | None) -> str:
    """Where a client-cancelled task came from, and what became of it: on a Parsl block it runs on (`stop` None:
    cancelling a call does not stop its command); on a block that is a job of hpc-bridge's own it is ended ("block");
    on the login shape hpc-bridge stops it (`TaskHandle.stop`, the pilot of 2026-12-16), said as far as its stop has
    told."""
    if stop is None:
        return _CLIENT_CANCELLED
    if stop == "block":
        return (f"{_CANCELLED_HEAD} — hpc-bridge ends it on its node with the call (TERM, then KILL for what ignores "
                "it); the block stays up")
    if stop == "sending":
        return f"{_CANCELLED_HEAD} — a login-node command stops with its call: hpc-bridge is stopping it"
    if stop == "stopped":
        return f"{_CANCELLED_HEAD} — hpc-bridge stopped it (TERM, then KILL for what ignored it)"
    if stop == "stopped: sched-killed":
        return (f"{_CANCELLED_HEAD} — hpc-bridge stopped it, but a scheduler client it ran (salloc or srun) ignored "
                "TERM and was KILLed: an allocation it held may bill until the scheduler notices — check the queue "
                "(squeue -u $USER) and cancel what is left")
    if stop in ("partial", "partial: sched"):
        return (f"{_CANCELLED_HEAD} — hpc-bridge ended its shell and sent what it started TERM, but could not make "
                "sure all of it ended, so some of it may still be running"
                + (" — and it ran a scheduler client (salloc or srun): an allocation it held may bill until the "
                   "scheduler notices, so check the queue (squeue -u $USER) and cancel what is left"
                   if stop == "partial: sched" else ""))
    if stop == "queued":
        return (f"{_CANCELLED_HEAD} — it had not started yet: hpc-bridge marked it to end at once, running nothing, "
                "when it does")
    if stop == "ended":
        return f"{_CANCELLED_HEAD} — it had already ended when hpc-bridge's stop reached it"
    if stop in ("gone", "gone: replaced"):
        return (f"{_CANCELLED_HEAD} — the command's marked process is gone; if it replaced itself (exec) it may still "
                "be running" + (" (that pid now runs another command line, which hpc-bridge never kills: it cannot "
                                "prove it is the command's)" if stop == "gone: replaced" else ""))
    why = stop.split(":", 1)[1].strip() if ":" in stop else stop
    return f"{_CANCELLED_HEAD} — hpc-bridge could not stop it ({why}), so it may still be running"


def _busy_session_outcome(task_id: str | None, shape: str, session_id: str, *, client_cancelled: bool = False,
                          internal: bool = False, stop: str | None = None) -> ShellOutcome:
    """The refusal of a second command on a session whose first still runs: a poll handle (`task_id`), or a call still
    inside its sync-wait (None: it has no task id yet — parallel tool calls on one session)."""
    if task_id is None:
        return ShellOutcome(
            phase="failed", block_state="warm", exit_code=None,
            notice=(f"{BUSY_IN_CALL_HEAD}{session_id!r} on shape {shape!r} is running a command from another "
                    "call that is still waiting for its result. Let that call return (it hands back its result, or a "
                    "task_id to poll_task), or run in a different session_id. Two commands can't share one session's "
                    "cwd/env at once."),
        )
    if internal:  # hpc-bridge's own login session: nothing the agent chose or can poll its way around
        return ShellOutcome(
            phase="failed", block_state="warm", exit_code=None,
            notice=(f"{BUSY_INTERNAL_HEAD}: an earlier scheduler command of hpc-bridge's own "
                    f"(task_id={task_id!r}) is still running in its login session. Try again in a little while."),
        )
    origin = f": {cancelled_words(stop)}" if client_cancelled else ""
    return ShellOutcome(
        phase="failed",
        block_state="warm",
        exit_code=None,
        notice=(f"session {session_id!r} on shape {shape!r} still has a task running "
                f"(task_id={task_id!r}{origin}); poll_task it, or run in a different session_id. Two commands "
                "can't share one session's cwd/env at once."),
    )

def _reserved_session_outcome(session_id: str) -> ShellOutcome:
    return ShellOutcome(
        phase="failed", block_state="cold", exit_code=None,
        notice=(f"session_id {session_id!r} is reserved for hpc-bridge's own scheduler commands (it would make them "
                "wait on yours): use another session_id. Nothing was run."),
    )

def _running_outcome(app: AppCtx, task_id: str, ceiling_s: float, *, client_cancelled: bool = False,
                     reset: bool = False, block_state: BlockState = "warm",
                     block_left_s: float | None = None, kills: bool = True,
                     from_start: bool = False, stop: str | None = None,
                     asked_wait_s: float | None = None) -> ShellOutcome:
    """`block_state`: "cold" once the block it went to was released under it (the shape is gone). `block_left_s`: what
    is left of the block's walltime (`_block_left_s`), when its start is known — a task never outlives its block —
    counted from its job's start as the scheduler reports it (`from_start`: `Block.scheduler_start`), else from its
    first answer.
    `kills`: a billed shape's ceiling kills the task (runner._under_ceiling); the free login shape's only stops the
    worker waiting for it. `asked_wait_s`: the shorter wait its call asked for (run_shell's `wait_s`)."""
    state = "the reset is still queued or running" if reset else "still running"
    if client_cancelled and stop is not None:   # a login-node command hpc-bridge stops with its call
        return ShellOutcome(
            phase="running", block_state=block_state, task_id=task_id,
            notice=f"{state} ({cancelled_words(stop)}). Poll for its result with poll_task({task_id!r}).",
        )
    why = (f"({cancelled_words(stop)})" if client_cancelled else f"past the ~{int(SYNC_WAIT_S)}s sync-wait"
           if asked_wait_s is None else f"past the {asked_wait_s:g} s its call waited")
    if not kills:
        runs = (f"On the free login shape it is not killed at a ceiling: past ~{int(ceiling_s)}s the worker stops "
                "waiting for it and answers exit 124, while the command itself runs on to its end")
    elif block_left_s is not None and block_left_s < ceiling_s:
        counted = ("counted from its job's start, as the scheduler reports it" if from_start else
                   "counted from the block's first answer, so it may end a little sooner")
        runs = (f"It runs until the block's walltime ends, about ~{int(block_left_s)}s from now ({counted}), then is "
                "killed with the block")
    else:
        runs = (f"It runs up to ~{int(ceiling_s)}s (about the block walltime) then is killed (exit 124, or 137 if it "
                "ignored the TERM)")
    tail = ("The session stays busy until it ends." if reset else
            f"{runs}; for anything longer, "
            "checkpoint and resume across blocks, or submit a batch job (billed to the allocation like a block, so "
            "only with the user's spend confirmation)."
            + (" The block stays warm while it runs." if block_state == "warm" else ""))
    return ShellOutcome(
        phase="running", block_state=block_state, task_id=task_id,
        notice=f"{state} {why} — it was NOT cut. Poll for its result with poll_task({task_id!r}). {tail}",
    )

def _past_ceiling_outcome(app: AppCtx, task_id: str, ceiling_s: float, *, shape: str, session_id: str,
                          facility_mep: bool, lost_in: float, block_state: BlockState = "warm",
                          own_job: bool = False) -> ShellOutcome:
    """A task still pending past its ceiling, counted from its submit. Its ceiling runs from when it STARTS, so it may
    only be queued (behind another task, or a relaunching block) — or lost. Still `running`: keep polling, or abandon
    it, which depends on what it holds. A free login-shape task does not hold the stop, only its session and the login
    worker. A compute task holds the SSH stop (teardown abandons it). On a facility endpoint, `lost_in` seconds on, a
    compute task is presumed lost and no longer holds stop or the detach (warmth._overdue). `own_job`: its block is a
    scheduler job of hpc-bridge's own, whose node ends a command at the ceiling."""
    if own_job:
        held = (f"stop_endpoint waits for it for another ~{int(lost_in)}s" if lost_in > 0 else
                "stop_endpoint no longer waits for it")
        return ShellOutcome(
            phase="running", block_state=block_state, task_id=task_id,
            notice=(f"task {task_id!r} has no result past its ~{int(ceiling_s)}s ceiling. The node ends a command "
                    "there, so its answer is late: hpc-bridge asks the node for it again, and once the block's job "
                    f"has ended it reads what the command left. Keep polling; {held}."),
        )
    if shape != "compute":
        abandon = (f"On the free {shape} shape it does not hold stop_endpoint, but it holds its session "
                   f"({session_id!r}) and, while it runs or waits, the {shape} worker: the next {shape} command (and "
                   "a stop's cancel) may queue behind it. To leave it, stop polling and run the next command in "
                   "another session_id")
    elif not facility_mep:
        abandon = ("To abandon it, teardown_endpoint (stop_endpoint refuses while it is outstanding: releasing the "
                   "block would not end it)")
    elif lost_in > 0:
        abandon = (f"Nothing here can cancel it; if no result arrives within ~{int(lost_in)}s it is presumed lost, and "
                   "stop_endpoint / teardown_endpoint then abandon it")
    else:
        abandon = ("It is now presumed lost: stop_endpoint / teardown_endpoint no longer wait for it and would abandon "
                   "it (its result is then no longer retrievable here)")
    return ShellOutcome(
        phase="running", block_state=block_state, task_id=task_id,
        notice=(f"task {task_id!r} has no result past its ~{int(ceiling_s)}s ceiling — queued behind another task or a "
                "relaunching block, or lost (the ceiling counts from when it starts). Keep polling: a relaunching "
                f"block still reads running. {abandon}."),
    )

def _looking_for_result_outcome(task_id: str, why: str) -> ShellOutcome:
    """A command whose block's job has ended (`why`) before its answer came: what it left at the facility is looked for,
    and until a look has worked it is not said lost."""
    return ShellOutcome(
        phase="running", block_state="cold", task_id=task_id,
        notice=(f"the block task {task_id!r} ran on has ended: {why}. Nothing of the command runs or bills any more. "
                "hpc-bridge is looking for the result it may have left at the facility: poll_task it again."),
    )

def _released_under_outcome(app: AppCtx, out: ShellOutcome | None, ceiling_s: float, *,
                            own_job: bool = False) -> ShellOutcome:
    """The call's block was released while it waited — by a teardown (its release step) or a re-bind; a stop looks
    under the lock first and refuses. Nothing is noted on the dropped shape (rebuilding it would revive an unconfirmed
    runtime), and the block it went to reads "cold". `out` is what the dispatch got: a result (it stays a real result,
    on a block now gone), a `running` handle for a sent task still tracked (its endpoint is bound again or still), or
    None for a command still running that nothing here can track (its endpoint is no longer the bound one). `own_job`:
    the block was a scheduler job of hpc-bridge's own, which nothing relaunches."""
    if out is None and own_job:
        return ShellOutcome(
            phase="failed", block_state="cold", exit_code=None,
            notice=("this command was still running when the endpoint it was sent to stopped being the bound one "
                    "(teardown_endpoint or connect_facility ran while the call waited), so its result can no longer "
                    "be retrieved here (no task_id was kept). A teardown ends the block's job, and the command with "
                    "it; after a re-connect elsewhere it runs on until it ends, reaches its "
                    f"~{int(ceiling_s)}s ceiling, or the job ends. Tell the user; do not assume spend has stopped."),
        )
    if out is None:
        return ShellOutcome(
            phase="failed", block_state="cold", exit_code=None,
            notice=("this command was still running when the endpoint it was sent to stopped being the bound one "
                    "(teardown_endpoint or connect_facility ran while the call waited), so its result can no longer "
                    "be retrieved here (no task_id was kept). If that endpoint is still up it may still run the "
                    f"command — relaunching a block to do so (spend) — until it ends or reaches its ~{int(ceiling_s)}s "
                    "ceiling. Tell the user; do not assume spend has stopped."),
        )
    out.block_state = "cold"
    if out.phase == "running" and own_job:
        note = ("its block was let go of while this call waited, by a teardown or a re-connect to the same endpoint; "
                "the command stays tracked until it ends or a teardown abandons it")
    elif out.phase == "running":
        note = ("its block was released while this call waited, by a teardown or a re-connect to the same endpoint; "
                "the command had already been sent, so it stays tracked until it ends or a teardown abandons it, and "
                "the endpoint may relaunch a block to run it meanwhile, which bills")
    else:
        by = "a stop, a teardown or a re-connect" if own_job else "a teardown or re-connect"
        note = (f"its block was released while this call waited, by {by}: the next command starts on a new block (a "
                "billed one asks for spend again)")
    out.notice = f"{out.notice} ({note})" if out.notice else f"{note}."
    return out

def _never_sent_outcome(app: AppCtx) -> ShellOutcome:
    """The SDK cancelled the task before sending it: its runner was closed under the call. Nothing ran — marked so
    (`_sent_nothing`: positive evidence nothing was sent, sched_channel._sent_nothing; the follow-up PR's review
    round 6)."""
    out = ShellOutcome(
        phase="failed", block_state="cold", exit_code=None,
        notice=("this command never reached the endpoint: its runner was closed while the call waited (a teardown or "
                "re-connect ran meanwhile, or the runner was rebuilt for a new endpoint) — nothing ran. Run it again "
                "if it is still wanted."),
    )
    out._sent_nothing = True
    return out

def _scheduler_submit_notice(sub: Submission, *, inside_block: bool, phase: str, exit_code: int | None,
                             stdout: str = "") -> str:
    """What a command that started a scheduler job BY HAND (sbatch/qsub/salloc, or srun outside a block) did to the
    user's allocation, worded for what the result can actually show: sbatch/qsub refused (only when the scheduler's
    own answer is the line's exit code and no job receipt was printed), submitted, possibly submitted (a non-zero exit
    of a longer line), or still running; srun/salloc, which wait for their job, still running or over. The spend floor
    never saw it — the login shape is free, and from inside a block it is a new job beside the block. Advisory, never a
    refusal: the user may have asked for exactly this job."""
    command = sub.command
    where = "from inside the compute block (a new job beside this block)" if inside_block else "from the login node"
    confirm = "Like a block, it needs the user's spend confirmation first (allocation, partition, size, walltime)"
    end, _check, listing = _scheduler_cmds("pbs" if command == "qsub" else "slurm")
    queued, cancel = listing.format(user="$USER"), end.format(job="<jobid>")
    untracked = ("hpc-bridge neither tracks nor stops it (session_spend does not count it; stop_endpoint does not "
                 "cancel it)")
    if command in ("sbatch", "qsub"):
        if phase == "complete" and _submission_refused(sub, exit_code, stdout):
            return (f"`{command}` here exited {exit_code} with no job id in its output, so the scheduler refused the "
                    "job: none was created and nothing is billed. A batch job bills the user's allocation like a "
                    "compute block — confirm that spend with the user (allocation, partition, size, walltime) before "
                    "submitting again.")
        if phase == "running":
            did = (f"`{command}` here submits (or has already submitted) a scheduler job {where} — the command is "
                   "still running")
        elif exit_code in (0, None):
            did = f"`{command}` here submitted a scheduler job {where}"
        else:
            did = (f"`{command}` here may have submitted scheduler jobs {where} (the command exited {exit_code}, which "
                   f"is not the scheduler's answer alone — `{queued}` lists what was queued)")
        return (f"{did}: an accepted job bills the user's allocation like a compute block, but {untracked}. {confirm}: "
                f"if they have not given it, tell them about this job now. Cancel it with `{cancel}` when it "
                "is no longer wanted.")
    if phase == "running":
        return (f"`{command}` here is running as a scheduler job {where}: it bills the user's allocation like a "
                "compute block while it holds its nodes, and hpc-bridge neither tracks nor stops it (stop_endpoint "
                f"does not cancel it). {confirm}: if they have not given it, tell them now, and cancel it with "
                f"`{cancel}` (`{queued}` lists it) if it is not wanted.")
    ended = ("has finished" if exit_code in (0, None)
             else f"has ended (exit {exit_code}; if the scheduler refused it, nothing was billed)")
    return (f"`{command}` here ran as a scheduler job {where} and {ended}: it billed the user's allocation like a "
            "compute block for as long as it held its nodes, outside hpc-bridge's spend tracking (session_spend did "
            f"not count it). {confirm}: if they had not given it, tell them it ran.")

def _with_submission_notice(out: ShellOutcome, sub: Submission | None, shape: str) -> ShellOutcome:
    """Append the submission notice to an outcome whose command RAN (complete or running) — run_shell's, or a
    finished task's on poll_task. Never a refusal: the user may have asked for exactly this job."""
    if sub is not None and out.phase in ("complete", "running"):
        note = _scheduler_submit_notice(sub, inside_block=shape != "login", phase=out.phase, exit_code=out.exit_code,
                                        stdout=out.stdout)
        out.notice = f"{out.notice} {note}" if out.notice else note
    return out

def _shape_reject_outcome(notice: str) -> ShellOutcome:
    return ShellOutcome(phase="failed", block_state="cold", exit_code=None, notice=notice)


def _no_facility_outcome(app: AppCtx) -> ShellOutcome:
    """run_shell / reset_session with no facility bound: nothing dispatched, no endpoint stood up anywhere."""
    return ShellOutcome(phase="failed", block_state="cold", exit_code=None, notice=_no_facility_notice(app))

def _orphaned_outcome(app: AppCtx, task_id: str) -> ShellOutcome:
    return ShellOutcome(
        phase="failed", block_state="cold", exit_code=None,
        notice=(
            f"task {task_id!r} is ORPHANED: the endpoint it was dispatched to is offline or gone, so its "
            "result can never arrive — stop polling. Its block state is unknown (a stopped/deleted "
            "endpoint takes its blocks with it; a facility outage may leave one billing). If you "
            "stopped or tore down the endpoint, this is expected; otherwise connect_facility again "
            "and re-run the command."
        ),
    )


def _error_outcome(exc: Exception) -> ShellOutcome:
    return ShellOutcome(
        phase="failed",
        block_state="cold",
        exit_code=1,
        notice=_hpc_bridge_error(exc),
    )
