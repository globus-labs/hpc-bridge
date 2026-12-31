"""What every tool call of the server shares (split from server.py, consolidation Stage 7): the wrapper that fills an
answer's session_spend (`_fills_spend`), the agents' sessions and spend yeses, and what a block has out on it."""
from __future__ import annotations

import functools
import math
import sqlite3
import time
from collections.abc import Awaitable, Callable
from typing import Any, Literal, ParamSpec, TypeVar

from . import (
    live_work,
    login_gate,
    resources,
    sched_channel,
    swarm,
    swarm_nodes,
    warmth,
)
from .agents import Agent, yes_covers
from .config import (
    SYNC_WAIT_S,
    _task_ceiling_s,
)
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    ShapeRuntime,
    block_now,
    facility_caps,
    facility_key,
)
from .cost import _billable
from .ledger import LedgerError
from .models import (
    BatchStatus,
    BlockTerms,
    CampaignResult,
    EndpointStatus,
    JobStatus,
    ShellOutcome,
    TransferResult,
    WaitResult,
)
from .notices.block import _block_left_s
from .notices.outcomes import (
    _needs_confirmation_outcome,
    cancelled_words,
)
from .notices.spend import (
    _terms_line,
)
from .spend_view import with_session_spend, without_session_spend, write_clocks
from .terms import (
    beyond,
    block_terms,
    same_block,
)
from .warmth import (
    _live_task_handles,
)

STEWARD_CLOSE_S = 5.0   # what a connect, a stop or a teardown spends closing ended records' mailboxes, at most


_P = ParamSpec("_P")
_R = TypeVar("_R")
# an answer with a notice
_Noticed = TypeVar("_Noticed", EndpointStatus, ShellOutcome, BatchStatus, JobStatus, CampaignResult, TransferResult)


def _app_of(args: tuple[Any, ...], kwargs: dict[str, Any]) -> AppCtx | None:
    """The session a tool call answers for: its AppCtx (the inner tools' first argument), or its ToolCall's
    (hpc_bridge.core)."""
    for a in (*args, *kwargs.values()):
        if isinstance(a, AppCtx):
            return a
        if isinstance(found := getattr(a, "app", None), AppCtx):
            return found
    return None


def _asker(args: tuple[Any, ...], kwargs: dict[str, Any]) -> Agent | None:
    """The agent a tool call answers: its ToolCall's, or the one an inner tool was given. None: no agent's call (the
    login runner's, a stop's own reads)."""
    for a in (kwargs.get("agent"), *(getattr(a, "agent", None) for a in args)):
        if isinstance(a, Agent):
            return a
    return None


def _may_know_the_spend(app: AppCtx, agent: Agent | None) -> bool:
    """Whether an answer to `agent` may say what the session has cost and why that grows: not to a swarm's worker, nor
    where the ledger, which says who is one, cannot be read."""
    try:
        return agent is None or not swarm.worker_in(app, agent)
    except (LedgerError, sqlite3.Error):
        return False


def _fills_spend(tool: Callable[_P, Awaitable[_R]]) -> Callable[_P, Awaitable[_R]]:
    """The tool boundary of every answer that carries `session_spend` (ShellOutcome, EndpointStatus, BatchStatus,
    WaitResult): the figure is filled here, once the tool has answered (a wait's is that of after it), from the
    session's ledger rows (spend_view.with_session_spend), each compute block's clock put on its row first
    (`write_clocks`), never by the answer's builder. On the tools (core.ToolCall) and on the inner `_tool(app, …)` each
    wraps (what tests and run_batch call); the first fill stands. The clocks of blocks let go of while D9's ran on them
    are settled first (warmth._settle_left_behind).
    While D9's clock runs with its earlier work out, the tool's own answer — never an inner helper's, which the login
    runner and the stops read and quote (review round 5, F1) — says why the block is counted and what would end it
    (warmth._behind_note). A swarm's worker is told nothing of the session's blocks, whatever it called
    (`_may_know_the_spend`, asked once the tool has answered: the call can be what made its agent a worker)."""
    @functools.wraps(tool)
    async def answered(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        if (before := _app_of(args, kwargs)) is not None:
            warmth.note_wake(before)   # a sleep since the last call: the result streams are renewed before any send
        # every scheduler read or cancel that went over an SSH connection already open meanwhile — a stop's question,
        # a block's admission, an adoption — is said in this answer (jobmode.says_ssh_rides; review round 1, E)
        out = await sched_channel.says_ssh_rides(tool)(*args, **kwargs)
        if (isinstance(out, (ShellOutcome, EndpointStatus, BatchStatus, WaitResult))
                and (app := _app_of(args, kwargs)) is not None):
            for on in app.views():   # the figure is the session's, every facility's blocks
                warmth._settle_left_behind(on)
            write_clocks(app)
            outer = not any(isinstance(a, AppCtx) for a in (*args, *kwargs.values()))   # a ToolCall's own
            if outer and isinstance(agent := getattr(args[0], "agent", None), Agent):
                note_stated(app, agent, getattr(out, "block", None))
            if not _may_know_the_spend(app, _asker(args, kwargs)):
                without_session_spend(out)
                return out
            with_session_spend(app, out)
            for note in _behind_notes(app) if outer else []:
                if note not in (out.notice or ""):
                    out.notice = f"{out.notice} {note}" if out.notice else note
            if outer and (woke := warmth.take_wake_note(app)) is not None:   # said once, at the head of the answer
                out.notice = f"{woke} {out.notice}" if out.notice else woke
        return out
    return answered


def _behind_notes(app: AppCtx) -> list[str]:
    """Why the session's spend grows on blocks nothing has answered on (warmth._behind_note), on any of its facilities:
    another one's says which it is, since the calls it suggests are for that one."""
    out = []
    for on in app.views():
        note = warmth._behind_note(on)
        if note is not None:
            key = facility_key(on)
            out.append(note if on.here is app.here else
                       f"On {key} (give each call this suggests facility={key!r}): {note}")
    return out


def _said_landed(app: AppCtx, out: _Noticed) -> _Noticed:
    """The answer of a call that waited for a Globus login, or for the consent to the exchange, opens with who it landed
    as, once (security review B-02: a foreign identity completing the link is seen at once; login_gate._login_for,
    ask_compute_consent). run_batch's and submit_job's own ensure-ups leave it for their answers (`_say_env`). And it
    ends with the stewards' one ask for that consent, when its placement asked it (login_gate.take_consent_note),
    once."""
    if landed := login_gate.take_landed(app):
        out.notice = landed + (out.notice or "")
    if asked := login_gate.take_consent_note(app):
        out.notice = f"{out.notice} {asked}" if out.notice else asked
    return out


def note_stated(app: AppCtx, agent: Agent, block: BlockTerms | None) -> None:
    """The terms of a block that an answer states to `agent`'s conversation, kept for the yes that may follow
    (`FacilityContext.stated_terms`). Called where the tools' answers leave, so only what an agent read counts. While
    another conversation's block is up, every command of this one is answered with that block's terms: they do not take
    the place of a bigger one its user is being asked about."""
    if block is None:
        return
    stated, other = app.stated_terms.get(agent.consent), _agent_not_covered(app, DEFAULT_SHAPE, agent)
    if (stated is not None and other is not None and same_block(block, block_terms(app, other))
            and not beyond(block, stated, (*resources.SIZE_KEYS, "walltime"))):
        return
    app.stated_terms[agent.consent] = block


def _set_nothing(st: EndpointStatus) -> EndpointStatus:
    """The block part's answer to a call whose arguments it refused, setting nothing: so marked (block environments,
    review R2-S1 — the env asked with them is not applied either)."""
    st._nothing_set = True
    return st


def _block_work(app: AppCtx, *, then: str) -> tuple[str, str] | None:
    """What of ours holds the compute block, and what to do about it — or None when nothing does.

    Holding it: a task running behind a poll handle (including one whose call the client cancelled, and one whose
    block was released under it — a sent task runs on), or a run_shell / reset_session / transfer_file still inside its
    sync-wait (`rt.inflight`: no handle yet, but its work is on the block now). A task past its ceiling still holds it:
    it may only be queued behind a relaunching block. Except on a facility endpoint, where nothing could ever end a lost
    one: there a task presumed lost (`warmth._overdue`) does not hold it — nor on a block with a driver of its own,
    whose node ends a command at its ceiling. Returns (`what`, `action`): what holds it, and the steps that end with
    "call {then}"."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    mep = facility_caps(app).facility_endpoint
    now = time.monotonic()
    ends_there = rt is not None and rt.block.driver is not None   # (the node program ends a command at its ceiling)
    live = [(tid, h) for tid, h in _live_task_handles(app, DEFAULT_SHAPE)
            if not ((mep or ends_there) and warmth._overdue(h, now))]
    # calls in their sync-wait: on the shape's runtime, or on one dropped under them (a teardown's release, a re-bind)
    # whose endpoint is still the bound one — after a teardown or a re-bind elsewhere that work is abandoned
    waiting = [r for r in ([rt] if rt is not None else []) if r.inflight] + warmth._released_waiting(app)
    inflight = sum(r.inflight for r in waiting)
    if not live and not inflight:
        return None
    block = "the block" if mep else "the compute block"
    # the latest any of it can still be running: a task is killed at its ceiling (counted from its start — it may queue
    # first); a call in its sync-wait has at most its full ceiling ahead of it; and none outlives its block, whose
    # walltime is what poll_task says too (under a second of it left: another block may be running it)
    wall = _block_left_s(rt) or 0.0
    wall = wall if wall >= 1 else math.inf
    left = max([min(h.ceiling_s - (now - h.submitted_at), wall if warmth._same_block(rt, h.block) else math.inf)
                for _, h in live]
               + [min(_task_ceiling_s(r.user_endpoint_config), wall if r is rt else math.inf) for r in waiting])
    if left >= 1:
        bound = f"at most ~{int(left)}s more"
    else:
        bound = ("past its ceiling, where the node ends it, with no answer yet" if ends_there else
                 "past its ceiling with no result — queued behind another task or a relaunching block, or lost")
        if mep or ends_there:
            lost_in = max(h.ceiling_s + warmth._LOST_TASK_GRACE_S - (now - h.submitted_at) for _, h in live)
            bound += f"; with none within ~{int(lost_in)}s it is presumed lost and no longer holds the block"
    held = []
    if live:
        held.append(f"task(s) {', '.join(tid for tid, _ in live)} are still running on {block}")
        cancelled = [(tid, h.stop) for tid, h in live if h.client_cancelled]
        if cancelled:
            held[-1] += f" ({', '.join(tid for tid, _ in cancelled)}: {cancelled_words(cancelled[0][1])})"
    if inflight:
        held.append(f"a run_shell, reset_session or transfer_file call is still inside its sync-wait, its work on "
                    f"{block} now" if inflight == 1 else
                    f"{inflight} run_shell / reset_session / transfer_file calls are still inside their sync-wait, "
                    f"their work on {block} now")
    steps = []
    if inflight:
        steps.append(f"Let {'that call' if inflight == 1 else 'those calls'} return (within ~{int(SYNC_WAIT_S)}s "
                     f"{'it' if inflight == 1 else 'each'} hands back its result, or a task_id to poll_task)")
    if live:  # a tool name opens the sentence in lower case, as everywhere else
        steps.append("poll_task " + ("them" if len(live) > 1 else "it") + " to completion (results stay retrievable)")
    what = " and ".join(held)
    action = f"{' and '.join(steps)}, then call {then}."
    if mep:
        what += (". On a facility multi-user endpoint hpc-bridge has NO cancel channel — nothing here can end that "
                 "work: the block stays busy (billing) until it finishes" + (f", {bound}" if left >= 1 else
                                                                            f". It is {bound}"))
    else:
        what += f", {bound}" if left >= 1 else f"; it is {bound}"
        action += " To abandon that work and remove everything, teardown_endpoint."
    return what, action


def _lost_note(app: AppCtx, *, op: str) -> str:
    """On a facility endpoint: the tasks a stop or detach abandons because they are presumed lost (`warmth._overdue`),
    said plainly — their handles go with the shape, and one that was only queued may keep the facility relaunching."""
    lost = [tid for tid, h in _live_task_handles(app, DEFAULT_SHAPE) if warmth._overdue(h)]
    if not lost:
        return ""
    return (f"Task(s) {', '.join(lost)} had no result long past their ceiling and are presumed lost, so they did not "
            f"hold this {op}: they are abandoned (their results can no longer be retrieved here), and one that was "
            "only queued counts as a task of ours still queued there. ")


def _ending_now(rt: ShapeRuntime | None) -> str:
    """What ending the compute block now would do to the work on it, for the refusal to end it."""
    if rt is not None and rt.block.driver is not None:
        return "Ending the block's job now would end that work part of the way"
    return "Letting the block go now would not end that work"


def _busy_block_refusal(app: AppCtx, eid: str, *, op: Literal["stop", "detach"] = "stop") -> EndpointStatus | None:
    """`stop_endpoint` (either kind) and a facility-MEP detach REFUSE while our work holds the compute block
    (`_block_work`). Behind Globus Compute nothing here can end that work: dropping the shape would lose its result and
    leave the block billing behind a 'draining'. A block that is one job of hpc-bridge's own ends with everything on it,
    so there the work is what would be lost. Callers hold app.lock, so a dispatch holding it (provisioning, its canary)
    has been counted before the look. None = nothing holds the block."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    state, job = block_now(rt)
    if (held := live_work.in_flight_note(app)) is not None:
        return EndpointStatus(
            status="up", block_state=state, endpoint_id=eid, block_job_id=job, spend_stopped=False,
            notice=f"can't {op} yet: {held}. {_ending_now(rt)}.")
    work = _block_work(app, then="stop_endpoint" if op == "stop" else "teardown_endpoint")
    if work is None:
        return None
    what, action = work
    why = f". {_ending_now(rt)}" if rt is not None and rt.block.driver is not None else ""
    return EndpointStatus(  # "cold" when the shape holding the work was already released under it
        status="up", block_state=state, endpoint_id=eid, block_job_id=job,
        spend_stopped=False,  # refused: the block runs on with our work on it
        notice=f"can't {op} yet: {what}{why}. {action}",
    )


# The login-shape session the scheduler ops (a job's submit, cancel and listing) run in — never one of the agent's:
# an agent command still running in its own session must not make the stop's scancel "busy", and an internal
# op that outlives its sync-wait must not occupy the agent's session. The prefix is reserved: an agent call may not
# use it (`_reserved_session_outcome`), or its command could make the scheduler ops wait.
_RESERVED_SESSION_PREFIX = "_hpc-bridge"


# ---- swarm phase 2: per-agent state (hpc_bridge.agents) and the swarm's roles (hpc_bridge.swarm) --------------------

def _agent_session(agent: Agent, session_id: str) -> str:
    """The session a call runs in: the agent's own (the implicit agent's is the session_id as given). A reserved id is
    left as it is, for _run_shell to refuse."""
    return session_id if session_id.startswith(_RESERVED_SESSION_PREFIX) else agent.session(session_id)


def _agent_not_covered(app: AppCtx, shape: str, agent: Agent) -> ShapeRuntime | None:
    """The billed block whose spend yes does not cover `agent`'s call — given outside its conversation — else None (no
    block, a free shape, no yes at all: those answer as before). A yes covers every agent of the conversations it was
    given in (`ShapeRuntime.confirmed_by`, `agents.yes_covers`); none recorded, the implicit agent."""
    rt = app.shapes.get(shape)
    if rt is None or not _billable(rt) or not rt.spend_confirmed:
        return None
    return None if yes_covers(rt.confirmed_by, agent.consent) else rt


_FOREIGN_SESSION = ("That session_id is another agent's own session (ag-…): a call that names no agent cannot reach "
                    "it. Use another session_id. Nothing was run.")


def _foreign_session_outcome(app: AppCtx, shape: str) -> ShellOutcome:
    return ShellOutcome(phase="failed", block_state=_block_word(app, shape), notice=_FOREIGN_SESSION)


_ANOTHER_AGENTS_YES = ("This block's yes was given before this conversation began, or outside it, so it does not cover "
                       "this call. Nothing was started or run for this call: ask your user, then call "
                       "ensure_endpoint_up with confirm_spend=True. ")


def _block_word(app: AppCtx, shape: str) -> Literal["warm", "cold"]:
    rt = app.shapes.get(shape)
    return "warm" if rt is not None and rt.block.warm_confirmed_at is not None else "cold"


def _refused_shell(app: AppCtx, shape: str, why: str, reason: str = "swarm_worker") -> ShellOutcome:
    return ShellOutcome(phase="refused", reason=reason, block_state=_block_word(app, shape), notice=why)


def _refused_endpoint(app: AppCtx, why: str, reason: str = "swarm_worker") -> EndpointStatus:
    return EndpointStatus(status="refused", reason=reason, block_state=_block_word(app, DEFAULT_SHAPE),
                          endpoint_id=app.state.endpoint_id, notice=why)


async def _swarm_refusal(app: AppCtx, agent: Agent) -> tuple[str, str] | None:
    """Whether a spend path is refused while a swarm is open (swarm_worker | swarm_open), or because the ledger that
    says so could not be read (ledger_unreadable). A swarm's owed end is the loop's (swarm_sched.run_stops), never this
    call's to wait on. A billed path asks this at its door, before any spend question: it is refused at once, never
    asked first and refused at the yes (the Aurora pilot, 2026-12-08)."""
    return swarm.spend_refusal(app, agent)


async def _swarm_door(app: AppCtx, agent: Agent, command: str, shape: str,
                      confirm_spend: bool = False) -> tuple[str, str] | None:
    """A shell call's door while a swarm is open (run_shell with no node; login_shell, as the login shape): its billed
    paths are refused at once, before any spend question — the block's shape, a yes (confirm_spend), and a scheduler
    job the command submits by hand, read as the swarm's node guard reads it (`swarm_nodes.hand_submit`: the bodies of
    the functions it defines too), the refusal naming it (`swarm.submit_refusal`). A command that reading fails on, or
    cannot finish (nested too deep to read), is refused too, saying it could not be read and what to do: the door
    fails closed (review round 2). (reason, notice), or None: no swarm open for this agent — a hand submit then keeps
    #176's advisory —, or a free login-shape command, of which a swarm's lead has none (`swarm.lead_refusal`)."""
    got = await _swarm_refusal(app, agent)
    if got is None or shape == DEFAULT_SHAPE:
        return got
    if got[0] == "swarm_lead":
        return got[0], swarm.lead_refusal(app, agent) or got[1]
    try:
        sub = await swarm_nodes.hand_submit(command, inside_job=shape != "login")
    except swarm_nodes.CommandUnread as exc:
        return swarm.submit_refusal(app, agent, None, unread=str(exc), advice=exc.advice) or got
    if sub is not None:
        return swarm.submit_refusal(app, agent, sub) or got
    return got if confirm_spend else None


def _another_agents_yes_notice(app: AppCtx, terms: BlockTerms) -> str:
    """The question about a block another conversation's yes started. It says nothing of the session's budget: the block
    is reserved there already, and one more yes to it adds nothing."""
    return _terms_line(app, terms) + _ANOTHER_AGENTS_YES


def _another_agents_yes_status(app: AppCtx, rt: ShapeRuntime) -> EndpointStatus:
    terms = block_terms(app, rt)
    uec = rt.user_endpoint_config
    return EndpointStatus(status="needs_confirmation", block_state=_block_word(app, DEFAULT_SHAPE),
                          endpoint_id=app.state.endpoint_id,
                          partition=uec.get("partition"), account=uec.get("account"), block=terms,
                          notice=_another_agents_yes_notice(app, terms))


def _another_agents_yes_outcome(app: AppCtx, shape: str, rt: ShapeRuntime, agent: Agent) -> ShellOutcome:
    """A command on a block whose yes does not cover the caller (another conversation's): a worker of an open swarm
    is refused by role; any other caller is asked for its own yes. Nothing is sent."""
    if (got := swarm.worker_refusal(app, agent)) is not None:
        return _refused_shell(app, shape, got[1], got[0])
    return _needs_confirmation_outcome(app, rt, notice=_another_agents_yes_notice(app, block_terms(app, rt)))
_INTERNAL_SESSION = f"{_RESERVED_SESSION_PREFIX}-internal"


def _standing_block(app: AppCtx, shape: str) -> Literal["warm", "cold", "provisioning"]:
    """The shape's block as this process last knew it, with nothing asked: `warm` once a worker answered on it (or its
    job was seen), `provisioning` while a confirmed one has not answered yet, else `cold`. For an answer that could not
    look (no Globus login stored): never `cold` for a block that may bill."""
    rt = app.shapes.get(shape)
    if rt is None or rt.block.over() is not None:
        return "cold"
    if rt.block.warm_confirmed_at is not None or rt.block.since is not None or _presumed_up(rt):
        return "warm"
    return "provisioning" if rt.spend_confirmed and _billable(rt) else "cold"


def _presumed_up(rt: ShapeRuntime) -> bool:
    """The idle presumption took the shape's block for released, but it may still be up until its latest end
    (`Presumed.until`): a block that may still bill (review round 3 of the login gate)."""
    return rt.presumed.until is not None and rt.presumed.until > time.monotonic()


def _standing_job(rt: ShapeRuntime | None) -> str | None:
    """The scheduler job of the block that may still bill: the confirmed block's, else the one the idle presumption
    took for released while it may still be up."""
    if rt is None:
        return None
    if rt.block.driver is not None:
        return block_now(rt)[1]   # (known from its submit on: before a worker answered, and until the job ended)
    return rt.block.job or (rt.presumed.job if _presumed_up(rt) else None)


# ---- a client-cancelled login-node command stops with its call (the pilot of 2026-12-16, product finding 1) ---------
# The session hpc-bridge's control commands run in — the stop of a cancelled command, the read of its own footprint
# (`_login_footprint`): reserved (`_RESERVED_SESSION_PREFIX`: no agent call may use it), and not the internal one, so a
# slow scheduler read of hpc-bridge's own still running there never refuses them as busy. Each is read-only as far as
# the session goes (no cd, no export), so two at once cannot disturb its cwd or env.
_CONTROL_SESSION = f"{_RESERVED_SESSION_PREFIX}-control"
