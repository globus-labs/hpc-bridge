"""The server without its transport: a session, its lifecycle, and what each tool does.

What it is: `Core` is one hpc-bridge session — its facilities (facility_manager), its ledger and its background tasks
(reconciler) — from `Core.start` to `Core.close`. Every tool call enters at `Core.call(agent, facility)`, which settles
the one facility the call is for and answers a `ToolCall`: one method per tool, each answering the tool's result model.

How it works: a ToolCall works on a view of the session (`context.AppCtx`) fixed to its facility, so two calls on two
facilities run side by side, each under its own facility's lock and guard. The work itself is in the modules below this
one: `bring_up`, `commands`, `stopping`, `connect`, and `batch`, `sched_jobs`, `pool`, `swarm` for reach work.

Nothing here imports MCP (tests/test_core.py holds it): server.py registers the tools and passes each call on.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import math
import secrets
import sqlite3
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any, Literal, TypeVar, cast

from . import (
    binding,
    bring_up,
    calls,
    commands,
    config,
    connect,
    dispatch,
    earlier,
    elsewhere,
    envs,
    governance,
    issue_report,
    ledger_listing,
    ledger_session,
    login_gate,
    sched_channel,
    sched_jobs,
    services,
    stewards,
    stopping,
    swarm,
    swarm_nodes,
    telemetry_view,
    transfer,
    waits,
    warmth,
    work_queue,
)
from .agents import CLIENT_PREFIX, IMPLICIT, Agent
from .binding import (
    SESSION_KEY,
)
from .block_runner import BlockDriver
from .catalog.entry import CatalogSummary
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    ClientCtx,
    _no_facility_bound,
    default_facility,
    facility_caps,
    facility_key,
    facility_ssh,
    forget_preauth,
    preauths,
    scheduler_of,
    view_of,
)
from .facility_manager import FacilityContext, FacilityManager, OtherFacility, UnknownFacility
from .ledger import LedgerBusy, LedgerError, _busy
from .lifecycle import EndpointState
from .login import LoginFlow, LoginMode
from .models import (
    BatchStatus,
    CampaignPool,
    CampaignResult,
    CancelResult,
    ConnectFacilityResult,
    EndpointStatus,
    EnvelopeRequest,
    EnvRequest,
    FacilityDetails,
    IssueDraft,
    JobStatus,
    LoginShellResult,
    LoginStatus,
    NodeResult,
    PreauthStatus,
    ShellOutcome,
    SwarmResult,
    TelemetryView,
    TransferResult,
    WaitResult,
)
from .notices.block import _block_stays_notice
from .notices.connect import _no_facility_notice
from .notices.outcomes import _error_outcome
from .profile import Profile
from .reach import with_open_work
from .stewards import bind_facility

_Said = TypeVar("_Said", BatchStatus, JobStatus)   # what `_say_env` adds to
_Tool = TypeVar("_Tool", bound=Callable[..., Awaitable[Any]])

# A stop's or teardown's answer about work that can still bill: end it, leave it running, or not said (it then asks)
Ending = Literal["cancel", "keep"] | None


class RegistryUnavailable(RuntimeError):
    """list_facilities could not read the registry — the network or the Search service, not an empty index."""


def _registry_transport_error(exc: BaseException) -> bool:
    """Network / Globus API / OS failures reaching the registry — the cases an empty list may stand for."""
    if isinstance(exc, (OSError, TimeoutError)) or hasattr(exc, "http_status"):
        return True
    return type(exc).__name__ in ("GlobusAPIError", "GlobusConnectionError", "GlobusTimeoutError",
                                  "NetworkError", "SearchAPIError", "GlobusConnectionTimeoutError")


async def _list_facilities(query: str = "") -> list[CatalogSummary]:
    try:
        return await binding.make_catalog().discover(query)
    except Exception as exc:
        # The registry id is built in, so what lands here is either the network (an empty list is
        # honest: the agent can still BYO) or a BUG — which must not hide behind "no facilities"
        # (found in review: the old blanket net reported an AttributeError as an empty registry).
        print(f"hpc-bridge: list_facilities failed ({type(exc).__name__}: {exc})", file=sys.stderr)
        if _registry_transport_error(exc):
            # an error, never an empty list: `[]` read as "no facilities" while Globus Search was down for
            # maintenance (2026-10-24) — the agent had to probe the index itself to tell the two apart
            raise RegistryUnavailable(
                f"the facility registry (a Globus Search index) is unavailable — {binding.registry_outage(exc)}. "
                "This is not an empty registry: list_facilities again in a few minutes. A cluster you bring still "
                "works meanwhile (connect_facility with ssh_host=…).") from exc
        raise


async def _complete_preauth(app: AppCtx, code: str, facility: str | None = None) -> PreauthStatus:
    """The login this conversation was asked for (context.ask_preauth), opened with the user's one-time code:
    `facility`'s (any name it answers to), else the only one waiting. Two waiting and none named: asked which — a code
    sent to the wrong facility is spent there, and counts as a failed login."""
    from . import preauth as _pre
    from .state import _state_dir

    waiting = preauths(app)
    if facility is not None and facility not in waiting:
        names = {n for c in app.facility_manager.contexts if facility in c.names for n in c.names}
        meant = [key for key in waiting if key in names]
        facility = meant[0] if len(meant) == 1 else facility
    if not waiting or (facility is not None and facility not in waiting):
        others = f" (waiting for one: {', '.join(waiting)})" if waiting else ""
        return PreauthStatus(phase="failed", waiting=list(waiting),
                             notice=f"{facility or 'no facility'} is {'not ' if facility else ''}waiting for a "
                                    f"code{others} — call connect_facility first (it reports needs_preauth with the "
                                    "host).")
    if facility is None and len(waiting) > 1:
        return PreauthStatus(phase="failed", waiting=list(waiting),
                             notice=f"more than one facility is waiting for a code: {', '.join(waiting)}. Nothing was "
                                    "sent. Call complete_preauth again with facility= the one this code is for.")
    facility = facility or next(iter(waiting))
    target, resume = waiting[facility].target, waiting[facility].resume
    if not _pre.looks_like_code(code):
        return PreauthStatus(phase="failed", preauth_command=target.preauth_command(),
                             notice="that is not a one-time code (4–16 letters/digits). hpc-bridge never sends "
                                    "passwords; ask the user for the CURRENT authenticator code, or have them open "
                                    "the session in their own terminal with preauth_command. If it was their "
                                    "password, it is now in the transcript: tell them to change it, and never "
                                    "repeat it.")
    state = _state_dir()
    state.mkdir(parents=True, exist_ok=True)
    ok, why = await asyncio.to_thread(_pre.open_master_with_code, target, code, state_dir=state)
    if ok:
        forget_preauth(app, facility)
        return PreauthStatus(phase="opened",
                             notice=f"{why}. Call {resume} again — it rides this connection with no further auth.")
    if "PASSWORD" in why:
        return PreauthStatus(phase="needs_terminal", preauth_command=target.preauth_command(),
                             notice=why + f"\n    {target.preauth_command()}")
    return PreauthStatus(phase="failed", preauth_command=target.preauth_command(), notice=why)


async def _connect_facility(
    app: AppCtx, facility: str, ssh_host: str | None = None, details: FacilityDetails | None = None,
    route: str | None = None,
) -> ConnectFacilityResult:
    """The connect flow lives in connect.py; this wrapper injects the login-shape runner (resolved from
    this module at call time, so a test that patches commands._run_shell reaches the allocation listing). At bind, the
    swarms' loop starts (swarm_nodes.ensure_loop: it reconciles every swarm an earlier process left, any facility), a
    bind with a login shape catches the facility up — every open job this ledger holds there read once, in the
    background, after this answer (governance.ensure_catch_up) —, the mailboxes of ended records an earlier process's
    stewards left are closed (stewards.close_ended), and the credential's rotation starts (stewards.ensure_rotation: it
    ends at once with no steward's open record and no swarm's job to rotate for). A sleep
    since the last call renews the result streams first (warmth.note_wake; the next answer that carries session_spend
    says it). While another tool call is in flight on the facility it would renew it answers busy and changes nothing;
    from its check to its end, a counted call that starts there is refused (sched_channel.rebind_guard). Calls on the
    session's other facilities run on beside it."""
    app.call.bound = None

    def here() -> AppCtx:   # on the facility this call bound, once it has
        return app.on(app.call.bound) if app.call.bound is not None else app

    async def run_login(command: str) -> ShellOutcome:
        return await commands._login_runner(here())(command)

    renewed = connect.renews(app, facility, route)
    guard = (sched_channel.rebind_guard(app.on(renewed), "connect_facility", facility) if renewed is not None
             else contextlib.nullcontext())
    with guard as other:
        if other is not None and renewed is not None:
            key = connect.target_key(app, facility, ssh_host, details, route)   # local, no await: never stale
            if key == renewed.key:
                sched_channel.hold_new_calls(app.on(renewed), "connect_facility", facility)
            if key in (None, renewed.key):   # (else for another one after all: it goes on)
                return connect.busy(facility, other)
        warmth.note_wake(app)
        res = await connect._connect_facility(app, facility, ssh_host, details, route=route, run_login=run_login)
        app = here()
        swarm_nodes.ensure_loop(app)
        if getattr(res, "phase", None) in ("needs_account", "provisioning"):   # bound, its login shape up or coming up
            governance.ensure_catch_up(app)   # every open job of this ledger here read once, in the background
        await stewards.close_ended(app, budget_s=calls.STEWARD_CLOSE_S)
        stewards.ensure_rotation(app)   # an earlier process's records and swarms up here: their credential kept fresh
        # the login node up on an endpoint hpc-bridge stood up over SSH: what of hpc-bridge's runs there (one read)
        if isinstance(res, ConnectFacilityResult) and res.phase not in commands._NO_FOOTPRINT_PHASES:
            return await commands._with_footprint(app, res)
        return res


async def _batch_ensure_up(app: AppCtx, confirm_spend: bool, size: Any = None, *,
                           agent: Agent = IMPLICIT) -> EndpointStatus:
    # a check that passed within the canary TTL stands (`recheck`): run_batch right after ensure_endpoint_up said `up`
    # sent a second one, which under load outlived the canary wait and voided a live block's confirmation
    # (the env's note and a pending env's failure are left for run_batch's own answer: `_run_batch`, review round 1)
    if size is None:
        return await bring_up._ensure_endpoint_up(app, DEFAULT_SHAPE, confirm_spend=confirm_spend, recheck=False,
                                                  say_env=False, agent=agent)
    # batch row sizing: the block derived from the rows (sizing.DerivedBlock), asked for as ensure_endpoint_up's size —
    # its cores, memory and GPUs per node (or a whole node, where the partition hands out no less), one node — and its
    # workers (slots + 1) where the template takes them
    # one node: named only where the session asked for more (a facility template that renders no nodes_per_block would
    # refuse the key it already defaults to one)
    uec = app.shapes["compute"].user_endpoint_config if "compute" in app.shapes else warmth._seed_uec(app, "compute")
    try:
        nodes = 1 if int(uec.get("nodes_per_block") or 1) > 1 else None
    except (TypeError, ValueError):
        nodes = 1
    if size.whole_node:
        return await bring_up._ensure_endpoint_up(app, DEFAULT_SHAPE, confirm_spend=confirm_spend, whole_node=True,
                                         gpus=size.gpus, nodes=nodes, recheck=False, workers=size.workers,
                                         say_env=False, agent=agent)
    return await bring_up._ensure_endpoint_up(app, DEFAULT_SHAPE, confirm_spend=confirm_spend, cores=size.cores,
                                     memory_gb=size.memory_gb, gpus=size.gpus, nodes=nodes, recheck=False,
                                     workers=size.workers, say_env=False, agent=agent)


def _yes_at(app: AppCtx) -> float | None:
    """When the user's yes to the compute block that stands was recorded; None: no block is confirmed."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    return rt.confirmed_at if rt is not None and rt.spend_confirmed else None


def _say_env(app: AppCtx, out: _Said) -> _Said:
    """A tool's answer that is not ensure_endpoint_up's or run_shell's (run_batch, submit_job): what became of a
    pending env since the last answer, said in its notice, and a failed one in its `env_failed` (review round 1: the
    tools' own ensure-ups had taken them, and their answers dropped them). And who a Globus login their ensure-up
    waited for landed as (`_said_landed`)."""
    note = envs.take_note(app)
    failed = envs.take_failed(app)
    if note:
        out.notice = f"{out.notice} {note}" if out.notice else note
    if failed is not None:
        out.env_failed = failed
    return calls._said_landed(app, out)


@calls._fills_spend
async def _run_batch(
    app: AppCtx, command: str | None = None, rows: list[Any] | None = None, task_walltime_s: float | None = None,
    results_dir: str | None = None, session_id: str = "default", shape: str = DEFAULT_SHAPE, idempotent: bool = False,
    confirm_spend: bool = False, batch_id: str | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, concurrency: int | None = None, pin: bool | None = None, pilot: int = 0,
    env: Any = None, campaign_id: str | None = None, agent: Agent = IMPLICIT,
) -> BatchStatus:
    if _no_facility_bound(app) and batch_id is None:
        return BatchStatus(phase="refused", reason="no facility connected", notice=_no_facility_notice(app))
    if isinstance(command, str) and batch_id is None:
        sub = await commands._detect_submission(command, shape)
        if sub is not None and {"sbatch", "qsub"} & {sub.command, *sub.names}:   # review A6
            return BatchStatus(
                phase="refused", reason="template submits jobs",
                notice=("Refused, nothing was recorded or run: the template submits a scheduler job per row "
                        f"(`{next(n for n in (*sub.names, sub.command) if n in ('sbatch', 'qsub'))}`) — each would be "
                        "a billed job outside every envelope and the confirmed block. Use submit_job with array=… "
                        "(one job, every row a task, {index} in the command), or a run_batch template that does the "
                        "work itself on the block."))
    async def ensure_up(app: AppCtx, confirm_spend: bool, size: Any = None) -> EndpointStatus:
        return await _batch_ensure_up(app, confirm_spend, size, agent=agent)   # the caller's own yes (swarm phase 2)

    before = _yes_at(app)
    try:
        out = await work_queue.run_batch(
            app, ensure_up=ensure_up, command=command, rows=rows, task_walltime_s=task_walltime_s,
            results_dir=results_dir, session_id=session_id, shape=shape, idempotent=idempotent,
            confirm_spend=confirm_spend, batch_id=batch_id, cores=cores, memory_gb=memory_gb, gpus=gpus,
            concurrency=concurrency, pin=pin, pilot=pilot, env=env, campaign_id=campaign_id, agent_id=agent.consent)
    except Exception as exc:
        if _yes_at(app) in (None, before):
            raise
        reason, notice = _failure("run_batch", exc)
        out = BatchStatus(phase="refused", reason=reason, notice=notice)
    if out.phase not in ("admitting", "waiting") and _yes_at(app) not in (None, before):
        # this call's yes started the block, and the batch does not run on it
        rt = app.shapes[DEFAULT_SHAPE]
        stays = _block_stays_notice(rt, up=calls._standing_block(app, DEFAULT_SHAPE) == "warm",
                                    job=calls._standing_job(rt))
        said = (out.notice or "").replace("Nothing was recorded or started", "No row was recorded or started", 1)
        out.notice = f"{said.rstrip('. ')}. {stays}" if said else stays
    _say_env(app, out)
    envs.mark_said(app, out.notice)   # the install warning: said once, by the answer that carries it (R2-S10)
    return out


@calls._fills_spend
async def _status(app: AppCtx, id: str | None = None, detail: str = "summary", offset: int = 0,  # noqa: A002
                  limit: int = 50, wait_s: float = 0.0, facility: str | None = None,
                  active_only: bool = False, *, agent: Agent = IMPLICIT) -> BatchStatus:
    known = {"swm": swarm_nodes.DETAILS, "batch": work_queue.DETAILS}.get(
        str(id).partition("-")[0], ("summary",))   # (every other kind has one answer, and so has the listing)
    if detail not in (*known, "services"):
        return BatchStatus(phase="refused", reason="bad_detail", notice=(
            f"Nothing was read or waited for: detail is {', '.join(sorted({*known, 'services'}))} here, not "
            f"{str(detail)[:40]!r}."))
    if detail == "services":   # what programs on the nodes advertise: of one id, or of all this session holds
        return await services.answer(app, agent, id, facility=facility, active_only=active_only, offset=offset,
                                     limit=limit)
    if id is None or id == "":   # no id: the ledger's listing — a read, which starts nothing
        # …and, the login node up on an endpoint hpc-bridge stood up over SSH, what of hpc-bridge's runs there (one
        # read on the free login shape, reused for a minute; never brought up for it)
        # (one facility's listing: its own login node, never another's)
        try:
            own = waits._own(app, agent)   # (a swarm's worker: its own swarm, and no look at what others left there)
        except LedgerError as exc:   # (nor for one who may be a worker)
            return ledger_listing.unread(exc)
        out = ledger_listing.listing(app, offset=offset, limit=limit, facility=facility, active_only=active_only,
                                     swarms=own.swarms if own is not None else None)
        if own is not None:
            return out
        if facility is not None:
            try:
                app = app.on(app.facility_manager.find(facility))
            except UnknownFacility:   # not connected: only its records are known
                return out
        return await commands._with_footprint(app, out, wait=False)
    if waits.outside(app, agent, id):   # before all else: a status reads what it answers for, and may take it over
        return BatchStatus(phase="refused", reason="unknown_id", notice=(
            "Refused, nothing was read or waited for: nothing of yours has this id. Until its swarm has closed, a "
            "worker, or the swarm's lead, has the status of that swarm and of nothing else; ask its coordinator about "
            "the rest."))
    ended = await waits.for_status(app, agent, id, wait_s, home=_home_of)
    if isinstance(id, str) and id.startswith("swm-"):   # swarm phase 3: its jobs and its nodes
        out = services.attach(app, agent, id, await swarm_nodes.status(app, agent, id, detail, offset, limit))
    elif isinstance(id, str) and id.startswith(("job-", "env-")):   # batch phase 2a: Jobs mode and the envelope
        out = services.attach(app, agent, id, await sched_jobs.status(app, id))
    elif isinstance(id, str) and id.startswith("camp-"):   # batch phase 3a: a campaign
        out = await work_queue.status_campaign(app, id, ended.busy)
    else:
        out = await work_queue.status(app, id, detail=detail, offset=offset, limit=limit, busy=ended.busy)
    if ended.moved is not None:
        # (the wait hears of a teardown before that is over: the read after it is then held off)
        if not out.reason or out.reason == sched_channel.CALL_IN_FLIGHT:
            out.reason = "endpoint_changed"
        out.notice = f"{ended.moved}. {out.notice or ''}".strip()
    return out


def _not_its_to_end(app: AppCtx, agent: Agent, ident: str) -> str | None:
    """Why not, where a swarm's worker asks to end something else than a node of its own, by that node's handle, or a
    swarm's lead something else than a node or a job of that swarm. A node given and never used is nobody's yet: it is
    whose it was told to, as for `swarm_nodes.release`. An agent that held a node is a worker until the swarm has closed
    (`swarm._role`), as for its status, its waits and its spend. None for any other agent, and for what is theirs."""
    role = swarm._role(app, agent)
    if role is None or role[0] not in ("swarm_worker", "swarm_lead"):
        return None
    led, by_lead = ledger_session.ledger_if_any(app), role[0] == "swarm_lead"
    h = led.swarm_handle(ident) if led is not None and swarm_nodes.HANDLE.match(str(ident)) else None
    if h is not None and ((by_lead and h["swarm_id"] == role[1])
                          or (agent.name and h.get("agent_id") in (None, agent.name))):
        return None
    if not by_lead:
        return ("Refused, nothing was ended or changed: until its swarm has closed, a worker gives back the node it "
                "holds (cancel(\"hnd-…\"), its own handle) and ends nothing else. Ask its coordinator about the rest.")
    if led is not None and str(ident).startswith("job-") and (led.swarm_of_job(ident) or {}).get("id") == role[1]:
        return None
    return (f"Refused, nothing was ended or changed: this agent manages swarm {role[1]} for its coordinator. It takes "
            "that swarm's nodes back (cancel(\"hnd-…\")) and ends its jobs (cancel(\"job-…\")), and ends nothing else, "
            "the swarm itself neither. Ask its coordinator about the rest.")


async def _cancel(app: AppCtx, id: str, mode: str = "drain", *,  # noqa: A002 - the tool's own name
                  agent: Agent = IMPLICIT) -> CancelResult:
    # before all else, and in the same words whether there is such an id or not
    if (why := _not_its_to_end(app, agent, id)) is not None:
        return CancelResult(id=id, status="refused", notice=why)
    if isinstance(id, str) and id.startswith("swm-"):   # its coordinator ends the swarm (and its job)
        return await swarm_nodes.cancel_swarm(app, agent, id, mode)
    if isinstance(id, str) and id.startswith("hnd-"):   # a node given back (exactly a handle: never a task id)
        return await swarm_nodes.release(app, agent, id, mode)
    if isinstance(id, str) and id.startswith("job-") and swarm_nodes.of_its_swarm(app, agent, id):
        return await swarm_nodes.cancel_job(app, agent, id, mode)   # one job of its swarm, the others left as they are
    if isinstance(id, str) and id.startswith(("job-", "env-")):
        return await sched_jobs.cancel(app, id, mode, cancel_campaign=work_queue.cancel_in_envelope)
    if isinstance(id, str) and id.startswith("camp-"):   # batch phase 3a: a campaign
        return await work_queue.cancel_campaign(app, id, mode)
    return await work_queue.cancel(app, id, mode=mode)


@sched_channel.counts_call("submit_job", lambda exc, app, *_a, **_kw: JobStatus(
    phase="busy", reason=sched_channel.CALL_IN_FLIGHT, notice=f"Not submitted, and not refused: {exc}."), binds=True)
async def _submit_job(
    app: AppCtx, command: str | None = None, session_id: str = "default", account: str | None = None,
    partition: str | None = None, nodes: int | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, whole_node: bool | None = None, walltime: str | None = None, array: str | None = None,
    depends_on: list[str] | None = None, adopt: str | None = None, envelope: dict | None = None,
    confirm_spend: bool = False, exclude_jobs: list[str] | None = None, env: Any = None, *, agent: Agent = IMPLICIT,
) -> JobStatus:
    if _no_facility_bound(app):
        return JobStatus(phase="refused", reason="no facility connected", notice=_no_facility_notice(app))
    if app.state.endpoint_id is None and facility_caps(app).supports_direct_jobs:
        # the free login shape the job is written and sent over (the env's note is this tool's answer's: `_say_env`)
        st = await bring_up._ensure_endpoint_up(app, "login", say_env=False)
        if st.status not in ("up", "provisioning") or app.state.endpoint_id is None:
            down = f"The login shape is not up ({st.status}): {st.notice or ''}".strip()
            return _say_env(app, JobStatus(phase="refused", reason="login shape", notice=down))
    if app.state.endpoint_id is not None and facility_caps(app).can_meter_scheduler:
        # an earlier server's blocks, read before the meter names what it counts (as open_campaign does): each is
        # hpc-bridge's own, never "not started by hpc-bridge" (review round 1, S2); a ledger read when none is open
        await earlier.refresh(app, app.state.endpoint_id, commands._login_runner(app))
    out = await sched_jobs.submit_job(
        app, command=command, session_id=session_id, account=account, partition=partition, nodes=nodes, cores=cores,
        memory_gb=memory_gb, gpus=gpus, whole_node=whole_node, walltime=walltime, array=array,
        depends_on=depends_on, adopt=adopt, envelope=envelope, confirm_spend=confirm_spend,
        exclude_jobs=exclude_jobs, env=env, agent_id=agent.consent)
    _say_env(app, out)
    envs.mark_said(app, out.notice)   # the install warning: said once, by the answer that carries it (R2-S10)
    return out


# ---- batch phase 3a: open_campaign, campaign pools on an endpoint hpc-bridge stood up (work_queue; §7, §10) ---

@sched_channel.counts_call("open_campaign", lambda exc, app, *_a, **_kw: CampaignResult(
    phase="busy", reason=sched_channel.CALL_IN_FLIGHT, notice=f"Not opened, and not refused: {exc}."), binds=True)
async def _open_campaign(app: AppCtx, pool: Any = None, envelope: Any = None, confirm_spend: bool = False,
                         campaign_id: str | None = None, exclude_jobs: Any = None, *,
                         agent: Agent = IMPLICIT) -> CampaignResult:
    # an earlier server's blocks: read before
    if app.state.endpoint_id is not None and facility_caps(app).can_meter_scheduler:
        await earlier.refresh(app, app.state.endpoint_id, commands._login_runner(app))
    out = await work_queue.open_campaign(app, pool=pool, envelope=envelope, confirm_spend=confirm_spend,
                                      campaign_id=campaign_id, agent_id=agent.consent, exclude_jobs=exclude_jobs)
    if out.phase == "needs_confirmation" and (beside := earlier.campaign_note(app)):
        out.notice = beside + (out.notice or "")
    return calls._said_landed(app, out)


def _report_setting(app: AppCtx) -> issue_report.Setting:
    """What a report says of the session beside its records: the bound facility (its key, never as a call typed it)
    and whether it is a registry id (`public`: a facility the user registered themselves is `<facility>` in the body),
    the login host the registry publishes for it, the route in words, its scheduler, each block as this process last
    knew it (`_standing_block`: nothing is asked), and the reach and steward flags."""
    if _no_facility_bound(app):
        return issue_report.Setting(reach=app.reach, stewards=app.stewards)
    key, entry = facility_key(app), app.bound_entry
    # public by provenance: the bound entry came from the registry (a session entry's facility_key is SESSION_KEY,
    # whether its bring-up held, was proven, cached or failed), or the startup pin resolved in the registry
    byo = {*app.session_facilities, *app.failed_details, *app.pending_facility_cache, *app.from_cache}
    if entry is not None:
        public = getattr(entry, "facility_key", SESSION_KEY) != SESSION_KEY and entry.id not in byo
    else:
        public = app.pinned_machine is not None and key not in byo
    hosts = (str(entry.ssh_host),) if public and entry is not None and entry.ssh_host else ()
    if facility_caps(app).facility_endpoint:
        route = "the facility's own endpoint, compute only"
    elif facility_ssh(app).target is not None:
        route = "an endpoint hpc-bridge stood up over SSH"
    else:
        route = "a local endpoint"
    return issue_report.Setting(facility=key, public=public, public_hosts=hosts, route=route,
                                scheduler=scheduler_of(app),
                                blocks=tuple((s, calls._standing_block(app, s)) for s in sorted(app.shapes)),
                                reach=app.reach, stewards=app.stewards)


# ---- one tool call -------------------------------------------------------------------------------------------------

_CURRENT: contextvars.ContextVar[ToolCall | None] = contextvars.ContextVar("hpcb_tool_call", default=None)


def current_call() -> ToolCall | None:
    """The tool call this task is answering (`Core.call`), for what is said around its answer: a headline's facility."""
    return _CURRENT.get()


def new_request() -> None:
    """A request begins in this task and has made no tool call yet (one task may serve several requests in turn)."""
    _CURRENT.set(None)


def _home_of(app: AppCtx, ident: str) -> FacilityContext | None:
    """The facility of the session that something of ours with this id is on: a task (by our id or Globus's) by the
    facility that holds its handle, else, as a batch, job, envelope, campaign, swarm or swarm node, by the endpoint and
    facility of its record — a batch's, else by who runs it (its facility was renamed, its endpoint is gone). None: no
    such id, or its facility is not connected."""
    for view in app.views():
        if ident in view.tasks or any(getattr(h.future, "task_id", None) == ident for h in view.tasks.values()):
            return view.here
    led = ledger_session.ledger_if_it_opens(app)
    if led is None:
        return None
    try:
        rec: dict[str, Any] | None
        if ident.startswith("camp-"):
            rec = led.campaign(ident)
        elif ident.startswith("swm-"):
            rec = led.swarm(ident)
        elif ident.startswith(("job-", "env-")):
            job = led.job(ident) if ident.startswith("job-") else {"envelope_id": ident}
            rec = led.envelope(str(job["envelope_id"])) if job is not None else None
        elif ledger_session.is_task_uuid(ident):   # a Globus task id: a command's, or a batch row's
            row = led.task_by_tid(ident)
            rec = led.batch(str(row["batch_id"])) if row is not None else led.itask(ident)
        elif ident.startswith("hnd-"):   # a swarm node's handle, or a command's on it (`hnd-….n`): its swarm's
            node = led.swarm_handle(ident.partition(".")[0])
            rec = led.swarm(str(node["swarm_id"])) if node is not None else None
        else:
            rec = led.batch(ident) if led.has_batch(ident) else None
    except LedgerError:
        return None
    home = view_of(app, rec.get("endpoint_id"), rec.get("facility")) if rec is not None else None
    home = home or next((view for view in app.views() if ident in view.batches), None)
    return home.here if home is not None else None


def _failure(tool: str, exc: Exception) -> tuple[str, str]:
    """(reason, notice) of a tool call that failed: one sent to the wrong facility is refused in its own words."""
    if isinstance(exc, OtherFacility):
        return "other_facility", f"Refused: {exc}"
    why = f"{type(exc).__name__}: {exc}"
    return why, f"{tool} failed: {why}"


def _says_its_facility(tool: _Tool) -> _Tool:
    """A ToolCall method whose notice ends by naming the facility it is for, when a call of this agent that names none
    is for another: the calls a notice suggests are written without `facility=`, and one made as it is written — a
    confirm_spend=True among them — would go to that other one."""
    @functools.wraps(tool)
    async def answered(self: ToolCall, *args: Any, **kwargs: Any) -> Any:
        res = await tool(self, *args, **kwargs)
        if res.notice and self.app.call.named is not None and default_facility(self.app) is not self.app.here:
            key = facility_key(self.app)
            res.notice += f" This is about {key}: give each call it suggests facility={key!r}."
        return res
    return cast("_Tool", answered)


class ToolCall:
    """One tool call, whichever transport brought it: who makes it (`agent`), and the session as the call sees it
    (`app`), on one facility from its entry to its end. Each method is one tool: its arguments, and the answer an agent
    reads. A failure is an answer too (`failed`, `refused`), never an exception."""

    def __init__(self, app: AppCtx, agent: Agent) -> None:
        self.app = app
        self.agent = agent

    def _on(self, *idents: object) -> AppCtx:
        """The session on the facility this call acts on: the one that the first of `idents` we know (a task, batch,
        job, envelope, campaign, swarm or node id) is on — an id says which facility a call that names none means —,
        else the one it named, else its agent's default, which that agent's calls then stay on when another agent
        connects elsewhere. Raises OtherFacility for a call that named another facility than its id's."""
        for ident in idents:
            home = _home_of(self.app, ident) if isinstance(ident, str) else None
            if home is None:
                continue
            if home is not self.app.here:
                if self.app.call.named is not None:
                    raise OtherFacility(str(ident), home.key, self.app.here.key)
                self.app = self.app.on(home)
                self.app.call.named = home.key
            break
        call, here = self.app.call, self.app.here
        # (nothing chosen yet: the first connect's, whoever makes it; an agent nobody named: always the last connect's)
        if call.named is None and call.agent and not here.implicit:
            self.app.default_of[call.agent] = here
            self.app.default_of.setdefault(call.agent_scope, here)
        return self.app

    def _shell_failure(self, tool: str, exc: Exception) -> ShellOutcome:
        """The answer of a shell tool that raised: refused where its id was sent to the wrong facility, else failed."""
        if isinstance(exc, OtherFacility):
            reason, notice = _failure(tool, exc)
            return calls._refused_shell(self.app, DEFAULT_SHAPE, notice, reason)
        return _error_outcome(exc)

    # -- signing in and connecting

    async def authenticate(self, force: bool = False, mode: LoginMode | None = None,
                           stewards: bool = False) -> LoginStatus:
        if (no := swarm.sign_in_refusal(self.app, self.agent)) is not None:
            return LoginStatus(phase="failed", notice=no[1])
        return await login_gate._authenticate(self.app, force=force, mode=mode, stewards=stewards)

    async def complete_login(self, code: str, stewards: bool | None = None) -> LoginStatus:
        if (no := swarm.sign_in_refusal(self.app, self.agent)) is not None:
            return LoginStatus(phase="failed", notice=no[1])
        return await login_gate._complete_login(self.app, code, stewards=stewards)

    async def complete_preauth(self, code: str, facility: str | None = None) -> PreauthStatus:
        if (no := swarm.sign_in_refusal(self.app, self.agent)) is not None:
            return PreauthStatus(phase="failed", notice=no[1])
        return await _complete_preauth(self.app, code, facility)

    async def connect_facility(self, facility: str, ssh_host: str | None = None,
                               details: FacilityDetails | None = None,
                               route: str | None = None) -> ConnectFacilityResult:
        if (no := swarm.sign_in_refusal(self.app, self.agent)) is not None:
            return ConnectFacilityResult(phase="failed", reason=no[0], facility=facility, notice=no[1])
        self.app.call.tells_spend = calls._may_know_the_spend(self.app, self.agent)
        res = await _connect_facility(self.app, facility, ssh_host=ssh_host, details=details, route=route)
        if self.app.call.bound is not None:   # what is said around the answer is of the facility it bound
            self.app = self.app.on(self.app.call.bound)
            calls.note_stated(self.app, self.agent, res.block)
        return res

    # -- the endpoint and its blocks

    @calls._fills_spend
    @_says_its_facility
    async def ensure_endpoint_up(
        self, shape: str = DEFAULT_SHAPE, partition: str | None = None, confirm_spend: bool = False,
        account: str | None = None, cores: int | None = None, memory_gb: float | None = None, gpus: int | None = None,
        nodes: int | None = None, whole_node: bool | None = None, walltime: str | None = None,
        env: EnvRequest | None = None, wait_s: float = 0.0,
    ) -> EndpointStatus:
        app, agent = self._on(), self.agent
        got = await calls._swarm_refusal(app, agent)
        if got is not None and (shape == DEFAULT_SHAPE or got[0] == "swarm_lead"):
            # a swarm is open: a billed block is not this agent's to start (nor a lead's to bring any endpoint up)
            return calls._refused_endpoint(app, got[1], got[0])
        t0 = time.monotonic()
        first = await bring_up._ensure_endpoint_up(app, shape, partition, confirm_spend, account, cores, memory_gb,
                                                   gpus, nodes, whole_node, env=env, agent=agent, walltime=walltime)
        out = await bring_up._wait_for_block(app, shape, first, started=t0, wait_s=wait_s, agent=agent)
        # the login node up: what of hpc-bridge's runs there, from one read (the value-study pilot, 2026-12-16)
        return await commands._with_footprint(app, out) if shape == "login" and out.status == "up" else out

    @calls._fills_spend
    async def stop_endpoint(self, jobs: Ending = None, campaigns: Ending = None,
                            swarms: Ending = None) -> EndpointStatus:
        # with the reach tools off, reach work another session left open is named after the answer (hpc_bridge.reach),
        # then what this session has up on its other facilities (hpc_bridge.elsewhere)
        return self._with_the_rest(await self._stopped(jobs, campaigns, swarms))

    def _with_the_rest(self, st: EndpointStatus) -> EndpointStatus:
        """A stop's or a teardown's answer, with what it did not touch. One refused at its door is left as it is: that
        is not a worker's to know."""
        return st if st.status == "refused" else elsewhere.name_on(self.app, with_open_work(self.app, st))

    @_says_its_facility
    async def _stopped(self, jobs: Ending, campaigns: Ending, swarms: Ending) -> EndpointStatus:
        app = self._on()
        if (no := stopping._not_a_workers(app, self.agent, "stop")) is not None:
            return no
        t0, began = time.monotonic(), time.time()

        async def with_footprint(st: EndpointStatus) -> EndpointStatus:
            if st.status not in ("down", "draining"):
                return st
            # what the stop LEAVES on the login node (the endpoint stays there for reuse), from one fresh read there:
            # the agent says it as measured, never "a small process" (the value-study pilot, 2026-12-16) — within what
            # is left of the stop's own budget, else what is held (review round 1 of #386, F2)
            left_s = stopping.STOP_BUDGET_S - (time.monotonic() - t0) - 5.0
            if left_s < 1.0:
                return await commands._with_footprint(app, st, left=True, wait=False, since=began)
            return await commands._with_footprint(app, st, left=True, fresh=True,
                                                  bound=min(commands.FOOTPRINT_WAIT_S, left_s), since=began)

        return await stopping._stop_endpoint(app, jobs, campaigns, swarms, agent=self.agent, then=with_footprint)

    @calls._fills_spend
    async def teardown_endpoint(self, jobs: Ending = None, campaigns: Ending = None,
                                swarms: Ending = None) -> EndpointStatus:
        return self._with_the_rest(await self._torn_down(jobs, campaigns, swarms))

    @_says_its_facility
    async def _torn_down(self, jobs: Ending, campaigns: Ending, swarms: Ending) -> EndpointStatus:
        app = self._on()
        if (no := stopping._not_a_workers(app, self.agent, "teardown")) is not None:
            return no
        return await stopping._teardown_endpoint(app, jobs, campaigns, swarms, agent=self.agent)

    # -- commands and files

    @_says_its_facility
    async def transfer_file(self, direction: transfer.Direction, local_path: str, remote_path: str,
                            overwrite: bool = False) -> TransferResult:
        return await transfer.transfer_file(self._on(), self.agent, direction, local_path, remote_path, overwrite)

    @_says_its_facility
    async def login_shell(self, command: str) -> LoginShellResult:
        return dispatch.for_agent(await commands._login_shell(self._on(), command, self.agent))

    @calls._fills_spend
    @_says_its_facility
    async def run_shell(self, command: str, session_id: str = "default", shape: str = DEFAULT_SHAPE,
                        confirm_spend: bool = False, node: str | None = None,
                        wait_s: float | None = None) -> ShellOutcome:
        agent = self.agent
        try:
            app = self._on(node)
            if node is not None:
                return await swarm_nodes.node_shell(app, agent, node, command, session_id, shape, confirm_spend, wait_s)
            if (got := await calls._swarm_door(app, agent, command, shape, confirm_spend)) is not None:
                return calls._refused_shell(app, shape, got[1], got[0])   # a billed path in a swarm: refused at once
            if agent.foreign(session_id):
                return calls._foreign_session_outcome(app, shape)
            # cut only here (`for_agent`: each stream's marked end): _run_shell's own callers read it whole
            return dispatch.for_agent(await commands._run_shell(
                app, command, calls._agent_session(agent, session_id), shape, agent_call=True,
                confirm_spend=confirm_spend, agent=agent, sync_wait=commands.bounded_wait(wait_s)))
        except Exception as exc:  # noqa: BLE001
            return self._shell_failure("run_shell", exc)

    @calls._fills_spend
    @_says_its_facility
    async def poll_task(self, task_id: str, wait: float = 0.0) -> ShellOutcome:
        try:
            on_node = isinstance(task_id, str) and task_id.startswith("hnd-")   # a swarm node's (run_shell(node=…))
            # (before the call is taken to the command's facility, or anything of it is read)
            if not on_node and (no := waits.poll_refusal(self.app, self.agent, task_id)) is not None:
                return calls._refused_shell(self.app, DEFAULT_SHAPE, no[1], no[0])
            app = self._on(task_id)
            if on_node:
                return await swarm_nodes.poll(app, self.agent, task_id, wait)
            return dispatch.for_agent(await commands._poll_task(app, task_id, wait, work_queue.collect_now))
        except Exception as exc:  # noqa: BLE001
            return self._shell_failure("poll_task", exc)

    @calls._fills_spend
    @_says_its_facility
    async def reset_session(self, session_id: str = "default", shape: str = DEFAULT_SHAPE) -> ShellOutcome:
        app, agent = self._on(), self.agent
        try:
            got = await calls._swarm_refusal(app, agent)
            if got is not None and (shape == DEFAULT_SHAPE or got[0] == "swarm_lead"):
                # the block's session needs the block: refused at once (and a lead runs nothing on the login node)
                return calls._refused_shell(app, shape, got[1], got[0])
            if agent.foreign(session_id):
                return calls._foreign_session_outcome(app, shape)
            return dispatch.for_agent(await commands._reset_session(
                app, calls._agent_session(agent, session_id), shape, agent_call=True, agent=agent))
        except Exception as exc:  # noqa: BLE001
            return _error_outcome(exc)

    # -- batches, jobs, campaigns and swarms

    @calls._fills_spend
    @_says_its_facility
    async def run_batch(
        self, command: str | None = None, rows: list[Any] | None = None, task_walltime_s: float | None = None,
        results_dir: str | None = None, session_id: str = "default", shape: str = DEFAULT_SHAPE,
        idempotent: bool = False, confirm_spend: bool = False, batch_id: str | None = None, cores: int | None = None,
        memory_gb: float | None = None, gpus: int | None = None, concurrency: int | None = None,
        pin: bool | None = None, pilot: int = 0, env: EnvRequest | None = None, campaign_id: str | None = None,
    ) -> BatchStatus:
        try:
            app, agent = self._on(batch_id, campaign_id), self.agent
            if (got := await calls._swarm_refusal(app, agent)) is not None:
                return BatchStatus(phase="refused", reason=got[0], notice=got[1])
            if agent.foreign(session_id):
                return BatchStatus(phase="refused", reason="session_of_another_agent", notice=calls._FOREIGN_SESSION)
            return await _run_batch(
                app, command, rows, task_walltime_s, results_dir, calls._agent_session(agent, session_id), shape,
                idempotent, confirm_spend, batch_id, cores, memory_gb, gpus, concurrency, pin, pilot, env, campaign_id,
                agent=agent)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("run_batch", exc)
            return BatchStatus(phase="refused", reason=reason, notice=notice)

    @_says_its_facility
    async def submit_job(
        self, command: str | None = None, session_id: str = "default", account: str | None = None,
        partition: str | None = None, nodes: int | None = None, cores: int | None = None,
        memory_gb: float | None = None, gpus: int | None = None, whole_node: bool | None = None,
        walltime: str | None = None, array: str | None = None, depends_on: list[str] | None = None,
        adopt: str | None = None, envelope: EnvelopeRequest | None = None, confirm_spend: bool = False,
        exclude_jobs: list[str] | None = None, env: EnvRequest | None = None,
    ) -> JobStatus:
        app, agent = self._on(), self.agent
        try:
            if (got := await calls._swarm_refusal(app, agent)) is not None:
                return JobStatus(phase="refused", reason=got[0], notice=got[1])
            if agent.foreign(session_id):
                return JobStatus(phase="refused", reason="session_of_another_agent", notice=calls._FOREIGN_SESSION)
            return await _submit_job(
                app, command, calls._agent_session(agent, session_id), account, partition, nodes, cores, memory_gb,
                gpus, whole_node, walltime, array, depends_on, adopt,
                envelope.model_dump() if envelope is not None else None, confirm_spend, exclude_jobs, env, agent=agent)
        except Exception as exc:  # noqa: BLE001
            return JobStatus(phase="refused", reason=f"{type(exc).__name__}: {exc}"[:200],
                             notice=f"submit_job failed: {type(exc).__name__}: {exc}"[:400])

    @calls._fills_spend
    async def status(self, id: str | None = None, detail: str = "summary", offset: int = 0,  # noqa: A002
                     limit: int = 50, wait_s: float = 0.0, facility: str | None = None,
                     active_only: bool = False) -> BatchStatus:
        try:   # (detail="services": the id does not choose the facility, as in node_telemetry; nor does one that is
            # none of a swarm's worker's: the answer would say that it exists, and where)
            blind = detail == "services" or (bool(id) and waits.outside(self.app, self.agent, str(id)))
            return await _status(self._on() if blind else self._on(id), id, detail, offset, limit,
                                 wait_s, facility, active_only, agent=self.agent)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("status", exc)
            return BatchStatus(batch_id=id, phase="refused", reason=reason, notice=notice)

    async def node_telemetry(self, id: str | None = None, facility: str | None = None,  # noqa: A002
                             hours: float = 1.0, detail: str = "summary", offset: int = 0,
                             limit: int = 16) -> TelemetryView:
        try:   # (the id does not choose the facility here: to do so would tell a swarm's worker that the id exists)
            return await telemetry_view.answer(self._on(), self.agent, id=id, facility=facility, hours=hours,
                                               detail=detail, offset=offset, limit=limit)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("node_telemetry", exc)
            return TelemetryView(phase="refused", reason=reason[:200], notice=notice[:400])

    @calls._fills_spend
    async def wait_for(self, ids: list[str], wait_s: float = 60.0) -> WaitResult:
        try:   # (no id chooses the facility, as in node_telemetry)
            return await waits.wait_for(self._on(), self.agent, ids, wait_s, home=_home_of)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("wait_for", exc)
            return WaitResult(phase="refused", reason=reason[:200], notice=notice[:400])

    async def cancel(self, id: str, mode: str = "drain") -> CancelResult:  # noqa: A002
        try:
            app = self._on() if _not_its_to_end(self.app, self.agent, id) is not None else self._on(id)
            return await _cancel(app, id, mode, agent=self.agent)
        except Exception as exc:  # noqa: BLE001
            return CancelResult(id=str(id), status="refused", notice=_failure("cancel", exc)[1])

    @_says_its_facility
    async def open_campaign(self, pool: CampaignPool | None = None, envelope: EnvelopeRequest | None = None,
                            confirm_spend: bool = False, campaign_id: str | None = None,
                            exclude_jobs: list[str] | None = None) -> CampaignResult:
        try:
            app = self._on(campaign_id)
            if (got := await calls._swarm_refusal(app, self.agent)) is not None:
                return CampaignResult(phase="refused", reason=got[0], notice=got[1])
            return await _open_campaign(
                app, pool.model_dump(exclude_none=True) if pool is not None else None,
                envelope.model_dump(exclude_none=True) if envelope is not None else None, confirm_spend, campaign_id,
                exclude_jobs, agent=self.agent)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("open_campaign", exc)
            return CampaignResult(phase="refused", reason=reason.partition(":")[0][:80], notice=notice[:400])

    @_says_its_facility
    async def open_swarm(self, **request: Any) -> SwarmResult:
        try:
            return await swarm.open_swarm(self._on(request.get("swarm_id")), self.agent, **request)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("open_swarm", exc)
            return SwarmResult(phase="refused", reason=reason.partition(":")[0][:80], notice=notice[:400])

    async def assign_node(self, swarm_id: str, worker: str) -> NodeResult:
        try:
            return await swarm_nodes.assign(self._on(swarm_id), self.agent, swarm_id, worker)
        except Exception as exc:  # noqa: BLE001
            reason, notice = _failure("assign_node", exc)
            return NodeResult(phase="refused", reason=reason.partition(":")[0][:80], notice=notice[:400])

    async def report_issue(self, *, tools: tuple[str, ...], **report: Any) -> IssueDraft:
        """`tools`: the names of the server's tools, which a report may show."""
        try:
            setting = _report_setting(self.app)
            # what the session knows is read here, on the loop (the ledger's connection is its thread's); the draft —
            # its patterns, its file — runs in a thread, so no input can hold up the server. Nothing runs a command.
            known, recent = issue_report.known_values(self.app, setting), list(self.app.recent_calls)
            return await asyncio.to_thread(functools.partial(
                issue_report.draft, setting=setting, tools=tools, known=known, recent=recent, **report))
        except Exception as exc:  # noqa: BLE001
            return IssueDraft(phase="refused", notice=f"report_issue failed: {type(exc).__name__}: {exc}"[:400])


# ---- the server without its transport ------------------------------------------------------------------------------

_LOOKING = "look at the session's own blocks"   # `Core.look_at_blocks`' kind among the background work
_WORK_S = 3600.0   # how long background work counts with no block to run on any more (`Core.obligations`)


def _by_the_ledger(count: Callable[[], int]) -> int:
    """`count`, for `Core.obligations`. While another process writes to the ledger it is not known, which is not none:
    one. A ledger that cannot be read at all (a damaged file) holds nothing this process could look after: none, or
    the process would never end for it."""
    try:
        return count()
    except (LedgerError, sqlite3.Error) as exc:
        return int(isinstance(exc, LedgerBusy) or _busy(exc) is not None)


def _can_run(driver: BlockDriver) -> bool:
    return driver.gone() is None and not driver.outlived()


class Core:
    """One hpc-bridge session from its start to its shutdown: its facilities, its ledger and its background tasks (all
    on `app`), and the entry of every tool call (`call`). It starts with one client (`app.client`) and may serve more at
    once (`new_client`): they share all of that, and each keeps its own defaults, proposals and yeses
    (`context.ClientCtx`). server.py puts it on MCP; nothing here knows of MCP."""

    def __init__(self, app: AppCtx) -> None:
        self.app = app
        self._ran_at = -math.inf   # when `obligations` last saw something out on a facility (time.monotonic)

    @classmethod
    async def start(cls, *, reach: bool, stewards: bool, telemetry: bool) -> Core:
        """A session bound to what the environment pins (HPC_BRIDGE_MACHINE, or an endpoint of the user's own), else to
        nothing yet. `reach`, `stewards`, `telemetry`: what the server was started with (config)."""
        manager = FacilityManager()
        try:
            facility = await binding.make_facility(manager)
            endpoint_id = config._env_endpoint_id()  # HPC_BRIDGE_ENDPOINT_ID: dispatch there, never provision one
        except Exception as exc:  # noqa: BLE001 - a config error must NOT brick the MCP server at boot
            # (a startup crash = the agent silently sees no tools). Start unbound and let the
            # catalog tools surface/bind: list_facilities / connect_facility.
            print(
                f"hpc-bridge: facility setup failed at startup ({type(exc).__name__}: {exc}); starting "
                "unbound — use list_facilities / connect_facility to bind a machine.",
                file=sys.stderr,
            )
            # Unbound means unbound: no facility AND no endpoint. HPC_BRIDGE_ENDPOINT_ID may be the very UUID the failed
            # pin refused (a MEP entry's conflict) — dispatching to it, or stop/teardown acting on it, would be a silent
            # guess.
            facility, endpoint_id = binding._default_local_facility(unbound=True), None
            manager.pin = None
        pin = manager.pin
        app = AppCtx(
            facility=bind_facility(facility, stewards),   # its blocks' block memory: stewards on only
            profile=Profile(mode=config._env_mode()),  # type: ignore[arg-type]
            state=EndpointState(endpoint_id=endpoint_id),
            scratch_root=binding._resolve_scratch_root(facility),
            charge_factor=config.charge_factor(),
            login_flow=LoginFlow(),
            exchange_flow=LoginFlow(exchange=True),   # the stewards' optional consent: asked once, never in the login
            facility_manager=manager,
            # what a startup pin settled: its default terms (registry or preset), its facility key however
            # HPC_BRIDGE_MACHINE spelled it, a facility endpoint's personal route where it has one, and its route as the
            # client's choice (a connect is not asked). None unpinned, or for a pin that failed.
            terms_origin=pin.origin if pin else None,
            pinned_machine=pin.entry.id if pin else None,
            personal_route=pin.offer if pin else None,
            route_chosen=manager.pinned_route,
            reach=reach,
            stewards=stewards,
            telemetry=telemetry,
        )
        return cls(app)

    def new_client(self, *, reach: bool | None = None, envelope_max: str | None = None) -> ClientCtx:
        """Another client of this session, until `release_client`. It starts on the facility the server started on, with
        the route a pin of that one settled, and nothing connected, proposed or approved. `reach`: whether it has the
        tools that start reach work (default: as `app.client`). `envelope_max`: its own HPC_BRIDGE_ENVELOPE_MAX, "" for
        no ceiling (default: this process's)."""
        app = self.app
        client = ClientCtx(client_key=f"{CLIENT_PREFIX}{secrets.token_hex(4)}", envelope_max=envelope_max,
                           last_connected=app.facility_manager.start(), route_chosen=app.facility_manager.pinned_route,
                           reach=app.reach if reach is None else reach)
        app.clients.append(client)
        return client

    def release_client(self, client: ClientCtx) -> None:
        """`client` is gone; the session goes on. What it started runs on and is looked after as before: its blocks, its
        jobs, its swarms, and its batches on the block they have. Its yeses end with it, as a session's do when its
        server stops: its campaigns admit nothing more, its batches start no other block, and an envelope of its jobs is
        offered again to who asks next. What the facilities keep of the terms and quotes it was shown goes too. Nothing
        for a client released before."""
        app, key = self.app, client.client_key
        if client not in app.clients:
            return
        app.clients.remove(client)
        app.left_tokens.add(client.session_token)
        work_queue.withdraw_next_blocks(app, client)
        if key:
            # `ShapeRuntime.confirmed_by` keeps its key: a yes with nobody named there reads as the first client's own
            # (`yes_covers`)
            for context in app.facility_manager.contexts:
                context.stated_terms.pop(key, None)
                for told in (context.batch_quoted, context.earlier_told):
                    told.difference_update([entry for entry in told if entry[0] == key])
        if client.last_connected is not None:
            app.facility_manager.leave(client.last_connected)

    def for_client(self, client: ClientCtx) -> Core:
        """This session as `client` calls it: `call` is that client's where it names none."""
        return Core(self.app.for_client(client))

    def call(self, agent: Agent = IMPLICIT, facility: str | None = None, *, client: ClientCtx | None = None
             ) -> ToolCall:
        """A tool call's entry, `client`'s (default: this view's own): on `facility` as the call named it — default: the
        facility of its agent's calls that name none (`default_facility`), which another agent's connect_facility never
        moves. Raises UnknownFacility for one that is not connected: nothing ran."""
        app = self.app if client is None else self.app.for_client(client)
        agent = replace(agent, client=app.client_key)
        chat = agent.consent
        who = agent.name or (chat if agent.root else "")   # ("": nothing says which agent it is)
        context = (default_facility(app.for_call(chat, agent=who)) if facility is None
                   else app.facility_manager.find(facility))
        call = ToolCall(app.for_call(chat, context, agent=who), agent)
        call.app.call.named = context.key if facility is not None else None
        _CURRENT.set(call)
        return call

    def obligations(self) -> dict[str, int]:
        """What this process still looks after, by kind, with how many of each: compute blocks up or on their way,
        commands out, the swarms it runs, campaigns with something out, jobs being submitted, and background work with
        an end of its own (a batch's loop, a teardown). Empty: it can end with nothing cut short. A job `submit_job` has
        submitted is none: it runs without a server, and the next one reads of it in the ledger.

        Each stops counting by the clock, whatever nobody can read any more. Nothing brings a block up with no client:
        the yes to a batch's next block, and a campaign's, go with the client that gave them. So a campaign counts for
        what it has out, and background work for as long as a block can run and _WORK_S after, or after it began: what
        still waits then waits for an answer that will not come (a command's or a batch row's, from a block whose end
        the expired sign-in hides)."""
        app, views = self.app, self.app.views()
        n: Counter[str] = Counter()
        n["compute block"] = sum(_by_the_ledger(functools.partial(warmth.block_stands, v, shape, rt))
                                 for v in views for shape, rt in v.shapes.items())
        n["block being given up"] = sum(_by_the_ledger(functools.partial(_can_run, d))
                                        for v in views for d in v.leaving)
        n["campaign"] = _by_the_ledger(functools.partial(work_queue.campaigns_out, app))
        now = time.monotonic()
        if n.total():
            self._ran_at = now
        n.update(kind for kind in app.reconciler.finite(math.inf if now - self._ran_at < _WORK_S else _WORK_S)
                 if kind not in (_LOOKING, "campaign"))   # (a campaign's loop goes on until it is closed)
        n["command"] = sum(not (h.future.done() or warmth._overdue(h) or (h.block is not None and h.block.over()))
                           for v in views for h in v.tasks.values())
        n["job being submitted"] = len(app.jobs_admitting)
        n["swarm"] = _by_the_ledger(lambda: 0 if (led := ledger_session.ledger_if_any(app)) is None else
                                    len(led.swarms_run_by(ledger_session.owner_of(app))))
        return {kind: many for kind, many in sorted(n.items()) if many}

    def look_at_blocks(self) -> None:
        """Ask, in the background, what became of the blocks that are jobs of hpc-bridge's own. While no client calls,
        nothing else does, and a block that gave itself back would count as up for good (`obligations`). A look
        submits nothing, and is no command on the block: it does not keep it from going idle."""
        held = [rt.block.driver for v in self.app.views() for shape, rt in v.shapes.items()
                if rt.block.driver is not None
                and _by_the_ledger(functools.partial(warmth.block_stands, v, shape, rt))]
        if held and not self.app.reconciler.running(_LOOKING):
            async def look() -> None:
                for driver in held:
                    await driver.advance()

            self.app.reconciler.start_or_none(_LOOKING, look(), context=sched_channel.detached_context())

    async def close(self) -> None:
        """The server is going away: the background tasks end, then the runners close. What was sent runs on: the next
        server collects it from the ledger."""
        app = self.app
        bound = app.views()
        await app.reconciler.close()
        for view in bound:
            view.tasks.clear()  # drop any live poll handles — their blocks are going away with the process
        held = [rt.runner for view in bound for rt in view.shapes.values()]
        held += [*(view.env_runner for view in bound), *app.swarm_logins.values()]
        for runner in held:
            if runner is not None:
                runner.close()
        for view in bound:
            for q in (*view.batches.values(), *view.campaigns.values()):
                q.backend.close()
        if app.ledger is not None:
            app.ledger.close()
        if app.exchange is not None:   # last: one that does not answer takes its bound, and holds up nothing above
            await app.exchange.close()
