"""The server without its transport."""
from __future__ import annotations

import asyncio
import sys
from typing import Any

from . import (
    batch,
    binding,
    bring_up,
    calls,
    commands,
    connect,
    earlier,
    envs,
    governance,
    issue_report,
    login_gate,
    sched_channel,
    sched_jobs,
    stewards,
    swarm_nodes,
    warmth,
)
from . import pool as poolmode
from .agents import IMPLICIT, Agent
from .binding import (
    SESSION_KEY,
)
from .catalog.entry import CatalogSummary
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    _no_facility_bound,
    facility_caps,
    facility_key,
    facility_ssh,
    forget_preauth,
    preauths,
    scheduler_of,
)
from .models import (
    BatchStatus,
    CampaignResult,
    CancelResult,
    ConnectFacilityResult,
    EndpointStatus,
    FacilityDetails,
    JobStatus,
    PreauthStatus,
)
from .notices.connect import _no_facility_notice


async def _shutdown(app: AppCtx) -> None:
    """The server is going away: write what may still be queued on the bound endpoint to the record and wait (bounded)
    for every pending write — a server that starts again must see it (#24) — then close the runners."""
    eid = app.state.endpoint_id
    if eid is not None:
        warmth._persist_checks(app, eid)
    await warmth._flush_all(app, timeout=5.0)
    app.tasks.clear()  # drop any live poll handles — their blocks are going away with the process
    for rt in app.shapes.values():
        if rt.runner is not None:
            rt.runner.close()
    for run in list(app.batches.values()):   # sent batch tasks run on; the next server collects them from the ledger
        if run.loop is not None:
            run.loop.cancel()
        if run.runner is not None:
            run.runner.close()
    for live in list(app.campaigns.values()):   # a campaign's chunks run on; the next server asks before admitting
        if live.loop is not None:
            live.loop.cancel()
        if live.runner is not None:
            live.runner.close()
    loc = app.steward_local   # the stewards' rotation and the telemetry's loop: this process's tasks, ended with it
    for task in (getattr(loc, "telemetry", None), getattr(loc, "rotation", None)):
        if task is not None and not task.done():
            task.cancel()
    if app.ledger is not None:
        app.ledger.close()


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
    `facility`'s, else the only one waiting. Two waiting and none named: asked which — a code sent to the wrong
    facility is spent there, and counts as a failed login."""
    from . import preauth as _pre
    from .state import _state_dir

    waiting = preauths(app)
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
    route: str | None = None, *, agent: Agent = IMPLICIT,
) -> ConnectFacilityResult:
    """The connect flow lives in connect.py; this wrapper injects the login-shape runner (resolved from
    this module at call time, so a test that patches commands._run_shell reaches the allocation listing). At bind, the
    swarms' loop starts (swarm_nodes.ensure_loop: it reconciles every swarm an earlier process left, any facility), a
    bind with a login shape catches the facility up — every open job this ledger holds there read once, in the
    background, after this answer (governance.ensure_catch_up) —, the mailboxes of ended records an earlier process's
    stewards left are closed (stewards.close_ended), and the stewards' rotation starts (stewards.ensure_rotation: it
    ends at once with no open record to rotate for). A sleep
    since the last call renews the result streams first (warmth.note_wake; the next answer that carries session_spend
    says it). While another tool call on the session is in flight it answers busy and changes nothing; from its check
    to its end, a counted call that starts is refused (sched_channel.rebind_guard)."""
    with sched_channel.rebind_guard(app, "connect_facility", facility) as other:
        if other is not None:
            if connect.would_rebind(app, facility, ssh_host, details, route):   # local, no await: never stale
                sched_channel.hold_new_calls(app, "connect_facility", facility)
            return ConnectFacilityResult(phase="busy", reason=sched_channel.CALL_IN_FLIGHT, facility=facility,
                                         notice=f"Nothing was changed: {sched_channel.in_flight_words(other)}.")
        warmth.note_wake(app)
        res = await connect._connect_facility(app, facility, ssh_host, details, route=route,
                                              run_login=commands._login_runner(app))
        if getattr(res, "block", None) is not None:   # it states the facility's block terms to this agent: a yes
            app.yes_for.pop(agent.consent, None)   # held off for the last one: not asked again (round 2 of #380, F3)
        swarm_nodes.ensure_loop(app)
        if getattr(res, "phase", None) in ("needs_account", "provisioning"):   # bound, its login shape up or coming up
            governance.ensure_catch_up(app)   # every open job of this ledger here read once, in the background
        await stewards.close_ended(app, budget_s=calls.STEWARD_CLOSE_S)
        stewards.ensure_rotation(app)   # an earlier process's records still open here: their credential kept fresh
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


def _say_env(app: AppCtx, out: Any) -> Any:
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

    out = await batch.run_batch(app, ensure_up=ensure_up, command=command, rows=rows,
                                task_walltime_s=task_walltime_s, results_dir=results_dir, session_id=session_id,
                                shape=shape, idempotent=idempotent, confirm_spend=confirm_spend, batch_id=batch_id,
                                cores=cores, memory_gb=memory_gb, gpus=gpus, concurrency=concurrency, pin=pin,
                                pilot=pilot, env=env, campaign_id=campaign_id, agent_id=agent.consent)
    _say_env(app, out)
    envs.mark_said(app, out.notice)   # the install warning: said once, by the answer that carries it (R2-S10)
    return out


@calls._fills_spend
async def _status(app: AppCtx, id: str | None = None, detail: str = "summary", offset: int = 0,  # noqa: A002
                  limit: int = 50, wait_s: float = 0.0, facility: str | None = None,
                  active_only: bool = False, *, agent: Agent = IMPLICIT) -> BatchStatus:
    if id is None or id == "":   # no id: the ledger's listing — a read, which starts nothing
        # …and, the login node up on an endpoint hpc-bridge stood up over SSH, what of hpc-bridge's runs there (one
        # read on the free login shape, reused for a minute; never brought up for it)
        return await commands._with_footprint(app, batch.listing(app, offset=offset, limit=limit, facility=facility,
                                                        active_only=active_only), wait=False)
    if isinstance(id, str) and id.startswith("swm-"):   # swarm phase 3: its job and its nodes
        return await swarm_nodes.status(app, agent, id)
    if isinstance(id, str) and id.startswith(("job-", "env-")):   # batch phase 2a: Jobs mode and the envelope
        return await sched_jobs.status(app, id)
    if isinstance(id, str) and id.startswith("camp-"):   # batch phase 3a: a campaign
        return await poolmode.status_campaign(app, id)
    return await batch.status(app, id, detail=detail, offset=offset, limit=limit, wait_s=wait_s)


async def _cancel(app: AppCtx, id: str, mode: str = "drain", *,  # noqa: A002 - the tool's own name
                  agent: Agent = IMPLICIT) -> CancelResult:
    if isinstance(id, str) and id.startswith("swm-"):   # its coordinator ends the swarm (and its job)
        return await swarm_nodes.cancel_swarm(app, agent, id, mode)
    if isinstance(id, str) and id.startswith("hnd-"):   # a node given back (exactly a handle: never a task id)
        return await swarm_nodes.release(app, agent, id, mode)
    if isinstance(id, str) and id.startswith(("job-", "env-")):
        return await sched_jobs.cancel(app, id, mode)
    if isinstance(id, str) and id.startswith("camp-"):   # batch phase 3a: a campaign
        return await poolmode.cancel_campaign(app, id, mode)
    return await batch.cancel(app, id, mode=mode)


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


# ---- batch phase 3a: open_campaign, campaign pools on an endpoint hpc-bridge stood up (hpc_bridge.pool; §7, §10) ---

@sched_channel.counts_call("open_campaign", lambda exc, app, *_a, **_kw: CampaignResult(
    phase="busy", reason=sched_channel.CALL_IN_FLIGHT, notice=f"Not opened, and not refused: {exc}."), binds=True)
async def _open_campaign(app: AppCtx, pool: Any = None, envelope: Any = None, confirm_spend: bool = False,
                         campaign_id: str | None = None, exclude_jobs: Any = None, *,
                         agent: Agent = IMPLICIT) -> CampaignResult:
    # an earlier server's blocks: read before
    if app.state.endpoint_id is not None and facility_caps(app).can_meter_scheduler:
        await earlier.refresh(app, app.state.endpoint_id, commands._login_runner(app))
    out = await poolmode.open_campaign(app, pool=pool, envelope=envelope, confirm_spend=confirm_spend,
                                      campaign_id=campaign_id, agent_id=agent.consent, exclude_jobs=exclude_jobs)
    if out.phase == "needs_confirmation" and (beside := earlier.campaign_note(app)):
        out.notice = beside + (out.notice or "")
    if asked := login_gate.take_consent_note(app):   # its pool's placement asked the stewards' optional consent
        out.notice = f"{out.notice} {asked}" if out.notice else asked
    return out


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
