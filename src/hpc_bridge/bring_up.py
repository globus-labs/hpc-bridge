"""Bringing a shape up: ensure_endpoint_up's steps, its answers and the wait for a block (split from server.py,
consolidation Stage 7)."""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import inspect
import time
from collections.abc import Iterator
from typing import Any, Literal, NamedTuple

from . import (
    calls,
    connect,
    counterpart_driver,
    display,
    earlier,
    envs,
    governance,
    login_gate,
    queues,
    resources,
    sched_channel,
    scheduler_ops,
    spend_view,
    stewards,
    warmth,
)
from . import sizing as sz
from .agents import IMPLICIT, Agent
from .block_runner import BlockDriver
from .config import (
    PROVISION_GRACE_S,
    TRANSIENT_CONFLICT_LIMIT,
)
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    Block,
    ShapeRuntime,
    _no_facility_bound,
    facility_caps,
    facility_key,
    facility_meta,
    facility_uep,
    fixed_workers,
)
from .cost import (
    _billable,
    unstart_clock,
)
from .lifecycle import BlockState, ProvisionResult
from .login import NO_LOGIN, LoginNeededError
from .models import (
    NAME,
    BlockTerms,
    EndpointStatus,
)
from .notices.block import (
    MEP_UNSEEN_S,
    _allocating_notice,
    _billed_bounds_note,
    _dispatch_error_suffix,
    _held_off_notice,
    _logged_refusal_notice,
    _login_check_notice,
    _login_expired_notice,
    _no_account_notice,
    _rejected_notice,
    _spend_clock_note,
    _worker_notice,
)
from .notices.connect import _no_facility_notice
from .notices.earlier import _EARLIER_UNREAD
from .notices.phrases import (
    _hpc_bridge_error,
)
from .notices.spend import (
    _dropped_term_notice,
    _needs_account_notice,
    _needs_confirmation_notice,
    _rejected_switch_note,
    _switch_receipt,
    _terms_line,
    _yes_spent_notice,
)
from .resources import NODE_HOURS
from .runner import (
    HANDLES_UNREAD,
    _no_account_failure,
    _submit_rejected,
    broken_endpoint_env,
)
from .terms import (
    block_terms,
    size_key,
    size_refusal,
    terms_key,
    walltime_arg,
    walltime_refusal,
    with_default_gpus,
    with_terms,
)
from .warmth import (
    _apply_account,
    _apply_partition,
    _shape_reject,
    _shape_runtime,
)


@calls._fills_spend
async def _ensure_endpoint_up(
    app: AppCtx,
    shape: str = DEFAULT_SHAPE,
    partition: str | None = None,
    confirm_spend: bool = False,
    account: str | None = None,
    cores: int | None = None,
    memory_gb: float | None = None,
    gpus: int | None = None,
    nodes: int | None = None,
    whole_node: bool | None = None,
    *,
    recheck: bool = True,
    workers: int | None = None,
    env: Any = None,
    say_env: bool = True,
    agent: Agent = IMPLICIT,
    walltime: str | None = None,
) -> EndpointStatus:
    """ensure_endpoint_up, with the block as its check measured it from inside once it is up (`measured`, batch row
    sizing), and the session's env (`env`, block environments: hpc_bridge.envs). The env never changes the block's
    terms — a built env on the login node is free and activated per command, an existing one is a line run per command
    — so the block part answers as it would without it. Its order (review round 1): the env is CHECKED first (a refused
    one changes nothing in this call: `_dropped_term_status`) — after the shape and the facility are (a shape this
    facility does not serve, or no facility, is that answer, the env not looked at: S16). It is APPLIED after the block
    part — never when the block part refused the call's arguments and set nothing (S15, R2-S1: its explicit
    `_nothing_set`, whatever refused them — a size, a queue, a template, a partition change a running task holds, the
    envelope's admission), and only once the endpoint exists (S8: a build is never sent to no endpoint; one asked for
    before the endpoint stood up waits for the next call, which says so). A pending env whose build was lost is sent
    again on this ask, env omitted included (R2-S3); the install warning is marked said only with this answer
    (R2-S10). `agent` (swarm phase 2): the caller — a block whose yes does not cover it (another conversation's:
    `agents.yes_covers`) is a spend question for it (nothing set or started) unless this call carries its own yes,
    which is then recorded under its conversation (`Agent.consent`).

    When this agent's block admission met a re-bind to another facility (governance._changed_block: the yes it carried
    was for the facility it started on), the facility bound now gets a fresh proposal: until its terms have been stated
    to that agent — by a call without a yes, or by this one in its place — a yes of theirs for a billed block there is
    answered with those terms instead (`AppCtx.ask_again_on`, keyed by its conversation: `Agent.consent`; the follow-up
    PR's review rounds 2–3, item 5). Once stated, the user's yes starts the block."""
    start_key = facility_key(app)
    afresh = ""
    if confirm_spend and shape != "login" and app.ask_again_on.get(agent.consent) == start_key:
        confirm_spend = False
        afresh = (f"Not started: the last yes came under a block admission that was for another facility, and this is "
                  f"{start_key}'s block — ask the user about these terms, then call again with confirm_spend=True. ")
    if (shape == DEFAULT_SHAPE and not confirm_spend
            and (other := calls._agent_not_covered(app, shape, agent)) is not None):
        if app.ask_again_on.get(agent.consent) == start_key:   # this answer states the block's terms: the proposal
            del app.ask_again_on[agent.consent]   # owed is made — the user's next yes counts (review round 4, 1)
        out = calls._another_agents_yes_status(app, other)
        if afresh:
            out.notice = f"{afresh}{out.notice or ''}"
        return out
    since = time.monotonic()
    spec: envs.EnvSpec | None = None
    not_looked = ""
    if env is not None:
        if _no_facility_bound(app) or _shape_reject(app, shape):
            not_looked = " The env was not looked at."   # the block part below says why (S16)
        else:
            try:
                spec = envs.parse(env)
                if spec is not None and spec.kind != "none":
                    envs.delivery(spec, access=envs.access_of(app), client_python=envs.default_python())
            except envs.EnvRefusal as exc:
                async with app.lock:
                    refused = _dropped_term_status(app, shape, f"{exc}. Nothing in this call was set or started.")
                refused.env = envs.session_info(app)
                if refused.block is not None:
                    refused.block.env = refused.env
                return refused
    rt0 = app.shapes.get(shape)
    before = (rt0, rt0.spend_confirmed, rt0.block_epoch) if rt0 is not None else None
    yes = _Yes(stops=app.compute_stops)
    try:
        with _on_its_way(app, yes, carried=confirm_spend and shape == DEFAULT_SHAPE):
            st = await _ensure_up_once(app, shape, partition, confirm_spend, account, cores, memory_gb, gpus, nodes,
                                       whole_node, recheck=recheck, workers=workers, walltime=walltime, agent=agent,
                                       yes=yes)
            if (unread := app.shapes.get(shape)) is not None and unread.earlier_unread:
                # the bring-up learnt an endpoint whose record no read of this process covers: read now (off the lock),
                # and this yes decided again — reused, asked about, or a fresh block (hpc_bridge.earlier.unread)
                unread.earlier_unread = False
                await earlier.refresh(app, app.state.endpoint_id,
                                      app.login_channel.runner(app) if facility_caps(app).has_login_channel else None,
                                      force=True)
                st = await _ensure_up_once(app, shape, partition, confirm_spend, account, cores, memory_gb, gpus, nodes,
                                           whole_node, recheck=recheck, workers=workers, walltime=walltime, agent=agent,
                                           yes=yes)
                if (again := app.shapes.get(shape)) is not None:
                    again.earlier_unread = False   # (once: a second miss answers as it stands — nothing started)
    except warmth.YesSpent as exc:   # the same call with no yes: the block as it is now, or the question about it
        rt = app.shapes.get(shape)
        kept = rt is not None and rt.spend_confirmed
        if kept:   # another call's block is up: stated as it is — the terms this call names would let go of it, and the
            partition = account = walltime = cores = memory_gb = gpus = nodes = whole_node = workers = None
            env = None   # …env would move the commands that run there to another one
        st = await _ensure_endpoint_up(app, shape, partition, False, account, cores, memory_gb, gpus, nodes, whole_node,
                                       recheck=recheck, workers=workers, env=env, say_env=say_env, agent=agent,
                                       walltime=walltime)
        st.notice = f"{_yes_spent_notice(str(exc), kept=kept)} {st.notice or ''}".strip()
        return st
    chosen: envs.Chosen | None = None
    if spec is not None:
        if st._nothing_set:
            not_looked = " The env was not looked at: nothing in this call was set."
        elif app.state.endpoint_id is None:
            not_looked = (" The env was not applied: no endpoint is up yet to build or check it on — ask for it again "
                          "once ensure_endpoint_up answers up.")
        else:
            try:
                chosen = await envs.choose(app, spec)
            except envs.EnvRefusal as exc:   # a facility the call bound only now (a startup pin's first call)
                not_looked = f" The env was not applied: {exc}."
    if not st._nothing_set and warmth.WATCH.get() is None:   # (never from a wait's look: it sends nothing)
        envs.resume_pending(app)   # a pending env whose build was lost: sent again, as its answer promised (R2-S3)
    rt1 = app.shapes.get(shape)
    if (confirm_spend and shape == DEFAULT_SHAPE and rt1 is not None and rt1.spend_confirmed
            and (before is None or before != (rt1, True, rt1.block_epoch))):
        rt1.confirmed_by = {agent.consent}     # a new yes: it covers the conversation it was given in
        await envs.recheck(app, since=since)   # a block newly confirmed: the session's built env checked again (quiet)
    elif confirm_spend and shape == DEFAULT_SHAPE and rt1 is not None and rt1.spend_confirmed:
        rt1.confirmed_by.add(agent.consent)    # another conversation's own yes to the block already confirmed
    if st.status == "up" and shape == DEFAULT_SHAPE and st.measured is None:
        rt = app.shapes.get(shape)
        c = rt.last_canary if rt is not None else None
        if c is not None and c.ok and c.block_measure is not None:
            m = c.block_measure
            if m.workers is None and c.worker_count:
                m = dataclasses.replace(m, workers=c.worker_count)
            st.measured = sz.facts_of(m, workers_fixed=fixed_workers(app))
    # `env`: the env this answer is about — the one asked for when it did not become the session's (still being built,
    # or failed: the session's own serves on, and the notice says which); else the session's (or a pending one's, while
    # one is being built). `block.env`: the env the block's commands run in now — always the session's.
    session = envs.session_info(app)
    st.env = session
    if chosen is not None and not chosen.taken:
        st.env = chosen.info
    elif chosen is None and app.env_pending is not None:
        st.env = envs.pending_info(app)
    # what became of a pending env since the last answer — said, and a failure in its own field — only on an answer
    # that reaches the agent (`say_env`): run_batch's and submit_job's own ensure-ups leave it for their answers (review
    # round 1: their answers dropped it, and the rows ran in the old env, unsaid)
    words = " ".join(x for x in (chosen.notice if chosen is not None else "", envs.take_note(app) if say_env else "")
                     if x)
    if say_env:
        st.env_failed = envs.take_failed(app)
    if words:
        st.notice = f"{words} {st.notice}".strip() if st.notice else words
    if not_looked:
        st.notice = f"{st.notice or ''}{not_looked}".strip()
    if st.block is not None:
        st.block.env = session
    if say_env:
        calls._said_landed(app, st)
    envs.mark_said(app, st.notice)
    now_key = facility_key(app)
    if st.reason == "endpoint_changed" and now_key != start_key and app.state.endpoint_id is not None:
        app.ask_again_on[agent.consent] = now_key   # the yes was for start_key: now_key's terms said before one counts
    elif app.ask_again_on.get(agent.consent) == now_key and st.status == "needs_confirmation" and st.block is not None:
        del app.ask_again_on[agent.consent]   # its terms stated to this conversation: the user's yes now starts it
    if afresh:
        st.notice = f"{afresh}{st.notice or ''}"
    return st


async def _ensure_up_once(
    app: AppCtx,
    shape: str = DEFAULT_SHAPE,
    partition: str | None = None,
    confirm_spend: bool = False,
    account: str | None = None,
    cores: int | None = None,
    memory_gb: float | None = None,
    gpus: int | None = None,
    nodes: int | None = None,
    whole_node: bool | None = None,
    *,
    recheck: bool = True,
    workers: int | None = None,
    walltime: str | None = None,
    agent: Agent = IMPLICIT,
    yes: _Yes,
) -> EndpointStatus:
    """ensure_endpoint_up, in four steps: the call's arguments checked (`_checked_args`: nothing is set unless all of
    them hold), the terms applied to the shape (`_apply_terms`), the block provisioned behind the spend and account
    floors (`warmth._provision`), and the answer shaped (`_block_answer` under the lock, `_finish_answer` off it).
    `yes`: what this call's confirm_spend covers, kept over its passes; raises `warmth.YesSpent` where that is not the
    block that would start.
    `recheck` (the tool's own call): a check is sent even when one passed moments ago — a status probe re-verifies the
    worker. A caller about to send work there (run_batch) passes False: a check that passed within the canary TTL is
    trusted, as run_shell trusts it — its work carries the wrong-block guard. `workers` (run_batch's derived block): the
    block runs exactly that many workers — on our own template (resources.WORKERS), on a facility endpoint only where
    its template renders max_workers_per_node (else its own count stands).

    With no Globus login stored, a call that only states terms (needs_confirmation, needs_account) is answered as ever;
    one that would reach the Globus Compute service stops at `warmth._provision`'s boundary (LoginNeededError), and
    the login gate runs off the lock (`login_gate._login_for`): a login stored now, or one that landed while this call
    waited, makes the call once more; otherwise the answer is the login's link, nothing sent or started — a Compute
    Client built then would run the SDK's own login on stdin (facility-routes review, 2026-12-08) — on the shape's
    standing state (`_login_status`)."""
    async def one_pass() -> EndpointStatus | _NeedsLogin:
        # a yes that reserved nothing for the block it would start is admitted again (`_YesUnreserved`), as if this call
        # had come after the one that got in between; met twice, it is asked for
        for confirming in (confirm_spend, confirm_spend, False):
            try:
                return await _ensure_up_pass(app, shape, partition=partition, confirm_spend=confirming, account=account,
                                             cores=cores, memory_gb=memory_gb, gpus=gpus, nodes=nodes,
                                             whole_node=whole_node, recheck=recheck, workers=workers, yes=yes,
                                             walltime=walltime, agent=agent)
            except _YesUnreserved:
                continue
        raise AssertionError("unreachable")  # pragma: no cover - a pass with no yes is never unreserved

    st = await one_pass()
    if not isinstance(st, _NeedsLogin):
        return st
    if warmth.WATCH.get() is not None:
        raise warmth.WatchMoved("login")   # a wait's look never arms a login: the login left since the call began
    if (needs := await login_gate._login_for(app)) is None:   # stored now, or landed while this call waited
        st = await one_pass()
        if not isinstance(st, _NeedsLogin):
            return st
        needs = NO_LOGIN
    return await _login_status(app, shape, st, needs)


async def _login_status(app: AppCtx, shape: str, stopped: _NeedsLogin, needs: str) -> EndpointStatus:
    """ensure_endpoint_up's answer when the login's link is all it can give: nothing was set or started by it, and the
    shape answers with its standing state — a block that may still bill (confirmed, or seen up: the login left
    mid-process) is never a `down` (`_dropped_term_status`, with its job: review round 2 of the login gate); one with
    nothing of it up is `down`, as a refused call's."""
    rt = stopped.rt if stopped.rt is not None else app.shapes.get(shape)
    notice = (_answer_notice(app, stopped.rt, stopped.applied, needs) if stopped.rt is not None
              and stopped.applied is not None else needs)
    if rt is not None and (rt.spend_confirmed or rt.block.since is not None or rt.block.warm_confirmed_at is not None
                           or calls._presumed_up(rt)):
        async with app.lock:
            st = _dropped_term_status(app, shape, notice or "")
        # (a block presumed released that may still be up: its standing state is the spend question, said with the
        # block that may bill — `warm`, its job — never `cold`)
        st.block_state, st.block_job_id = calls._standing_block(app, shape), calls._standing_job(rt)
        return calls._set_nothing(st)
    if stopped.applied is None:
        return calls._set_nothing(_nothing_there(app, notice or needs))
    return calls._set_nothing(_down_status(app.state.endpoint_id, stopped.applied, notice))


class _NeedsLogin(NamedTuple):
    """An ensure_endpoint_up pass that stopped at the Globus boundary with no login stored (LoginNeededError): the
    shape and the terms it applied, for the answer that gives the login's link (None, None: it stopped while its
    arguments were checked, before either)."""

    rt: ShapeRuntime | None
    applied: _Applied | None


@dataclasses.dataclass
class _Yes:
    """What this call's yes covers: the block it was first admitted for, and nothing else. Kept over every pass the call
    makes, and compared under the lock with the block that would start (`_check_yes`)."""

    stops: int                            # AppCtx.compute_stops as the call began
    block: dict[str, Any] | None = None   # that block's config (terms.with_terms), set as it is admitted; None: not yet


@contextlib.contextmanager
def _on_its_way(app: AppCtx, yes: _Yes, *, carried: bool) -> Iterator[None]:
    """While this call may start a compute block on its yes (`carried`), a stop beside it can see that
    (`AppCtx.block_yeses`), before anything of the block is recorded."""
    yeses = app.block_yeses   # this facility's, whatever is bound at the end
    if carried:
        yeses.append(yes.stops)
    try:
        yield
    finally:
        if carried:
            yeses.remove(yes.stops)


class _YesUnreserved(Exception):
    """This call's yes covers the block that would start, but reserved nothing for it: the block was up when the yes was
    admitted, and is not now (its submission was refused, or another call switched to other terms). Recorded as it is,
    it would start a block no budget and no ceiling counts, so it is admitted again."""


def _check_yes(app: AppCtx, rt: ShapeRuntime, asked: _Asked, yes: _Yes) -> None:
    """A yes covers the block it was admitted for, and nothing else: raises where what this call would now start is
    another block (`warmth.YesSpent`), or one it holds no reservation for (`_YesUnreserved`). Read before the call's
    terms are applied, so a yes refused here leaves a block that is up as it is. Callers hold app.lock."""
    now = rt.user_endpoint_config
    would = with_terms(app, now, partition=asked.partition, account=asked.account, walltime=asked.walltime,
                       sizing=asked.sizing)
    warmth.check_not_let_go(app, yes.stops)
    if asked.confirmed_already and rt.reap.told:   # (a new block's yes clears it, warmth._provision)
        raise warmth.YesSpent("the block it was for was found gone, and another call was told so")
    if yes.block is not None and terms_key(app, would) != terms_key(app, yes.block):
        raise warmth.YesSpent("another call changed the block's terms")
    if asked.confirmed_already and not (rt.spend_confirmed and terms_key(app, now) == terms_key(app, would)):
        raise _YesUnreserved


def _beside_a_teardown(app: AppCtx, shape: str) -> EndpointStatus | None:
    """The answer to a yes to a compute block while a teardown runs on in the background (`AppCtx.teardown_task`):
    `busy`, and nothing is set or started; None: no teardown runs. A block started now would be on an endpoint that is
    being removed: that teardown's release may have looked for its blocks already, and once the endpoint is gone no call
    could release this one. A yes to the block already confirmed is answered so too: the check it sends starts another
    block where the release has cancelled that one.
    The answer that counts is read under app.lock, under which a teardown is claimed too (`_ensure_up_steps`): from its
    claim to its end no yes is recorded. `_checked_args` looks first without the lock, before anything is reserved."""
    if app.teardown_task is None or app.teardown_task.done():
        return None
    return calls._set_nothing(EndpointStatus(
        status="busy", reason=sched_channel.CALL_IN_FLIGHT, block_state=calls._standing_block(app, shape),
        endpoint_id=app.state.endpoint_id,
        notice=("Nothing was started: a teardown of this endpoint is still running, and would leave a block started "
                "now with nothing to release it. Make the same call again once it has ended.")))


async def _ensure_up_pass(
    app: AppCtx, shape: str, *, partition: str | None, confirm_spend: bool, account: str | None, cores: int | None,
    memory_gb: float | None, gpus: int | None, nodes: int | None, whole_node: bool | None, recheck: bool,
    workers: int | None, yes: _Yes, walltime: str | None = None, agent: Agent = IMPLICIT,
) -> EndpointStatus | _NeedsLogin:
    """One pass of `_ensure_up_once`: its four steps, or `_NeedsLogin` when the block step would reach Globus with no
    login stored — or the size or walltime it names needs a facility template unread for want of one
    (`_template_refusal`)."""
    drivers: counterpart_driver.Drivers | None = None   # whether a block this call asks for is a node job, read once
    if shape == DEFAULT_SHAPE and warmth.WATCH.get() is None:
        drivers = counterpart_driver.Drivers(app)
        up = app.shapes.get(shape)
        if (up is None or not up.spend_confirmed) and (why := await counterpart_driver.consent_missing(app)):
            return calls._set_nothing(_nothing_there(app, why))
    try:
        asked = await _checked_args(app, shape, partition, account, cores, memory_gb, gpus, nodes, whole_node,
                                    confirm_spend=confirm_spend, workers=workers, yes=yes, walltime=walltime,
                                    agent=agent)
    except LoginNeededError:   # (raised before an envelope's admission: no reservation was made)
        return _NeedsLogin(None, None)
    reserved = app.block_reserved.pop(shape, None)   # the ledger's reservation this confirmation made, if any
    if isinstance(asked, EndpointStatus):
        return asked
    prep: stewards.Prepared | None = None
    try:
        # the steward of a block this yes may ask for is placed BEFORE the locked step that draws its block request —
        # the exchange and the login shape are never called under app.lock — and one no block took has its mailbox
        # terminated (hpc_bridge.stewards; stewards off: nothing, and no await)
        if drivers is None or not drivers.wanted:   # (a node job is its own steward)
            prep = await _prepare_steward(app, shape, asked, confirm_spend=confirm_spend)
        return await _ensure_up_steps(app, shape, asked, reserved, confirm_spend=confirm_spend, recheck=recheck,
                                      prep=prep, agent=agent, yes=yes, drivers=drivers)
    finally:
        app.block_confirming.discard(reserved)   # first, whatever the rest does: held on, every later yes would wait
        if reserved is not None and reserved not in app.block_clocks:
            # no block took it — the yes was not recorded (a reap told first, an earlier server's block to ask about, a
            # login to make, an account to name), or it covers another block than the one that would start: it holds
            # nothing, and the budget is as it was (a pass made again reserves once more: one per block)
            governance.drop_block_reservation(app, reserved, "no block was asked for on it")
        await stewards.discard(app, prep)


async def _prepare_steward(app: AppCtx, shape: str, asked: _Asked, *,
                           confirm_spend: bool) -> stewards.Prepared | None:
    """The placement of the steward of the block this call may ask for (stewards.prepare_block), off the lock: its
    config as the call's terms read now — the shape's config (or a new one's) with the partition, account, size and
    walltime the call names, which `_apply_terms` sets under the lock. Stewards off, no yes, the login shape: None. So
    is a yes this pass certainly answers before any block request is drawn, read here without the lock, so no
    placement (up to 30 s) is made only to be discarded: the account floor with no account named or set, a reap whose
    spend question comes first, no Globus login stored. (A yes that `earlier.must_ask` stops, asking about an earlier
    server's block first, still prepares: whether it asks depends on the terms the lock applies.)"""
    if not (app.stewards and confirm_spend) or shape == "login":
        return None
    rt = app.shapes.get(shape)
    now = dict(rt.user_endpoint_config) if rt is not None else warmth._seed_uec(app, shape)
    after = with_terms(app, now, partition=asked.partition, account=asked.account, walltime=asked.walltime,
                       sizing=asked.sizing)
    if rt is not None and rt.spend_confirmed and after == now:
        return None   # no new block request may be drawn (as prepare_block reads it): nothing more to ask
    if facility_meta(app).account_required and not after.get("account"):
        return None   # warmth._provision answers needs_account first
    if rt is not None and rt.reap.why is not None and not rt.reap.told:
        return None   # …or the spend question the reap's finding asks
    if app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required):
        return None   # …or LoginNeededError (the login gate runs, and the pass after it prepares)
    return await stewards.prepare_block(app, shape, after, confirm_spend=confirm_spend, changes=after != now)


async def _ensure_up_steps(app: AppCtx, shape: str, asked: _Asked, reserved: Any, *, confirm_spend: bool,
                           recheck: bool, prep: stewards.Prepared | None, agent: Agent, yes: _Yes,
                           drivers: counterpart_driver.Drivers | None) -> EndpointStatus | _NeedsLogin:
    """`_ensure_up_pass` once its arguments are checked: the earlier blocks read, the terms applied, the block
    provisioned under the lock (`prep`, the call's prepared steward placement, rides that locked step:
    stewards.PREPARED; `drivers`, who drives a block it asks for, too: warmth.DRIVERS), and the answer shaped."""
    if (shape == DEFAULT_SHAPE and not getattr(app.shapes.get(shape), "spend_confirmed", False)
            and warmth.WATCH.get() is None):
        # a spend question or a new block may follow: what an EARLIER server left billing on this endpoint, read from
        # the scheduler again when the last read is stale (off the lock: the read rides the login shape); no endpoint id
        # yet, its facility's records are only named — warmth._provision reads them once the bring-up knows the id
        await earlier.refresh(app, earlier.bound_eid(app),
                              app.login_channel.runner(app) if facility_caps(app).has_login_channel else None)
    if warmth.WATCH.get() is None and not _replaces_unsent(app, shape, asked):
        await warmth.advance(app, shape, force=recheck)
    async with app.lock:  # serialize provisioning/state mutation across concurrent tool calls
        if (watch := warmth.WATCH.get()) is not None and not watch.holds(app, shape):
            # a wait's look, after a stop, a teardown, a connect or a rebuild: nothing is created, bootstrapped or sent
            raise warmth.WatchMoved
        rt = _shape_runtime(app, shape)
        if confirm_spend and shape == DEFAULT_SHAPE:
            _check_yes(app, rt, asked, yes)
            if (wait := _beside_a_teardown(app, shape)) is not None:
                return wait
        applied = _apply_terms(app, shape, rt, asked, confirm_spend=confirm_spend)
        if isinstance(applied, EndpointStatus):
            return applied
        placed = stewards.PREPARED.set(prep)   # warmth._fresh_block takes it if it draws a block request
        driving = warmth.DRIVERS.set(drivers)
        try:
            # force_canary: a status probe must re-verify the worker (and kick a cold block),
            # never trust the TTL — that's exactly the cold-start gap callers are asking about. Not run_batch's: a
            # second check right after one passed, slow under load, read a live block as reaped (sweep 2026-11-02).
            # `reserved`: it stands for the ONE block this yes confirms, never a later one — a reap, a rejection or a
            # switch starts another Block (governance._link_block; review round 3, R3-B1).
            state = await warmth._provision(app, shape, force_canary=recheck, confirm_spend=confirm_spend,
                                            reservation=reserved)
        except LoginNeededError:   # nothing reached Globus; the gate runs off the lock (_ensure_up_once)
            return _NeedsLogin(rt, applied)
        except (warmth.WatchMoved, warmth.YesSpent):
            raise   # what a wait watched is gone (`_wait_for_block` says so), or the yes is (`_ensure_endpoint_up`)
        except Exception as exc:  # noqa: BLE001 - provisioning unavailable (e.g. non-Linux host)
            # _provision stopped the clock: a down leaves none running
            return _down_status(app.state.endpoint_id, applied,
                                _answer_notice(app, rt, applied, _hpc_bridge_error(exc)))
        finally:
            stewards.PREPARED.reset(placed)
            warmth.DRIVERS.reset(driving)
            if not rt.spend_confirmed:   # what the yes confirmed is not what the block would be: asked again
                unstart_clock(rt, app, reserved or rt.block.reservation)
        answer = _block_answer(app, shape, rt, state, applied, confirm_spend=confirm_spend, agent=agent)
        # the block's config and a read bound to this endpoint, as they stand under the lock (a re-bind after it
        # cannot redirect the read)
        uec, read_login = dict(rt.user_endpoint_config), app.login_channel.reader(app)
    ended = await counterpart_driver.end_switched(app) if warmth.WATCH.get() is None else ""
    if isinstance(answer, EndpointStatus):
        # the spend question, off the lock: when Slurm estimates a block on these terms would start (free, capped,
        # never failing the answer; only over a login shape that is up and idle, never provisioning, never by SSH) —
        # never from a wait's look, which reads nothing on the scheduler (warmth.WATCH)
        if (answer.status == "needs_confirmation" and answer.block is not None and shape == DEFAULT_SHAPE
                and warmth.WATCH.get() is None
                and (estimate := await queues.before_submit(app, uec, read_login))):
            answer.notice = f"{answer.notice or ''} {estimate}".strip()
        answer.notice = f"{ended}{answer.notice or ''}" or None
        return answer
    st = await _finish_answer(app, shape, rt, applied, answer, agent=agent)
    st.notice = f"{ended}{st.notice or ''}" or None
    return st


def _replaces_unsent(app: AppCtx, shape: str, asked: _Asked) -> bool:
    """Whether this call's terms make another block of one whose job is not known to be submitted: that job is not
    submitted now, on terms the call is about to leave (`warmth.advance` would)."""
    rt = app.shapes.get(shape)
    if rt is None or rt.block.driver is None or rt.block.driver.native is not None:
        return False
    now = rt.user_endpoint_config
    return terms_key(app, now) != terms_key(app, with_terms(
        app, now, partition=asked.partition, account=asked.account, walltime=asked.walltime, sizing=asked.sizing))


class _Asked(NamedTuple):
    """An ensure_endpoint_up's arguments, checked (`_checked_args`)."""

    partition: str | None   # (the terms' empty queue sent back for a facility that sends none: None, the session's)
    account: str | None
    sizing: dict[str, Any]  # resources.requested's, with a derived block's workers ({} on the login shape)
    sizes_named: list[str]  # the size arguments the call gave, by name: a login shape says them ignored
    walltime: str | None    # HH:MM:SS (terms.walltime_arg)
    confirmed_already: bool = False   # its yes is for a block already confirmed: it reserved nothing (_YesUnreserved)


async def _checked_args(
    app: AppCtx, shape: str, partition: str | None, account: str | None, cores: int | None, memory_gb: float | None,
    gpus: int | None, nodes: int | None, whole_node: bool | None, *, confirm_spend: bool, workers: int | None,
    yes: _Yes, walltime: str | None = None, agent: Agent = IMPLICIT,
) -> _Asked | EndpointStatus:
    """An ensure_endpoint_up's arguments, checked before anything is set: a facility bound and a shape it serves, a
    well-formed partition, account and walltime, a well-formed size, terms the facility sends and a size the partition
    and its template can hold (`_template_refusal`), and — while this session's envelope is open — a block this call
    confirms admitted against it. The first refusal is the answer, and nothing in the call is set (`_set_nothing`)."""
    if _no_facility_bound(app):  # nothing pinned or connected: never stand up a local endpoint in its place
        return calls._set_nothing(_nothing_there(app, _no_facility_notice(app)))
    if reject := _shape_reject(app, shape):  # compute-only facility: never build a login runtime
        return calls._set_nothing(_nothing_there(app, reject))
    if partition == "" and shape != "login":
        # the terms' empty queue sent back: a facility whose details= set partition "" sends none (the scheduler routes
        # the block, as on NERSC); that is already the session's partition, so it is kept, never refused as invalid
        uec = app.shapes[shape].user_endpoint_config if shape in app.shapes else warmth._seed_uec(app, shape)
        if uec.get("compute") and uec.get("partition") == "":
            partition = None
    # a partition or account renders into the endpoint's template on the login node: checked whole by the one name rule
    # (models.NAME, as submit_job's are) before anything is set — no shell or YAML character, no trailing newline
    if partition is not None and not NAME.fullmatch(partition):
        return await _malformed(app, shape, f"invalid partition {partition!r}: must match {NAME.pattern}")
    if account is not None and not NAME.fullmatch(account):
        return await _malformed(app, shape, f"invalid account {account!r}: must match {NAME.pattern}")
    if walltime is not None:
        if (checked := walltime_arg(walltime)) is None:
            return await _malformed(app, shape, (
                f"invalid walltime {walltime!r}: give how long the block runs as HH:MM:SS in whole minutes, at least "
                "00:01:00 — hours may pass 24 (48:00:00 is two days). Nothing in this call was set or started."))
        walltime = checked
    # the block's size (hpc_bridge.resources): cores, memory and GPUs per node, the node count, whole nodes or not
    sizing, bad_size = resources.requested(cores, memory_gb, gpus, nodes, whole_node)
    login_only = shape == "login"  # the login shape is free and has no size: a size named for it is said ignored
    if bad_size and not login_only:
        async with app.lock:
            return calls._set_nothing(_dropped_term_status(app, shape,
                                                     f"{bad_size}. Nothing in this call was set or started."))
    if login_only:
        sizing = {}
    elif workers is not None and not bad_size:
        takes_key = facility_uep(app).takes_size_key
        if facility_caps(app).owns_template:
            sizing[resources.WORKERS] = workers
        elif takes_key is not None and takes_key("max_workers_per_node"):
            sizing["max_workers_per_node"] = workers
    # (a size asked alone keeps a derived block's worker count only while it IS that block — its own size restated, the
    # same block (review R2-H); any real switch drops it: warmth._repoint, review F1 / R2-E)
    if ((partition is not None or account is not None or sizing or walltime is not None)
            and (dropped := await _template_refusal(app, shape, partition, account, sizing, login_only=login_only,
                                                    walltime=walltime))):
        async with app.lock:
            return calls._set_nothing(_dropped_term_status(app, shape, dropped))
    already = False
    if confirm_spend and shape == DEFAULT_SHAPE:
        rt = app.shapes.get(shape)
        would = with_terms(app, rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, shape),
                           partition=partition, account=account, walltime=walltime, sizing=sizing)
        if yes.block is None:   # (a pass made again keeps the first one's: what the user said yes to)
            yes.block = would
        if (wait := _beside_a_teardown(app, shape)) is not None:
            return wait
        # batch phase 2a: while this session's envelope is open, a block it confirms is admitted against it (read off
        # the lock: the meter rides the login shape)
        refused = await governance.block_admission(app, shape, partition=partition, account=account,
                                                   sizing=sizing if not login_only else None, walltime=walltime,
                                                   agent_id=agent.consent)
        if refused is not None:
            # held off by a re-bind: the block as this process knows it
            if refused.reason == sched_channel.CALL_IN_FLIGHT:
                refused.block_state = calls._standing_block(app, shape)
            return calls._set_nothing(refused)
        up = app.shapes.get(shape)
        already = (shape not in app.block_reserved and up is not None and up.spend_confirmed
                   and terms_key(app, up.user_endpoint_config) == terms_key(app, would))
    named = [a for a, v in (("cores", cores), ("memory_gb", memory_gb), ("gpus", gpus), ("nodes", nodes),
                            ("whole_node", whole_node)) if v is not None]
    return _Asked(partition, account, sizing, named, walltime, already)


def _nothing_there(app: AppCtx, notice: str) -> EndpointStatus:
    """`down` for a call refused where the shape it asks for has nothing to bill — no facility bound, a shape the
    facility does not serve, a malformed argument for a shape with no runtime yet. Its session_spend is the
    session's real one (filled at the tool boundary, `_fills_spend`), never a 0 that drops what it already billed."""
    return EndpointStatus(status="down", block_state="cold", endpoint_id=app.state.endpoint_id, notice=notice)


async def _malformed(app: AppCtx, shape: str, notice: str) -> EndpointStatus:
    """A call refused before anything is set — a malformed partition or account, or a Globus login still needed (the
    startup gate). A shape with a runtime answers with its standing state (`_dropped_term_status`): never a `down` that
    would read as its block gone while it bills."""
    async with app.lock:
        if shape not in app.shapes:
            return calls._set_nothing(_nothing_there(app, notice))
        return calls._set_nothing(_dropped_term_status(app, shape, notice))


async def _template_refusal(app: AppCtx, shape: str, partition: str | None, account: str | None,
                            sizing: dict[str, Any], *, login_only: bool, walltime: str | None = None) -> str | None:
    """Why the partition, account, size or walltime a call names cannot be set — all or nothing — or None. A facility
    endpoint whose schema has no such setting drops it at the wire: never set what is not sent. A size is checked on the
    partition the call names (or the session's) against what discovery or the registry saw of it and what the
    facility's template renders; a walltime against what the facility's template takes and its own scheduler_options
    (`terms.walltime_refusal`). On a facility endpoint whose template takes it, a slice gets `exclusive: false` in
    `sizing` here (parsl's default is the whole node)."""
    # A startup-pinned facility endpoint has not read its template yet (that happens at its first block): read it first.
    load = facility_uep(app).load_template
    if inspect.iscoroutinefunction(load):
        await load()
    if (sizing or walltime is not None) and not login_only and facility_uep(app).unread_for_login:
        # a size or walltime is checked against what the facility's template renders, which could not be read for want
        # of a Globus login: never refused on facts no one could read — the call asks for the login instead (its link),
        # and the pass after it reads the template (review round 2 of the login gate). A call naming neither needs it.
        raise LoginNeededError(NO_LOGIN)
    dropped = next((n for k, v in (("partition", partition), ("account", account))
                    if v is not None and (n := _dropped_term_notice(app, k, v))), None)  # all or nothing
    takes_key = facility_uep(app).takes_size_key
    if (not facility_caps(app).owns_template and takes_key is not None and sizing.get(resources.WHOLE, False) is None
            and (sizing.get(resources.CORES) or sizing.get(resources.MEM)) and takes_key(resources.WHOLE)):
        # on a facility endpoint a slice is only a slice when `exclusive: false` reaches its template (parsl's
        # default is the whole node): cores= / memory_gb= send it where the template takes the key
        sizing[resources.WHOLE] = False
    if not dropped and (sizing or partition is not None or walltime is not None) and not login_only:
        # the size this call asks for, on the partition it names (or the session's), checked against what
        # discovery or the registry saw of it — a slice of a whole-node partition, more than a node has, over a QOS
        # per-job cap — and against what the facility's template renders; nothing is set unless all of it holds
        base = app.shapes[shape].user_endpoint_config if shape in app.shapes else warmth._seed_uec(app, shape)
        after = {**base, **({"partition": partition} if partition is not None else {})}
        for k, v in sizing.items():
            if v is None:
                after.pop(k, None)
            else:
                after[k] = v
        if after.get("compute"):
            # the route's default GPUs follow the partition this call names, unless the session or this call chose them
            with_default_gpus(app, after, asked=resources.GPUS in sizing or resources.GPUS in app.compute_choice)
            if sizing or partition is not None:
                named_now = set(sizing) | ({"partition"} if partition is not None else set())
                dropped = size_refusal(app, after, sizing, named_now)
            if not dropped and walltime is not None:
                dropped = walltime_refusal(app, {**after, "walltime": walltime}, walltime)
    return dropped


@dataclasses.dataclass(frozen=True)
class _Applied:
    """What applying an ensure_endpoint_up's terms to the shape left, for its answer (`_apply_terms`)."""

    named: set[str]            # what THIS call named for the block (BlockTerms' "this_call"); the login shape has none
    partition: str | None      # the block's terms now
    account: str | None
    receipt: str               # a switch confirmed in this same call: what it is for, and the old block's fate
    switched_from: tuple[Any, ...] | None  # the terms that receipt moved from, read before a confirmation clears them
    was_confirmed: bool        # after a switch dropped it: this call's own confirmation is what is new
    ignored_partition: str | None  # a partition named for a login shape, which has none: said ignored
    ignored_size: list[str]    # a size named for a login shape, which has no block: said ignored
    ignored_walltime: str | None = None  # a walltime named for a login shape, which has no block: said ignored


def _answer_notice(app: AppCtx, rt: ShapeRuntime, applied: _Applied, notice: str | None) -> str | None:
    """`notice` as this call's answer says it: what the first answer after a block request that could not be recorded
    for later sessions says (said once: this clears `rt.unrecorded`), then the switch receipt (no needs_confirmation
    answer said what became of the old block, so the call that confirms the new one does, once)."""
    if unrecorded := earlier.unrecorded_note(rt):
        notice = unrecorded + (notice or "")
    if applied.receipt and rt.spend_confirmed:  # the confirmation held: what it is for, and the old block's fate
        return applied.receipt + (notice or "")
    if applied.receipt and rt.rejection is not None and notice:
        # this call's own check met a rejection (warmth._void_rejected): no new block exists, so not the
        # receipt ("…this new one included") — only what became of the old terms' block, then the rejection
        return _rejected_switch_note(app, rt, applied.switched_from) + notice[:1].upper() + notice[1:]
    return notice


def _apply_terms(app: AppCtx, shape: str, rt: ShapeRuntime, asked: _Asked, *,
                 confirm_spend: bool) -> _Applied | EndpointStatus:
    """The call's partition, account, size and walltime applied to the shape (a real change is a different block:
    warmth._repoint) — or, while a live task holds the block (the swap would cancel it), nothing changed, and the answer
    says why. Callers hold app.lock."""
    compute = rt.user_endpoint_config.get("compute")
    # what THIS call named for the block (BlockTerms' "this_call"); the login shape has none of them
    named = {k for k, v in (("partition", asked.partition), ("account", asked.account), ("walltime", asked.walltime))
             if v is not None and compute}
    if compute:
        named |= set(asked.sizing)
    epoch = rt.block_epoch
    reject = (_apply_partition(app, shape, rt, asked.partition) or _apply_account(app, shape, rt, asked.account)
              or warmth._apply_resources(app, shape, rt, asked.sizing)
              or warmth._apply_walltime(app, shape, rt, asked.walltime))
    if reject:  # a live task blocks repointing the block (the swap would cancel it) — change nothing
        return calls._set_nothing(EndpointStatus(
            status="up",
            block_state="warm",
            endpoint_id=app.state.endpoint_id,
            partition=rt.user_endpoint_config.get("partition"),
            account=rt.user_endpoint_config.get("account"),
            notice=reject,
        ))
    applied = _Applied(
        named=named, partition=rt.user_endpoint_config.get("partition"), account=rt.user_endpoint_config.get("account"),
        receipt=_switch_receipt(app, rt) if confirm_spend and rt.block_epoch != epoch else "",
        switched_from=rt.switch.terms, was_confirmed=rt.spend_confirmed,
        # A login shape has no partition; surface that we ignored a supplied one rather than
        # silently dropping the user's selection.
        ignored_partition=asked.partition if not compute else None, ignored_size=[] if compute else asked.sizes_named,
        ignored_walltime=asked.walltime if not compute else None)
    if confirm_spend and named and rt.user_endpoint_config.get("compute"):
        rt.question_size = size_key(app, rt.user_endpoint_config)  # the terms this call named itself
    return applied


def _down_status(eid: str | None, applied: _Applied, notice: str | None) -> EndpointStatus:
    """A terminal `down` for the block this call asked for — cold, nothing of it running, no clock left running — with
    the terms it was on, and the notice that names the cause, so the agent stops polling."""
    return EndpointStatus(status="down", block_state="cold", endpoint_id=eid,
                          partition=applied.partition, account=applied.account, notice=notice)


class _Pending(NamedTuple):
    """An ensure_endpoint_up answer that `_finish_answer` completes off the lock: the answer as it stands (its notice
    not yet said), how long the block has been provisioning, whether it is billed, and what a repair of the endpoint's
    environment did (`_env_repair_note`, which opens every answer: a `down` built off the lock opens with it too),
    whether a facility endpoint reads offline (`offline`: no queue wait, so nothing for `wait_s` to wait on), and the
    check a `provisioning` answer left out on the block, taken under the lock (`watch`, warmth.watch_of: what `wait_s`
    watches — another call may read it before `_finish_answer` runs)."""

    status: EndpointStatus
    elapsed: float
    billable: bool
    repaired: str = ""
    offline: bool = False
    watch: warmth.Watch | None = None


def _block_answer(app: AppCtx, shape: str, rt: ShapeRuntime, state: ProvisionResult, applied: _Applied, *,
                  confirm_spend: bool, agent: Agent) -> EndpointStatus | _Pending:
    """The answer to the block's state after `warmth._provision` (`state`): the spend or account floor's question
    (nothing started by this call), a still-cold block's verdict that ends the polling (`_cold_verdict`), or — up, or
    still provisioning — the answer as it stands (`_Pending`). Callers hold app.lock."""
    if state == "needs_confirmation" and rt.earlier_unread:   # read off the lock, then decided again (the caller)
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              partition=applied.partition, account=applied.account,
                              notice=earlier.unread_note(app) + _EARLIER_UNREAD)
    if state == "needs_confirmation":  # the spend floor — nothing started by this call (a reap's check may have)
        terms = block_terms(app, rt, named=applied.named)
        rt.question_size = size_key(app, rt.user_endpoint_config)  # the size this question names
        # what an earlier server left billing here, first: this question names it, and a yes after it is informed
        lead = earlier.spend_lead(app, rt, yes=confirm_spend)
        # …and what the yes adds to this conversation's budget, once the row of a block just found gone says so
        spend_view.write_clocks(app)
        envelope, budget = governance.budget_words(app, rt.user_endpoint_config, agent.consent)
        return EndpointStatus(
            status="needs_confirmation",
            block_state="provisioning" if rt.reap.kicked else "cold",
            endpoint_id=app.state.endpoint_id,
            partition=applied.partition,
            account=applied.account,
            block=terms,
            envelope=envelope,
            notice=lead + _needs_confirmation_notice(app, rt, terms, budget=budget),
        )
    if state == "needs_account":  # the account floor (account_required facility, no account) — nothing was started
        terms = block_terms(app, rt, named=applied.named)
        return EndpointStatus(
            status="needs_account",
            block_state="cold",
            endpoint_id=app.state.endpoint_id,
            partition=applied.partition,
            account=None,
            block=terms,
            notice=_needs_account_notice(app, terms),
        )
    billable = _billable(rt)
    # The receipt: the call that newly confirmed a billed block names what it confirmed, so a one-call start (no
    # needs_confirmation answer before it) still shows its queue, account and size. A poll that passes
    # confirm_spend=True again on a block already confirmed confirmed nothing new: no receipt.
    receipt_terms = (block_terms(app, rt, named=applied.named)
                     if confirm_spend and billable and not applied.was_confirmed and rt.spend_confirmed else None)
    eid = app.state.endpoint_id
    elapsed = 0.0
    offline = False
    status: Literal["up", "provisioning"]
    if state == "warm" and app.state.endpoint_id is not None:
        app.env_repair_handoff.pop(app.state.endpoint_id, None)   # up: nothing waits for the user's login now
    repaired = _env_repair_note(app)
    if state == "warm":
        status, notice = "up", repaired + (_worker_notice(rt.last_canary) or "worker live")
        rt.block.cold_since = None  # warm -> the cold-start grace clock resets (#32)
        if shape == "login" and app.machine:  # the login shape is PROVEN here too, not only inside connect
            connect._commit_proven_facility(app, app.machine)
        if billable:  # #21: name the block's bounds so a caller runs long work as a task
            bounds = _billed_bounds_note(app, rt)
            notice = f"{notice}. {bounds}" if notice else bounds
            notice += f" {_spend_clock_note(rt)}"   # where its figure starts (the billed sweeps of 2026-12-12)
            if spend_view.session_bill(app).unit == NODE_HOURS:   # walk finding: a 0 on a billed block read as free
                notice += (" (session_spend counts node-hours: the block is a billed allocation, not a free tier)")
    else:
        status = "provisioning"
        if rt.block.cold_since is None:  # start the grace clock on the first cold poll
            rt.block.cold_since = time.monotonic()
        elapsed = time.monotonic() - rt.block.cold_since
        stale = (note() if (note := facility_uep(app).stale_worker_note) is not None else None)
        job, verified = warmth._known_block_job(app, rt)
        notice = _allocating_notice(applied.partition, elapsed, facility_mep=facility_caps(app).facility_endpoint,
                                    stale=stale, job=job, job_verified=verified,
                                    scheduler=facility_meta(app).scheduler, user=app.worker_user)
        if shape == "login":   # no allocation on a login node: what the service says of its check, once looked up
            notice = _login_check_notice(rt.last_canary) or notice
        held_off = rt.last_canary is not None and rt.last_canary.error == HANDLES_UNREAD
        if held_off:   # after a sleep its open commands could not be read: held off, nothing is allocating (U1)
            notice = _held_off_notice()
        if (verdict := _cold_verdict(app, rt, state, applied, repaired, eid=eid,
                                     receipt_terms=receipt_terms)) is not None:
            return verdict
        offline = facility_caps(app).facility_endpoint and rt.last_canary is None
        if offline:
            # On a MEP a canary runs on EVERY poll whose manager gate passes (and is recorded even
            # when it fails), so "provisioning with no canary ever recorded" means the manager
            # itself reported OFFLINE — a facility outage, not a queue wait. "allocating nodes…"
            # would have the agent wait on a queue that doesn't exist (the #32 pilot query that
            # normally disambiguates rides the login shape, which a MEP hasn't got).
            notice = (
                f"the facility's multi-user endpoint {eid} reports OFFLINE — not a queue wait. It is run "
                "by the facility (not hpc-bridge), so nothing here restarts it: contact the facility / "
                "check its status page, then try again."
            )
        if rt.block.driver is not None:   # it says so itself, once it was taken as far as it goes (_finish_driven)
            notice = ""
        quiet = held_off or rt.block.driver is not None
        notice = repaired + notice + ("" if quiet else _dispatch_error_suffix(rt.last_canary))
    if receipt_terms is not None:   # the earlier server's block it reused, or those still billing beside it
        notice = earlier.receipt(app, rt) + (notice or "")
    if applied.ignored_partition is not None:
        notice = f"{notice or ''} (login shape has no partition; ignored {applied.ignored_partition!r})".strip()
    if applied.ignored_size:
        notice = (f"{notice or ''} (the login shape is the login node itself, with no block to size; ignored "
                  f"{', '.join(applied.ignored_size)})").strip()
    if applied.ignored_walltime is not None:
        notice = (f"{notice or ''} (the login shape is the login node itself, with no block walltime; ignored "
                  f"walltime={applied.ignored_walltime!r})").strip()
    # the block's scheduler job: the one its check answered from, once it is up (while it provisions: _finish_answer)
    st = EndpointStatus(status=status, block_state=state, endpoint_id=eid,
                        partition=applied.partition, account=applied.account,
                        block_job_id=rt.block.job if status == "up" and billable else None, block=receipt_terms,
                        envelope=governance.block_envelope(app, rt.block.reservation) if billable else None,
                        notice=notice)
    return _Pending(st, elapsed, billable, repaired, offline,
                    warmth.watch_of(app, shape) if status == "provisioning" else None)


def _cold_verdict(app: AppCtx, rt: ShapeRuntime, state: BlockState, applied: _Applied, repaired: str, *,
                  eid: str | None, receipt_terms: BlockTerms | None) -> EndpointStatus | None:
    """A still-cold block's verdict that ends the polling, or None: the conflict streak at its limit, a stored login
    Globus refuses to refresh, no account for this identity, a submission whose job may have been queued (held,
    `provisioning`: #212), or a submission the scheduler REJECTED — each said as its cause. `repaired`: what a repair
    of the endpoint's environment did, which opens every answer. Callers hold app.lock."""
    if rt.transient_conflicts >= TRANSIENT_CONFLICT_LIMIT:
        rt.block.cold_since = None
        why = (f"the endpoint refused to start for this identity {rt.transient_conflicts} times in a row "
               f"(RESOURCE_CONFLICT: 'already in use … concurrent requests'). This is NO LONGER transient: "
               "another session with the SAME Globus identity is starting or holding a user endpoint here "
               "(a concurrent hpc-bridge run?), or the facility's manager is wedged. Stop retrying: end the "
               "other session or wait a few minutes, then call ensure_endpoint_up again. Nothing was started.")
        return _down_status(eid, applied, _answer_notice(app, rt, applied, repaired + why))
    if rt.last_canary is not None and rt.last_canary.login_expired:
        # Globus Auth refused to refresh the stored login: nothing can be sent until the user logs in again.
        # Not "allocating nodes…", not a config fault (live 2026-10-14). The block's state is not known, so it
        # stays `provisioning`, never a `down` that could hide a block still billing.
        rt.block.cold_since = None  # the cold-start clock restarts once work can be sent again
        return EndpointStatus(
            status="provisioning", block_state=state, endpoint_id=eid,
            partition=applied.partition, account=applied.account, block=receipt_terms,  # what it confirmed
            notice=_answer_notice(app, rt, applied, repaired + _login_expired_notice(rt.last_canary.error)),
        )
    if rt.last_canary is not None and _no_account_failure(rt.last_canary.error):
        # The manager refused to start a user endpoint for THIS identity: no local account. Not
        # 'allocating nodes' — a terminal `down`, so the agent stops polling and tells the user.
        from .login import globus_identity_label

        identity = globus_identity_label(fetch=False)  # never a network call under app.lock
        rt.block.cold_since = None
        return _down_status(eid, applied, _answer_notice(app, rt, applied, repaired + _no_account_notice(
            app, rt.last_canary.error, identity)))
    if (held := rt.block.may_be_queued) is not None:
        # The submit command exited 0, printed a job receipt or timed out (#212): its job may be queued and billing, so
        # this is never a `down` — the confirmation stands for it, no further check is sent on it
        # (warmth._confirm_worker), and the notice says how to end it (a stop releases it). It ends the polling all the
        # same: nothing changes on its own.
        return EndpointStatus(
            status="provisioning", block_state=state, endpoint_id=eid,
            partition=applied.partition, account=applied.account, block=receipt_terms,
            notice=_answer_notice(app, rt, applied, repaired + _rejected_notice(app, rt, held)),
        )
    if rt.last_canary is not None and _submit_rejected(rt.last_canary.error):
        # The scheduler refused the submission (bad account/partition/QOS, missing resource request): a
        # terminal `down` for THIS config, so the agent stops polling and changes it — not "allocating
        # nodes…" with the cause buried in a suffix (live 2026-09-09: five polls before anyone read it).
        # With one block, _provision has voided the spend confirmation (warmth._void_rejected): the next
        # call without confirm_spend asks again, and a stop expects no pilot from it.
        rt.block.cold_since = None
        return _down_status(eid, applied,
                            _answer_notice(app, rt, applied, repaired + _rejected_notice(app, rt, rt.last_canary)))
    return None


async def _finish_driven(app: AppCtx, shape: str, rt: ShapeRuntime, applied: _Applied, pending: _Pending,
                         driver: BlockDriver, agent: Agent) -> EndpointStatus:
    """`_finish_answer` for a block with a driver of its own (`Block.driver`), still coming up: taken as far as it goes
    now — a first yes's job is submitted here, off the lock — then, where that settled it (the scheduler refused it, it
    is over, its node answered), one look reads the check, as a wait's does; else the driver says where it stands, with
    the scheduler's estimate of its start while it is queued."""
    st, watching = pending.status, warmth.WATCH.get() is not None
    if not watching:
        await driver.advance()
    if not watching and driver.landed() and _still_watchable(app, shape, pending.watch):
        marker = warmth.WATCH.set(pending.watch)
        try:
            last = await asyncio.wait_for(_ensure_endpoint_up(app, shape, agent=agent, say_env=False),
                                          timeout=_WAIT_MARGIN_S)
        except (warmth.WatchMoved, TimeoutError):   # another call has it: the next one says where it stands
            pass
        else:
            if last.status in ("up", "provisioning"):
                last.block = last.block or st.block
                last.notice = f"{st.notice or ''} {last.notice or ''}".strip()
            last.notice = _answer_notice(app, rt, applied, last.notice)
            return last
        finally:
            warmth.WATCH.reset(marker)
    cold = driver.cold()
    notice = f"{st.notice or ''} {cold.words}".strip()
    if not watching and cold.queued and cold.job is not None and (estimate := await queues.while_queued(
            app, cold.job, app.login_channel.reader(app, st.endpoint_id), what=f"job {cold.job}")):
        notice = f"{notice} {estimate}"
    st.block_job_id = cold.job
    st._waits = pending.watch is not None and not cold.stuck
    st._watch = pending.watch if st._waits else None
    if st._waits and _still_watchable(app, shape, pending.watch):
        notice = f"{notice}{_wait_advice(shape)}"
    st.notice = _answer_notice(app, rt, applied, notice)
    return st


async def _finish_answer(app: AppCtx, shape: str, rt: ShapeRuntime, applied: _Applied,
                         pending: _Pending, *, agent: Agent = IMPLICIT) -> EndpointStatus:
    """The answer, finished OUTSIDE the lock (dispatch takes it): for a still-cold BILLED block, ask the scheduler
    whether the pilot actually submitted. A rejected/held qsub is otherwise indistinguishable from a normal queue wait,
    leaving the caller stuck on "allocating nodes…" forever ([#32]). The grace clock keeps a not-yet-visible pilot
    during normal cold-start from being cried as rejected. (The query rides the free login shape — a compute-only
    facility has none, so it is skipped there; the #37 failure-signal path for a MEP is the dispatch-error suffix
    already on the notice.) While the block provisions, its scheduler job is the newest pilot the probe lists for this
    endpoint (the one its verdict names). Where its verdict quotes a refusal its user endpoint logged, the answer may
    instead be a final `down`: the void of `_void_logged_refusal` (#212). A wait's look (warmth.WATCH) adds none of it:
    the probe and the estimate are the call's own first answer's, said once (`_wait_for_block`)."""
    st = pending.status
    if st.status == "provisioning" and pending.billable and (driver := rt.block.driver) is not None:
        return await _finish_driven(app, shape, rt, applied, pending, driver, agent)
    notice, eid = st.notice, st.endpoint_id
    probe: scheduler_ops.PilotProbe | None = None
    if (st.status == "provisioning" and pending.billable and eid and facility_caps(app).can_meter_scheduler
            and warmth.WATCH.get() is None):
        block = rt.block   # the block the probe reads (read before it, as the probe reads it)
        found, probe = await _probe_cold_block(app, shape, rt, eid, pending.elapsed)
        if probe is not None and probe.refused:   # its own probe: it looks whatever a concurrent call does
            voided = await _void_logged_refusal(app, shape, rt, eid, block)
            if voided is not None:
                return _down_status(eid, applied, _answer_notice(app, rt, applied, pending.repaired + voided))
        broken = rt.last_canary is not None and broken_endpoint_env(rt.last_canary.error)
        if found and not (broken and probe is not None and probe.category == "rejected"):
            # (an endpoint that could not start its user endpoint submitted nothing: the empty queue is that, not a
            # rejection the probe could only guess at)
            notice = f"{notice} {found}"
        if probe is not None and probe.category != "unknown":
            st.block_job_id = probe.subject
        # still queued (not held, not refused, not running): the scheduler's planned start, said as an estimate
        if ((job := _queued_pilot(probe)) is not None
                and (estimate := await queues.while_queued(app, job, app.login_channel.reader(app, eid),
                                                           what=f"pilot {job}"))):
            notice = f"{notice} {estimate}".strip()
    st.preauth_command = _env_repair_preauth(app) if st.status == "provisioning" else None
    # what a wait can watch: a check sent to the block still out — or landed, its answer unread — when this answer was
    # decided under the lock (never one that failed and was read: its failure is the answer), nothing the user must do,
    # no verdict the probe read, and not a facility endpoint's block allocating so long that its notice asks the user
    # to look instead. The check is the one taken
    # under the lock (`pending.watch`), never looked up again here: another call may have read it while the probe above
    # ran off the lock, and the wait's look then answers from the state that call left (up), where looking again found
    # nothing out and this answer said "allocating nodes…" of a block already up, with no wait (test_wait_s, 2026-12-16)
    unseen = facility_caps(app).facility_endpoint and pending.elapsed >= MEP_UNSEEN_S
    st._waits = (st.status == "provisioning" and st.preauth_command is None and not pending.offline and not unseen
                 and (probe is None or probe.category in ("unknown", "starting", "queued"))
                 and pending.watch is not None)
    st._watch = pending.watch if st._waits else None
    # the WORDS offer a wait only while that check is still this runner's, unread, and nothing under it changed: one
    # another call read meanwhile — up, or failed and its runner marked for a rebuild — is no check left to wait on (the
    # next call reads where the block stands). A wait_s call still watches it: its look answers from what that call
    # recorded, or says the failure (`_wait_for_block`; review round 1 of #377)
    if st._waits and _still_watchable(app, shape, pending.watch):
        notice = f"{notice}{_wait_advice(shape)}".strip()
    st.notice = _answer_notice(app, rt, applied, notice)
    return st


def _still_watchable(app: AppCtx, shape: str, watch: warmth.Watch | None) -> bool:
    """`watch` still holds (the same endpoint, runtime and runner, not marked for a rebuild) and its check is still the
    runner's own, unread (`holds_check`; a runner without it: held)."""
    if watch is None or not watch.holds(app, shape):
        return False
    holds_check = getattr(watch.runner, "holds_check", None)
    return not callable(holds_check) or bool(holds_check(watch.check))


def _wait_advice(shape: str) -> str:
    """The words that offer a wait where one would watch a check still out (`EndpointStatus._waits`)."""
    shape_arg = "" if shape == DEFAULT_SHAPE else f"shape={shape!r}, "
    return f" ensure_endpoint_up({shape_arg}wait_s=60) waits for it in one call."


async def _void_logged_refusal(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str, block: Block) -> str | None:
    """#212, the user's decision D1. The probe quoted a refusal of these terms from the block request's own user
    endpoint log: the lost-result race (upstream globus/globus-compute#2217) — that user endpoint failed our check with
    bad state and its report never left it, so the service lists the check as queued. Left alone, the runner sends a
    check again after runner._CANARY_MAX_WAIT_S, the manager starts that user endpoint again, and it submits again on a
    yes the user was told was refused. So this looks once more, with the stop's own evidence under the stop's own
    conditions (`_settle_by_evidence`), and voids the confirmation only where that evidence settles the check `lost`:

    - batch mode: a new life of a user endpoint starts no block by itself (`compute_init_blocks` 0), on an endpoint
      whose template gives each block request a user endpoint of its own and names the request in its log;
    - every task of ours for that block request — in memory and on the record on disk, which must be readable — is a
      check with a task id, at least `_EVIDENCE_SETTLED_S` (35 s) old (warmth._void_candidates), taken before that user
      endpoint's latest bad state in a life that had subscribed; no process of it and no fresh pid file; the manager's
      log shows that life's exit with nothing after it; two samples that agree (scheduler_ops._uep_verdict);
    - the refusal is that very life's — read again between the two samples and tied to the life they judged by the line
      it starts on (scheduler_ops._life_refusal), never an earlier life's — and a refusal of these terms: never an exit
      0, a job receipt or a timeout, whose job may exist (#212's Part 1).

    The void is then FINAL, like the stop's own `lost` (warmth._void_lost_refusal): the check's verdict is recorded
    once, the re-ask and stop_endpoint reuse it, nothing reads the log again, and the answer says it in words no later
    stop contradicts (it sees the same verdict: "nothing to cancel"). A block after it needs a fresh yes and is a new
    block request. What it takes on trust is what the stop takes: a wrong void needs the Globus Compute service both to
    deliver a check to that user endpoint's queue more than about a second after returning its task id AND its start
    request to reach the manager more than 35 s late.

    Returns the void's words (`_logged_refusal_notice`), which each caller's answer carries: ensure_endpoint_up's `down`
    (`_finish_answer`) and run_shell's / reset_session's `failed` (`_cold_answer`) — one rule, one verdict. Concurrent
    calls may each look; the lock's second reading makes a double void impossible. Short of any condition: None, and the
    answer stays as it was — likely REJECTED, `provisioning` / `cold_start`, the confirmation kept.

    A look whose evidence command came back (void or not), or was cut off at `_EVIDENCE_TIMEOUT_S` — its command may
    still be queued on the login worker, where `_login_busy` cannot see it, and another would queue behind it — spends
    the look of the probe of this block recorded before it was sent (`_spend_look`). So sequential polls inside the
    reuse window send at most one evidence command per probe (one that completes or is cut off at 25 s); a cancelled
    one may be sent again, and a cheap condition, which touches no login node, spends nothing. Bounded: the record's
    flush and read at 5 s each, the look at `_EVIDENCE_TIMEOUT_S`; the look is read-only, so a cancelled answer leaves
    nothing behind."""
    uep = facility_uep(app)
    if not (uep.fresh_ueps and uep.logs_block_requests
            and uep.compute_init_blocks == 0):
        return None
    # the record of our tasks on disk too, as the stop reads it (after this process's own pending writes; off the loop):
    # one that cannot be read may hide a check of that block request, so nothing is voided (fail closed)
    await warmth._flush_all(app, timeout=5.0)
    rows, problem = await warmth._read_checks(eid, 5.0)
    if problem:
        return None
    async with app.lock:
        checks = warmth._void_candidates(app, shape, rt, eid, block, rows)
    n = checks[0].block if checks else None
    if not checks or n is None:
        return None
    # each check's age, read BEFORE the command is sent (the login node's clock is read after it), as the stop reads it
    now, mono = time.time(), time.monotonic()
    wanted = [(warmth._check_key(c), n, (mono - c.taken_mono) if c.taken_mono is not None else (now - c.taken_at))
              for c in checks if c.taken_at is not None]
    if min(age for _, _, age in wanted) < scheduler_ops._EVIDENCE_SETTLED_S:
        return None   # too recent for its user endpoint's fate to be settled: the evidence would say so
    try:
        cmd = scheduler_ops._uep_evidence_cmd(eid, [n], refusal=n)
    except ValueError:   # an endpoint id that is not a UUID: no command is built
        return None
    try:
        out = await asyncio.wait_for(app.login_channel.runner(app)(cmd), timeout=_EVIDENCE_TIMEOUT_S)
    except TimeoutError:
        out = None   # cut off: its command may still be queued on the login worker, where `_login_busy` cannot see it
    if out is not None and out.phase != "complete":
        return None
    async with app.lock:   # it ran to completion, void or not, or was cut off: the look of its probe is spent
        _spend_look(rt, block, mono)
    if out is None or out.exit_code != 0:
        return None
    stdout = out.stdout or ""
    found = scheduler_ops._read_uep_evidence(stdout, eid, wanted)
    evidence = [found[key] for key, _, _ in wanted]
    if not all(ev.lost for ev in evidence):
        return None
    answer = scheduler_ops._life_refusal(stdout, eid, evidence[0])   # (every check names the same user endpoint)
    if answer is None:
        return None
    async with app.lock:   # nothing moved meanwhile: the same block, its spend confirmed, the same checks unresolved
        again = warmth._void_candidates(app, shape, rt, eid, block, rows)
        if again is None or {warmth._check_key(c) for c in again} != {key for key, _, _ in wanted}:
            return None
        warmth._void_lost_refusal(app, rt, eid, checks, answer)
        lost = [(c, ev.uep or "", ev.bad_at or "") for c, ev in zip(checks, evidence, strict=True)]
        return _logged_refusal_notice(app, rt, answer, lost)


def _queued_pilot(probe: scheduler_ops.PilotProbe | None) -> str | None:
    """The pilot the probe's verdict names, while the scheduler still has it waiting to start — Slurm's PENDING (P),
    PBS's queued (Q) or waiting (W); not held (H), not one it cannot run as submitted (N), not running
    (scheduler_ops._pilot_state) — else None."""
    if probe is None or probe.subject is None or probe.category == "unknown":
        return None
    state = next((s for job, s, _reason, _word in probe.live if job == probe.subject), None)
    return probe.subject if state in ("P", "Q", "W") else None


def _env_repair_note(app: AppCtx) -> str:
    """What a repair of this endpoint's broken environment did (warmth._repair_broken_env), said once per note — or,
    while it waits for the user's login (`AppCtx.env_repair_handoff`) or for work on the endpoint to end
    (`env_repair_deferred`), what it waits for, said on every answer until then. Read only where every answer that
    follows carries it — the `down` ones included (review round 1, 2026-10-31: a refused block's answer dropped a note
    already marked said, and the repair went unsaid)."""
    eid = app.state.endpoint_id
    if eid is None:
        return ""
    if eid in app.env_repair_handoff:
        return app.env_repair_handoff[eid][1]
    if eid in app.env_repair_deferred:
        return app.env_repair_deferred[eid]
    note = app.env_repairs.get(eid)
    if not note or app.env_repair_said.get(eid) == note:
        return ""
    app.env_repair_said[eid] = note
    return note


def _env_repair_preauth(app: AppCtx) -> str | None:
    """The command the user runs in their own terminal so a repair can log in (`_env_repair_note`), or None."""
    eid = app.state.endpoint_id
    return app.env_repair_handoff[eid][0] if eid is not None and eid in app.env_repair_handoff else None


async def _probe_cold_block(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str,
                            elapsed: float) -> tuple[str, scheduler_ops.PilotProbe | None]:
    """The pilot probe of a billed block still cold after `elapsed` s (scheduler_ops._augment_provisioning), run OFF the
    lock (its dispatch takes it), and what it found recorded on the runtime and terms it was for — and the pilot it
    names recorded as one of this session's blocks (`AppCtx.session_pilots`). Returns the words it
    adds to the notice ("" when it could not tell, or inside the grace) and the probe (None: it could not tell)."""
    # what the probe is for, read before it runs off the lock: the block (a concurrent switch, reap or rejection starts
    # another, which its reading is no news about — warmth._same_block) and when a worker last answered on it, so the
    # record can tell one that answered DURING the probe
    probe_block, answered = rt.block, rt.block.warm_confirmed_at
    # the block request names its user endpoint's log, where the probe may read a refusal's own words (quoted: this
    # read alone is not conclusive, so nothing is voided on it — only on the stop's own evidence, which a refusal of
    # these terms lets the caller look for: `_void_logged_refusal`)
    found, probe = await scheduler_ops._augment_provisioning(app, eid, "", elapsed, app.login_channel.runner(app),
                                                             confirmed_at=rt.confirmed_at,
                                                             block=rt.user_endpoint_config.get("hpcb_block"),
                                                             confirmed_wall=rt.confirmed_wall)
    found = found.strip()
    async with app.lock:
        if (elapsed >= PROVISION_GRACE_S and app.state.endpoint_id == eid and app.shapes.get(shape) is rt
                and warmth._same_block(rt, probe_block)):
            # for run_shell's cold answer (_cold_answer): its words, and whether they quoted a refusal of these terms —
            # its look owed until one comes back or is cut off (`_spend_look`)
            rt.probe_said = (probe_block, time.monotonic(), found, probe is not None and probe.refused)
        if probe is not None and probe.category != "unknown":
            if probe.subject:
                # the block's pilot, as the answer names it (`block_job_id`): this session's own block from here, so
                # the envelope's meter counts it as such and exclude_jobs refuses it (sweep 2026-12-06, P1) — even
                # when a switch during the probe makes it an earlier request's (still this session's). A guessed one
                # (not `exact`) is a pilot of this endpoint all the same (the probe lists only those), so it is
                # counted so too; only one told by its user endpoint stands for the block's reservation
                # (governance._link_block: a guess linked there hid a bigger block behind it — review round 2, B1)
                app.session_pilots.add((eid, probe.subject))
            # what is still queued or HELD, for a switch or a reconnect to say (a held pilot never idle-releases)
            warmth._record_pilots(app, shape, rt, eid, probe_block, probe.live, probe.subject, probe.exact)
            if probe.dead is not None:
                # A pilot that ran and died before any worker answered: the check it was started for is still
                # queued, and the endpoint can submit pilots for it. Recorded to NAME it (a stop says what became of
                # that check, which its own state decides) — on the runtime and terms the probe was for (live
                # 2026-10-15, slurm_worker_died).
                warmth._record_dead_pilot(app, shape, rt, eid, probe_block, answered, *probe.dead, probe.jobs)
    return found, probe


def _look_owed(rt: ShapeRuntime, block: Block) -> bool:
    """The last probe of `block` (`probe_said`) quoted a refusal of these terms whose look (`_void_logged_refusal`) is
    not yet spent (`_spend_look`): a poll that reuses its words may take it (`_cold_answer`). Callers hold app.lock."""
    said = rt.probe_said
    return said is not None and said[0] is block and said[3]


def _spend_look(rt: ShapeRuntime, block: Block, sent: float) -> None:
    """A look with the stop's evidence, sent at `sent` (time.monotonic()), came back or was cut off: the last probe of
    `block`, if recorded before then, has had its look — a poll reusing its words sends no other (the reuse window keeps
    polls off the login shape's one worker), and a probe after the window may look again. A probe recorded since keeps
    its own. Callers hold app.lock."""
    said = rt.probe_said
    if said is not None and said[0] is block and said[1] <= sent and said[3]:
        rt.probe_said = (said[0], said[1], said[2], False)


def _dropped_term_status(app: AppCtx, shape: str, dropped: str) -> EndpointStatus:
    """A refused partition/account (the facility would drop it at the wire): nothing changed, so the answer is the
    shape's standing state, never a `down` that would read as the block gone while it bills. A confirmed block is `up`
    (or `provisioning` until first seen warm) on its current terms; an unconfirmed shape is the spend question for
    those terms. No probe: a refusal sends nothing."""
    rt = _shape_runtime(app, shape)
    terms = block_terms(app, rt) if _billable(rt) else None
    uec = rt.user_endpoint_config
    # the refusal says what to send again; the current terms follow — never "ask which account": the call carried it
    stood = f" {_terms_line(app, terms, lead='The current terms')}" if terms is not None else ""
    if rt.spend_confirmed or terms is None:
        warm = rt.block.since is not None or rt.block.warm_confirmed_at is not None
        return EndpointStatus(status="up" if warm else "provisioning", block_state="warm" if warm else "provisioning",
                              endpoint_id=app.state.endpoint_id,
                              partition=uec.get("partition"), account=uec.get("account"),
                              notice=(dropped + stood).strip())
    return EndpointStatus(status="needs_confirmation", block_state="provisioning" if rt.reap.kicked else "cold",
                          endpoint_id=app.state.endpoint_id,
                          partition=uec.get("partition"), account=uec.get("account"), block=terms,
                          notice=(dropped + stood).strip())


# ---- one wait instead of repeated polls (ensure_endpoint_up's `wait_s`) ----------------------------------------------

# The most a call waits, counted from its start: under the 2 minutes after which a host may move a long tool call to
# the background; the 15 s heartbeat keeps a client's per-request timer alive meanwhile (`_HEARTBEAT_S`). The one look
# that reads a landed check gets at most `_WAIT_MARGIN_S` more, so a call answers within about 100 s.
_WAIT_MAX_S = 90.0
_WAIT_MARGIN_S = 10.0
_WAIT_POLL_S = 1.0   # how often the wait reads whether the check it watches has landed (a read in memory: free)
_wait_sleep = asyncio.sleep   # indirection: a test acts once the wait has begun, however long the first pass took


def _wait_limit(wait_s: Any) -> float:
    """`wait_s` as a call may wait: 0 for none (and anything that is not a positive number), at most `_WAIT_MAX_S`."""
    try:
        w = float(wait_s or 0.0)
    except (TypeError, ValueError):
        return 0.0
    return min(w, _WAIT_MAX_S) if w > 0 else 0.0


async def _wait_for_block(app: AppCtx, shape: str, first: EndpointStatus, *, started: float, wait_s: Any,
                          agent: Agent = IMPLICIT) -> EndpointStatus:
    """ensure_endpoint_up's wait. It only WATCHES: the check the call's own pass left out on the block (taken under the
    lock that decided its answer: `EndpointStatus._watch`, the runner's `pending_check`), read in memory every
    `_WAIT_POLL_S` — never a check sent, a runner rebuilt, a bootstrap, a probe or a submit. It waits only while its
    first answer is one a wait can help
    (`EndpointStatus._waits`) and that check is still out, until `wait_s` (`_wait_limit`) since the call `started`
    (time.monotonic()), and answers:

    - the check landed — answered or failed: ONE look reads it (`_ensure_endpoint_up` under `warmth.WATCH`: no terms, no
      confirm_spend, nothing sent, rebuilt, repaired or probed; at most `_WAIT_MARGIN_S` past the limit) and its answer
      is the call's — up, or the failure's own answer;
    - the endpoint, runtime or runner changed under it (a stop, a teardown, a connect, a rebuild), the Globus login
      left, or the look could not be made in time: nothing is read, and the answer says which (`_stopped_waiting`);
    - another call read the landed check first: the look answers from the state that call left (warmth._confirm_worker:
      up if it saw a worker), never reading, sending or overwriting anything;
    - the limit, or the check past the time after which the next call sends it again: the first answer, still coming up
      (`_still_coming_up`).

    Every answer after a wait says how long it waited and keeps what the call's first answer said, its notes on the
    call's own arguments included ("As this call began: …"). `first` itself when there was nothing to watch."""
    until = started + _wait_limit(wait_s)
    # the check the call's own pass left out, as its locked step saw it (`EndpointStatus._watch`): never looked up again
    # now — another call may have read it since (the look then answers from what that call recorded) or sent another
    watch: warmth.Watch | None = first._watch if first._waits else None
    if watch is None or until <= time.monotonic():
        return first
    # a check whose answer the result stream lost is looked up at the service by its task id (the runner's
    # `look_check`, at most every runner.LOOK_EVERY_S: a read, never a send) — its answer there lands it
    landed = getattr(watch.runner, "check_landed", None) or (lambda c: c.done())
    look = getattr(watch.runner, "look_check", None)
    while not landed(watch.check) and watch.holds(app, shape) and watch.runner.pending_check() is watch.check:
        if (left := until - time.monotonic()) <= 0:
            break
        await _wait_sleep(min(_WAIT_POLL_S, left))
        if callable(look) and not landed(watch.check) and watch.holds(app, shape):
            await look(watch.check)
    if not watch.holds(app, shape):
        rt = app.shapes.get(shape)
        holds_check = getattr(watch.runner, "holds_check", None)
        if (app.state.endpoint_id == watch.eid and rt is watch.rt and rt.runner is watch.runner
                and landed(watch.check) and callable(holds_check) and not holds_check(watch.check)):
            # the same runtime and runner, the watched check landed and read by another call, which marked the runner
            # for a rebuild: it had failed — its failure is said (what that call recorded), nothing read or rebuilt
            # here. Anything else that marks a runner (a new login, a batch row's failed submit, a repair, an adopted
            # earlier block) is said as what it is: what the wait watched changed (review round 3)
            return _stopped_waiting(first, time.monotonic() - started, shape, "failed",
                                    _dispatch_error_suffix(rt.last_canary))
        return _stopped_waiting(first, time.monotonic() - started, shape, "moved")
    if not landed(watch.check):
        driver = watch.rt.block.driver
        return _still_coming_up(first, time.monotonic() - started, shape,
                                out=watch.runner.pending_check() is watch.check,
                                now=driver.cold().words if driver is not None else None)
    token = warmth.WATCH.set(watch)
    try:
        last = await asyncio.wait_for(_ensure_endpoint_up(app, shape, agent=agent, say_env=False),
                                      timeout=max(until - time.monotonic(), 0.0) + _WAIT_MARGIN_S)
    except warmth.WatchMoved as moved:
        return _stopped_waiting(first, time.monotonic() - started, shape, moved.args[0] if moved.args else "moved")
    except TimeoutError:   # the look could not be made in time (a busy session, a slow service): said, not waited out
        return _stopped_waiting(first, time.monotonic() - started, shape, "late")
    finally:
        warmth.WATCH.reset(token)
    if last.status in ("up", "provisioning") and last.block is None:
        last.block = first.block   # the receipt of this call's own yes (a one-call start still shows what it started)
    return _said_after_wait(app, _after_wait(first, last, time.monotonic() - started, shape))


def _began(first: EndpointStatus, shape: str) -> str:
    """The call's first answer as an answer after a wait carries it — everything it said once and its notes on the
    call's own arguments — less the offer of a wait (`_wait_advice`), which the wait has taken."""
    said = (first.notice or "").replace(_wait_advice(shape).strip(), "").strip()
    return f" As this call began: {said}" if said else ""


def _after_wait(first: EndpointStatus, last: EndpointStatus, waited_s: float, shape: str) -> EndpointStatus:
    """The answer of a wait whose look read the landed check: that look's, opening with how long it waited, then what
    the call's first answer said (`_began`)."""
    said = f"After waiting {display.ago(waited_s)}: {last.notice or ''}".strip()
    last.notice = (said if said.endswith((".", "!", "?", ")")) else f"{said}.") + _began(first, shape)
    return last


def _restated(first: EndpointStatus) -> EndpointStatus:
    """The call's first answer, given again after a wait: the same answer, its session spend read again at the tool
    boundary (`_fills_spend`), not as it stood when the wait began."""
    return EndpointStatus.model_validate(first.model_dump(
        exclude={"session_spend", "session_spend_unit", "session_spend_basis", "session_spend_other"}))


def _still_coming_up(first: EndpointStatus, waited_s: float, shape: str, *, out: bool,
                     now: str | None = None) -> EndpointStatus:
    """A wait that ended with the block still coming up: the call's first answer, saying so — and offering the wait
    again only while the check it watched is still out (`out`; past its time the next call sends it again)."""
    st = _restated(first)
    again = _wait_advice(shape) if out else " The next ensure_endpoint_up looks again."
    said = now or "the check sent to the block has not been answered yet."
    st.notice = f"Still coming up after waiting {display.ago(waited_s)}: {said}{again}" + _began(first, shape)
    return st


# Why a wait stopped with nothing read (`_stopped_waiting`), each in its own words (review round 2: a look the session's
# busy lock kept out was said as a check not answered yet, and a login gone as a stop or a teardown).
_STOPPED_WHY = {
    "moved": "this session's endpoint or block changed meanwhile (a stop, a teardown, a connect, or its runner "
             "rebuilt), so nothing more was looked at and this answer may be out of date — call ensure_endpoint_up to "
             "see where it stands.",
    "login": "the stored Globus login went away meanwhile, so the check's answer was not read and nothing was sent — "
             "call ensure_endpoint_up, which asks for the login first.",
    "late": "the check this call waited for has been answered, but this call could not read the answer in time (the "
            "session busy with another call, or a slow service) — call ensure_endpoint_up to see where the block "
            "stands.",
    "failed": "another call read the check this call waited for, and it had failed{detail}. That call's answer is the "
              "block's; call ensure_endpoint_up to see where it stands.",
}


def _stopped_waiting(first: EndpointStatus, waited_s: float, shape: str, why: str, detail: str = "") -> EndpointStatus:
    """A wait that read nothing — what it watched changed under it (`moved`), another call read its check and found it
    failed (`failed`, with that call's diagnosis: `detail`), the Globus login left (`login`), or its look could not be
    made in time (`late`): the answer is the call's first, saying why and that it may be out of date — never a
    bring-up, a check or a submit made to find out."""
    st = _restated(first)
    said = _STOPPED_WHY.get(why, _STOPPED_WHY["moved"]).replace("{detail}", detail)
    st.notice = f"Stopped waiting after {display.ago(waited_s)}: {said}" + _began(first, shape)
    return st


def _said_after_wait(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """What the looks of a wait left unsaid (`say_env=False`), said once by its answer, as `_ensure_endpoint_up` says
    it: a pending env's news and failure, and a Globus login that landed."""
    if note := envs.take_note(app):
        st.notice = f"{note} {st.notice}".strip() if st.notice else note
    st.env_failed = st.env_failed or envs.take_failed(app)
    calls._said_landed(app, st)
    envs.mark_said(app, st.notice)
    return st


# One look at the login node for checks the service still lists as queued (`_settle_by_evidence`): at most this long,
# only with at least `_EVIDENCE_MIN_S` of it to spend (the command takes two samples `scheduler_ops._EVIDENCE_GAP_S`
# apart), and never into the last `_EVIDENCE_RESERVE_S` of the call's budget (its final locked step and the answer).
_EVIDENCE_TIMEOUT_S = 25.0
_EVIDENCE_MIN_S = 10.0
