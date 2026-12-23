"""A campaign's pool on an endpoint hpc-bridge stood up over SSH: Globus Compute's own blocks (Parsl's engine), on a
user endpoint of its own (vault `Modules/parsl_pool.md`).

What makes the pool its own is a block request of its own, `hpcb_block`: the same line of hpc-bridge's template that
names the session's blocks in their user endpoints' logs. Its config: `init_blocks: 0` (nothing starts before a row is
admitted), `min_blocks: 0` (the template's literal), up to `max_blocks` one-node blocks, a `drain_period` that leaves
every task its whole bound before the block's walltime, and the pool's own `max_idletime`.
"""
from __future__ import annotations

import re
from typing import Any, ClassVar

from . import governance, pool_terms, resources, sched_channel, stewards, warmth
from .context import AppCtx, facility_key, facility_uep, sched_of, scheduler_of
from .models import CampaignTerms
from .notices.phrases import _skipped_end
from .pool_backend import OpenPool, PoolBusy, PoolPlan, PoolRefusal, PoolSpec
from .pool_terms import (
    POOL_IDLE_S,
    drain_words,
    draw_token,
    shortest_life_s,
    size_refusal,
    slot_factor,
    slot_words,
    worst_case,
)
from .sched_adapter import adapter_for
from .sched_channel import fig, iso_utc
from .terms import billing_cost, block_size, cost_line, with_default_gpus


def _pool_uec(app: AppCtx, spec: PoolSpec, *, workers: int | None, idle_s: float) -> dict[str, Any]:
    """The pool's runtime config (hpc-bridge's names; `dispatch_uec` maps it to the wire): the facility's compute
    defaults with the session's partition and account, never the session's block size."""
    uec = warmth._seed_uec(app, "compute", session_size=False)
    if spec.partition:
        uec["partition"] = spec.partition
    if spec.account:
        uec["account"] = spec.account
    for k in (*resources.SIZE_KEYS, resources.WORKERS, "hpcb_block"):
        uec.pop(k, None)
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, gpus=spec.gpus,
                                    whole_node=spec.whole_node)
    for k, v in upd.items():
        if v is None:
            uec.pop(k, None)
        else:
            uec[k] = v
    # the route's default GPUs, by the pool's partition, unless the pool asked its own (gpus: 0 included): a pool block
    # on Delta's personal `gpuA40x4` asked none, which sbatch refuses (review round 2 of the Delta shapes)
    with_default_gpus(app, uec, asked=spec.gpus is not None)
    uec.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
                "walltime": spec.walltime, "drain_period": spec.drain_period_s, "max_idletime": float(idle_s)})
    if workers:
        uec[resources.WORKERS] = int(workers)
    if spec.gpus:   # one worker per GPU, each pinned to its own (parsl sets CUDA_VISIBLE_DEVICES and its kin)
        uec["available_accelerators"] = int(spec.gpus)
    return uec


async def _deadline_local(app: AppCtx, deadline: float) -> tuple[str | None, tuple[str, str] | None]:
    """The deadline in the cluster's own local time (Slurm's --deadline is read in it), said by the login node once
    hpc-bridge's login channel is free (waited for, as the meter's reads are). (it, None) — or, not said just now,
    (None, (reason, why)): transient — login_channel_busy, or deadline_unread (review 2026-12, round 1: never a
    refusal naming the wrong cause)."""
    if (held := await sched_channel._login_free(app, sched_channel.LOGIN_BUSY_WAIT_S)) is not None:
        return None, ("login_channel_busy", sched_channel._busy_words(held, sched_channel.LOGIN_BUSY_WAIT_S))
    cmd = f'{sched_channel.local_time_sh(deadline)}; echo "HPCB_DEADLINE ${{__dl:-}}"'
    try:
        out = await sched_channel._login(app, cmd)
    except sched_channel.EndpointChanged:   # not sent: the open's entry answers busy / endpoint_changed (round 2)
        raise
    except Exception as exc:  # noqa: BLE001 - not said: the caller answers busy
        return None, ("deadline_unread", f"the login node did not say the deadline in its own local time "
                                         f"({type(exc).__name__}: {exc})")
    m = re.search(r"HPCB_DEADLINE (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", sched_channel._text(out))
    if m is not None:
        return m.group(1), None
    return None, ("deadline_unread", "the login node did not say the deadline in its own local time just now")


class ParslPool:
    """The SSH pool: planned by hpc-bridge's own template, which it wrote."""

    proves_end: ClassVar[bool] = True

    async def takes_pools(self, app: AppCtx) -> PoolRefusal | None:
        """Its template is hpc-bridge's own, and carries a pool's keys unless an older hpc-bridge wrote it."""
        takes = facility_uep(app).takes_pools
        adopt, eid = facility_uep(app).adopt_endpoint, app.state.endpoint_id
        if takes is None and adopt is not None and eid is not None:   # not read yet: read before anything is offered
            try:
                await adopt(eid)
            except Exception:  # noqa: BLE001 - not read: said below
                pass
            takes = facility_uep(app).takes_pools
        if takes is True:
            return None
        if takes is False:
            return PoolRefusal(
                "this endpoint was configured before hpc-bridge wrote a pool's keys "
                "(drain_period, max_idletime) into its template, so a pool's blocks would never drain before their "
                "walltime (a task taken as a block ends dies with it) and would idle-release at the endpoint's own "
                "window. To run campaigns here: teardown_endpoint, then connect_facility, to configure it again — or "
                "run_batch on the session's block.", reason="stale_template")
        return PoolRefusal(
            "the endpoint's template could not be read, so whether it renders a pool's "
            "keys (drain_period, max_idletime) is not known. Try again; if it persists, teardown_endpoint, then "
            "connect_facility, to configure it again.", reason="stale_template")

    def why_no_abort(self, app: AppCtx) -> str | None:
        return None

    def plan(self, app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
        """The pool's config and terms: the block's size and rate as the facility gives them, the idle release raised
        to a queue's minimum charge, the worst case to `deadline`."""
        probe = _pool_uec(app, spec, workers=None, idle_s=POOL_IDLE_S)
        size_refusal(app, spec, probe, words=("cores", "memory_gb", "whole_node", "gpus"), channel="ssh")
        size, shape = block_size(app, probe)
        sched = scheduler_of(app)
        got = resources.rate_of(size, shape, sched)
        if got is None or not got[0]:
            raise PoolRefusal("the pool's cost cannot be bounded: its partition's node size (or billing) is not known "
                              "— name cores= (or the partition hpc-bridge discovered) so a block's rate can be read",
                              reason="unbounded")
        rate, unit, _per = got
        min_h = shape.min_charge_h if shape is not None else None
        idle = max(float(spec.max_idletime or POOL_IDLE_S), float(min_h or 0.0) * 3600)
        workers = spec.workers_per_node or spec.gpus or size.gpus or size.cores or None
        uec = _pool_uec(app, spec, workers=workers, idle_s=idle)
        horizon = max(0.0, deadline - pool_terms._now())
        worst = worst_case(max_blocks=spec.max_blocks, rate=float(rate), walltime_s=spec.walltime_s, idle_s=idle,
                           min_charge_h=min_h, horizon_s=horizon, drain_s=spec.drain_period_s, scheduler=sched)
        worst = sched_channel._up(worst, 2)
        after = "one more" if adapter_for(sched).has_deadline else "two more (PBS has no --deadline)"
        life = shortest_life_s(idle, spec.drain_period_s, spec.walltime_s)
        charged, last = slot_words(life, min_h, spec.walltime)
        basis = (f"{spec.max_blocks} block slot(s) × {fig(float(rate))} {unit}/h, each slot's blocks back to back: "
                 f"a block lives at least {life:g} s (the idle release or the drain period) and is charged {charged}, "
                 f"so the {horizon / 3600:.4g} h to the deadline bill at most {slot_factor(life, min_h):.4g}× their "
                 f"hours, plus {after}, each charged {last}")
        partition = uec.get("partition")
        account = uec.get("account") or None
        line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
        terms = CampaignTerms(
            facility=facility_key(app), scheduler=sched, account=account, partition=partition, nodes_per_block=1,
            max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
            memory_gb=size.memory_gb, gpus_per_node=size.gpus, workers_per_node=workers, walltime=spec.walltime,
            task_walltime_s=spec.task_walltime_s, drain_period_s=spec.drain_period_s, max_idletime_s=idle,
            rate=float(rate), unit=unit, min_charge_h=min_h, worst_case=worst, basis=basis,
            deadline=iso_utc(deadline) or "",
            binds=governance.BINDS + (" Every pool block carries the deadline (Slurm --deadline)."
                                      if adapter_for(sched).has_deadline else
                                      " PBS has no --deadline: a pool block's own walltime is its end."),
            site_backstop=backstop or "none", max_charge=line.max_charge, charge_unit=line.charge_unit,
            charge_basis=line.charge_basis)
        shown = facility_uep(app).dispatch_uec(dict(uec))
        return PoolPlan(spec, uec, terms, float(rate), min_h, idle, workers, account, partition, deadline, unit, shown,
                        life=(f"{drain_words(spec.drain_period_s)}; released after {idle:g} s idle"
                              + _skipped_end(app)),
                        binds=governance.BINDS, own="its own block request (`hpcb_block`)")

    async def prepare(self, app: AppCtx, plan: PoolPlan, campaign_id: str, taken: frozenset[int]) -> OpenPool:
        """Its own block request drawn; on Slurm, the deadline said in the cluster's local time (`_deadline_local`: not
        said just now is PoolBusy); its blocks' steward placed, off app.lock, its key in the config the campaign keeps
        whole."""
        local: str | None = None
        if sched_of(app).has_deadline:
            local, unsaid = await _deadline_local(app, plan.deadline)
            if unsaid is not None:
                raise PoolBusy(unsaid[0], f"{unsaid[1]}, and every pool block carries it as --deadline")
        token = draw_token(taken)
        runtime = dict(plan.config)
        runtime["hpcb_block"] = token
        if local:
            runtime["scheduler_options"] = resources._with_line(runtime.get("scheduler_options"),
                                                                f"#SBATCH --deadline={local}")
        # a steward in each pool block, a witness (the stop stays the login shape's): its key in the config the
        # campaign keeps whole (hpc_bridge.stewards; stewards off: nothing, and the config as it was)
        prep = await stewards.prepare_pool(app, runtime, walltime_s=plan.spec.walltime_s)
        if prep is not None and prep.placement.mailbox:
            stewards.set_key(runtime, stewards.key_of(prep.placement.mailbox, campaign_id))
        return OpenPool(facility_uep(app).dispatch_uec(runtime), token, prep)
