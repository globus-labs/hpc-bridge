"""A campaign's pool on a facility's multi-user endpoint (Polaris, …): shaped by the facility's template, and
DRAIN-ONLY, since hpc-bridge has no channel to that facility's scheduler (vault `Modules/mep_pool.md`).

What it is: on such an endpoint hpc-bridge does not own the template, so a campaign's pool is what that template renders
or fixes. `fit_facility_pool` builds the config the pool would send and reads it back through the template, rule by
rule, refusing by name what the pool cannot use:
- KNOWN — rendered from the config or fixed by the template: max_blocks (the pool's), min_blocks 0, init_blocks 0,
  walltime (the pool's), nodes_per_block 1, and the idle release (max_idletime; the engine's 120 s where the template
  sets none, said so). Fixed at another value: `not_rendered`; computed: `unbounded`.
- RENDERED where it is used: drain_period (where the template takes none, each row starts only while its block has
  its task_walltime_s left — `row_engine.chunk_script(need_left_s=)`); max_workers_per_node for workers_per_node; both
  available_accelerators and max_workers_per_node for a pinned pool (`gpus` = one worker per GPU).
- THE POOL TOKEN (`hpcb_pool`; S3a: its own user endpoint): an unrendered key on an open schema, else at the
  start of worker_init on a strict one (where the schema lists it), else refused.
- The facility's schema bounds every value sent (`schema`); a required account is asked for (`needs_account`).
A key the template does not render is not sent (the template's own value stands); only `hpcb_pool` goes unrendered.
"""
from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass
from typing import Any, ClassVar

from . import pool_terms, resources, sched_channel, stewards, warmth
from .config import _parse_hhmmss
from .context import AppCtx, facility_key, facility_meta, facility_uep, scheduler_of
from .models import CampaignTerms
from .notices.phrases import more_cpus_clause, personal_route_pointer
from .pool_backend import OpenPool, PoolPlan, PoolRefusal, PoolSpec
from .pool_terms import (
    ENGINE_IDLE_S,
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
from .terms import billing_cost, block_size, cost_line, gpu_line_refusal

_MEP_UNREAD = ("this facility endpoint's template could not be read, so what a pool there would render — its blocks, "
               "walltime and idle release — is not known (a campaign there is shaped by it). Try again; if it "
               "persists, use run_batch on the session's block")


FACILITY_BINDS = ("The envelope binds what hpc-bridge starts: this campaign's pool, at most its max_blocks blocks at "
                  "once. It cannot bind a shell or code it cannot see — a qsub or sbatch inside a row, Python's "
                  "subprocess. A hard cap needs the site: an sbank suballocation, a Slurm GrpTRESMins, or a small "
                  "dedicated account.")


@dataclass
class _Fitted:
    """A facility endpoint's pool as its template will run it: the runtime config (hpc-bridge's names), the wire config
    (the facility's names; every key rendered but `hpcb_pool`), and what the template makes of it."""

    runtime: dict[str, Any]
    wire: dict[str, Any]
    idle_s: float
    idle_said: str
    drain_s: int
    workers: int | None
    uep_exit_s: int | None
    scheduler: str
    usable_cpus: int | None = None   # the CPUs the template gives a block's worker (uep_template.usable_cpus), if set


def fit_facility_pool(app: AppCtx, spec: PoolSpec, *, pool_token: int | None,
                      min_charge_h: float | None = None, steward: dict[str, str] | None = None) -> _Fitted:
    """The pool's config on the bound facility endpoint, gated by its template (see the section's note). Raises
    PoolRefusal (reason mep | not_rendered | unbounded | schema | invalid | needs_account). `pool_token` (`hpcb_pool`)
    None: the config without it (the ask), its place still checked. `steward`: the pool blocks' steward key
    (stewards.KEY), which the facility's dispatch_uec turns into the first line of worker_init."""
    from . import template_render, uep_template

    uep = facility_uep(app)
    text = uep.template_text
    if not isinstance(text, str) or not text.strip():
        raise PoolRefusal(_MEP_UNREAD, reason="mep")
    try:
        template_render.names(text)
    except template_render.TemplateUnread as e:
        raise PoolRefusal(f"this facility endpoint's template cannot be read — {e} — so what a pool there would render "
                          "is not known; use run_batch on the session's block", reason="mep") from None
    raw_schema = uep.schema
    schema: dict[str, Any] = raw_schema if isinstance(raw_schema, dict) else {}
    raw_props = schema.get("properties")
    props: dict[str, Any] = raw_props if isinstance(raw_props, dict) else {}
    strict = schema.get("additionalProperties") is False
    kmap = dict(uep.key_map)
    sched = scheduler_of(app)

    def wk(k: str) -> str:
        return str(kmap.get(k, k))

    def renders(k: str) -> bool:
        return template_render.renders(text, wk(k)) and (not strict or wk(k) in props)

    def not_rendered(k: str, why: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template does not render `{wk(k)}`: {why}", reason="not_rendered")

    # the size words: only where the facility's own template takes them (`gpus` is the pin, below)
    for word, key in (("cores", resources.CORES), ("memory_gb", resources.MEM), ("whole_node", resources.WHOLE)):
        if getattr(spec, word) is not None and not (uep.takes_size_key is not None and uep.takes_size_key(key)):
            raise not_rendered(key, f"the facility's endpoint sets the block size — leave {word}= out")
    rt = warmth._seed_uec(app, "compute", session_size=False)   # the facility's compute defaults, fitted to its schema
    for k in (*resources.SIZE_KEYS, resources.WORKERS, "hpcb_block", "hpcb_pool", "max_idletime", "drain_period",
              "available_accelerators"):
        rt.pop(k, None)
    if spec.partition:
        rt["partition"] = spec.partition
    if spec.account:
        rt["account"] = spec.account
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, whole_node=spec.whole_node)
    rt.update({k: v for k, v in upd.items() if v is not None})
    size_refusal(app, spec, rt, words=("cores", "memory_gb", "whole_node"), channel="mep")
    rt.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
               "min_blocks": 0, "walltime": spec.walltime})
    if renders("drain_period"):
        rt["drain_period"] = int(spec.drain_period_s)
    if spec.max_idletime is not None:
        if not renders("max_idletime"):
            raise not_rendered("max_idletime", "its blocks' idle release is the template's own — leave "
                                               "max_idletime out")
        rt["max_idletime"] = round(max(float(spec.max_idletime), float(min_charge_h or 0.0) * 3600))
    elif min_charge_h and renders("max_idletime"):   # never below the queue's minimum charge (§7)
        held = uep_template.unsent_value(text, "max_idletime", runtime=template_render.client_runtime(),
                                         endpoint_version=uep.endpoint_version)
        if not isinstance(held, int | float) or held < min_charge_h * 3600:
            rt["max_idletime"] = math.ceil(min_charge_h * 3600)
    if spec.gpus:   # a pinned pool: one worker per GPU, each its own device (parsl's available_accelerators; A9)
        missing = [wk(k) for k in ("available_accelerators", "max_workers_per_node") if not renders(k)]
        if missing:
            raise PoolRefusal(f"gpus={spec.gpus} pins one worker per GPU, which needs this facility's template to "
                              f"render available_accelerators and max_workers_per_node; it does not render "
                              f"{', '.join(missing)} — leave gpus out (unpinned)", reason="not_rendered")
        if spec.workers_per_node is not None and spec.workers_per_node != spec.gpus:
            raise PoolRefusal(f"workers_per_node {spec.workers_per_node} with gpus={spec.gpus}: a pinned pool runs one "
                              f"worker per GPU — leave workers_per_node out, or send {spec.gpus}")
        rt["available_accelerators"] = int(spec.gpus)
        rt["max_workers_per_node"] = int(spec.gpus)
    elif spec.workers_per_node is not None:
        if not renders("max_workers_per_node"):
            raise not_rendered("max_workers_per_node", "it fixes its own workers per node — leave workers_per_node out")
        rt["max_workers_per_node"] = int(spec.workers_per_node)
    # the pool's own user endpoint: the service keys one on the config it is sent
    wi_key = wk("worker_init")
    if not strict:
        if pool_token is not None:
            rt["hpcb_pool"] = int(pool_token)
    elif wi_key in props and template_render.renders(text, wi_key):
        if pool_token is not None:
            own = str(rt.get("worker_init") or "").strip()
            rt["worker_init"] = f"true hpcb_pool={int(pool_token)}" + (f"; {own}" if own else "")
    else:
        raise PoolRefusal("this facility's schema is strict and takes no worker_init, so no value can make the pool "
                          "its own user endpoint (its blocks would be the session's) — campaigns cannot run here; use "
                          "run_batch on the session's block", reason="not_rendered")
    if steward is not None:
        stewards.set_key(rt, steward)
    wire = dict(uep.dispatch_uec(dict(rt)))
    for k in list(wire):   # not rendered: not sent — the template's own value stands (read below)
        if k in ("compute", "interface") or (k != "hpcb_pool" and not template_render.renders(text, k)):
            wire.pop(k)   # (compute, interface: hpc-bridge's own markers, never a facility template's keys)

    for k, v in wire.items():   # the schema first: the endpoint checks a config against it before it renders
        if isinstance(props.get(k), dict) and (why := uep_template._schema_problem(k, v, props[k])) is not None:
            raise PoolRefusal(f"`{k}`={v!r}: {why}", reason="schema")
    missing_keys = [k for k in (schema.get("required") or []) if isinstance(k, str) and k not in wire]
    if missing_keys == [wk("account")]:
        raise PoolRefusal("this facility charges every block to an account, and neither the pool nor the session "
                          "names one: ask the user which account (project) to charge, then send pool.account",
                          reason="needs_account")
    if missing_keys:
        raise PoolRefusal(f"the facility's schema requires {missing_keys}", reason="schema")
    try:   # submitted by hpc-bridge: rendered with the runtime its SDK sends, as the endpoint's version passes it
        cfg = template_render.render(text, wire, runtime=template_render.client_runtime(),
                                     endpoint_version=uep.endpoint_version)
    except template_render.TemplateUnread as e:
        if e.name is not None:
            raise PoolRefusal(f"this facility's template cannot be read here — {e} — so what a pool there would "
                              "render cannot be told; campaigns cannot run here; use run_batch on the session's block",
                              reason="unbounded") from None
        raise PoolRefusal(f"this facility's template does not render for the pool's config ({e}), so its blocks, "
                          "walltime and idle release are not known — campaigns cannot run here; use run_batch on the "
                          "session's block", reason="unbounded") from None
    if (directive := uep_template.template_directive(cfg, wire, scheduler_of(app))) is not None:
        raise PoolRefusal(f"this facility's template {directive}, so the terms would not describe the blocks that "
                          "run; campaigns cannot run here; use run_batch on the session's block", reason="unbounded")

    def fixed(key: str, got: Any, want: Any, fix: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template gives {key} as {template_render.said(repr(got))}, not the pool's "
                           f"own, and the pool needs {want!r} — {fix}", reason="not_rendered")

    def unread(key: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template gives no {key} the pool can read, so the pool cannot be bounded "
                           "— campaigns cannot run here; use run_batch on the session's block", reason="unbounded")

    for key, want, dflt, fix in (
            ("max_blocks", spec.max_blocks, 1, "ask for that many blocks at most"),
            ("min_blocks", 0, 0, "a campaign holds no block, so campaigns cannot run here"),
            ("init_blocks", 0, 1, "a campaign starts no block before a row, so campaigns cannot run here"),
            ("nodes_per_block", 1, 1, "a campaign's pool runs one-node blocks, so campaigns cannot run here")):
        got = uep_template.read(cfg, key, dflt)
        if not isinstance(got, int) or isinstance(got, bool):
            raise unread(key)
        if got != want:
            raise fixed(key, got, want, fix)
    wall = uep_template.walltime_of(cfg, sched, adapter_for(sched).default_block_walltime)
    if not isinstance(wall, str) or not _parse_hhmmss(wall):
        raise unread("walltime")
    if float(_parse_hhmmss(wall)) != spec.walltime_s:
        raise fixed("walltime", wall, spec.walltime, f"ask for walltime {wall!r}")
    idle = uep_template.read(cfg, "max_idletime", None)
    if idle is None:
        idle_s, said = ENGINE_IDLE_S, f"{ENGINE_IDLE_S:g} s — the engine's default; the template doesn't set it"
    elif isinstance(idle, int | float) and not isinstance(idle, bool) and idle > 0:
        idle_s = float(idle)
        said = f"{idle_s:g} s" + ("" if wk("max_idletime") in wire else " (the template's)")
    else:
        raise unread("max_idletime")
    # the drain_period that renders (the pool's own where the template takes it): a shorter one cycles blocks faster
    drain = uep_template.read(cfg, "drain_period", None)
    if drain is not None and (isinstance(drain, bool) or not isinstance(drain, int | float) or drain < 0):
        raise unread("drain_period")
    if wk("drain_period") in wire and int(drain or 0) != rt["drain_period"]:
        raise fixed("drain_period", drain, rt["drain_period"], "campaigns cannot run here")
    got_exit = uep_template.uep_exit(cfg)
    # the workers parsl runs: the template's max_workers_per_node, at most one per CPU its worker gets (PARSL_CORES —
    # the field report's block ran 1 worker where the terms had said the template's 128)
    return _Fitted(runtime=rt, wire=wire, idle_s=idle_s, idle_said=said, drain_s=int(drain or 0),
                   workers=uep_template.workers_of(cfg, sched), uep_exit_s=got_exit[2] if got_exit else None,
                   scheduler=sched, usable_cpus=uep_template.usable_cpus(cfg, sched))


def _usable_words(app: AppCtx, spec: PoolSpec, size: resources.Size, partition: str | None, cpus: int | None,
                  workers: int | None) -> str:
    """Where a block's worker gets fewer CPUs than the block may hold and bill, the CPUs a row's processes can use and
    how to get more (`more_cpus_clause`), said in the terms' basis — never the node's count alone (the Anvil field
    report of 2026-12-09). The session's rule (notices.spend `_usable_cpus_sentence`): a whole node that gives its
    worker fewer than its cores, or a block the template sizes that may be a whole node; not a slice, nor a size the
    pool asked where the partition decides."""
    cores, whole = size.cores, size.whole_node
    if cpus is None or whole is False or (whole and cores is not None and cpus >= cores):
        return ""
    if whole is None and (spec.cores is not None or spec.memory_gb is not None or spec.whole_node is False):
        return ""   # a size the pool asked (a slice), where the partition decides: as the session's (review round 2)
    held = (f" of the {cores} a block holds and bills" if whole and cores is not None else
            " of the whole node a block bills" if whole else ", though a block may hold — and bill — the whole node")
    ran = f", shared by its {workers} worker{'' if workers == 1 else 's'}" if workers is not None else ""
    return (f"; a row's processes can use {cpus} CPU{'' if cpus == 1 else 's'}{held}: the block's worker gets "
            f"cores_per_node {cpus} (Slurm --cpus-per-task={cpus}){ran} — "
            + more_cpus_clause(app, cpus, partition, whole=bool(spec.whole_node), arg="pool cores: N",
                               gpus=bool(spec.gpus or size.gpus)))


async def _place_steward(app: AppCtx, plan: PoolPlan, token: int, cid: str,
                         fitted: _Fitted) -> tuple[dict[str, Any], stewards.Prepared | None]:
    """A facility pool's steward (off app.lock): the placement (stewards.prepare_pool, facility: the install and a
    credential this process laid down there must cover the pool's walltime), then the pool fitted again with its key —
    taken only where the template renders the steward's line added before what it renders with none
    (stewards.adds_only_the_steward) and the schema's bounds still hold. Anything else: the pool's config as it was,
    and why none (`not_rendered`), its placement's mailbox discarded. Returns (the wire to send, the placement)."""
    prep = await stewards.prepare_pool(app, fitted.runtime, walltime_s=plan.spec.walltime_s, facility=True)
    if prep is None or not prep.placement.mailbox:
        return fitted.wire, prep
    key = stewards.key_of(prep.placement.mailbox, cid)
    text = stewards.snippet(prep.placement.mailbox, cid, plan.spec.walltime_s, wait=True)
    try:
        keyed = await asyncio.to_thread(fit_facility_pool, app, plan.spec, pool_token=token, min_charge_h=plan.min_h,
                                        steward=key)
        ok = await asyncio.to_thread(stewards.adds_only_the_steward, app, fitted.wire, keyed.wire, text)
    except PoolRefusal:
        ok = False
    if ok:
        return keyed.wire, prep
    await stewards.discard(app, prep)
    return fitted.wire, stewards.Prepared(stewards.Placement(None, "not_rendered"))


class MepPool:
    """The facility endpoint's pool: planned by reading the facility's own template back."""

    proves_end: ClassVar[bool] = False

    async def takes_pools(self, app: AppCtx) -> PoolRefusal | None:
        """Any facility endpoint may: its template, read here if it was not yet, decides pool by pool (`plan`)."""
        load = facility_uep(app).load_template
        if facility_uep(app).template_text is None and load is not None:
            try:   # the template not read yet: read before anything is offered
                await load()
            except Exception:  # noqa: BLE001 - not read: fit_facility_pool refuses by name (mep)
                pass
        return None

    def why_no_abort(self, app: AppCtx) -> str | None:
        return ("at_deadline 'abort' cannot be done on a facility "
                "endpoint (hpc-bridge has no channel to its scheduler, so nothing here can end the "
                "pool): send at_deadline 'drain' — the campaign stops admitting at its deadline. "
                + personal_route_pointer(app))

    def plan(self, app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
        """The pool the template gives (`fit_facility_pool`) and its terms: the rate in the facility's billing where
        its weights are known, else node-hours; the worst case with two walltimes after the horizon (no --deadline
        reaches a facility's blocks); the idle release as the usual end, the walltime as the sure one (#258, S6)."""
        from . import uep_template

        parts = facility_meta(app).partitions
        seed = warmth._seed_uec(app, "compute", session_size=False)
        partition = spec.partition or seed.get("partition")
        shape = resources.shape_of(parts, partition)
        if (why := gpu_line_refusal(app, seed, shape)) is not None:   # the entry's own GPU line, GPU-less partition
            raise PoolRefusal(why)
        min_h = shape.min_charge_h if shape is not None else None
        node_gpus = None if shape is None else shape.node_gpus
        if spec.gpus and node_gpus == 0:
            raise PoolRefusal(f"gpus={spec.gpus}: queue {partition!r} has no GPUs (its nodes, as the registry knows "
                              "them) — leave gpus out, or name a GPU queue")
        if spec.gpus and node_gpus is not None and spec.gpus > node_gpus:
            raise PoolRefusal(f"gpus={spec.gpus}: a node of queue {partition!r} has {node_gpus} GPUs — ask for gpus="
                              f"{node_gpus} or fewer (one worker each)")
        fit = fit_facility_pool(app, spec, pool_token=None, min_charge_h=min_h)
        size, _shape = block_size(app, fit.runtime)
        got = resources.rate_of(size, shape, fit.scheduler)
        # none known (a whole node whose cores are not): its one node an hour — nothing meters a facility pool's blocks
        # in another unit, so the envelope opens in node-hours
        rate, unit = (got[0], got[1]) if got is not None and got[0] else (1.0, sched_channel.NODE_HOURS)
        horizon = max(0.0, deadline - pool_terms._now())
        worst = sched_channel._up(worst_case(max_blocks=spec.max_blocks, rate=rate, walltime_s=spec.walltime_s,
                                             idle_s=fit.idle_s, min_charge_h=min_h, horizon_s=horizon,
                                             drain_s=fit.drain_s or None, scheduler=fit.scheduler, after=2), 2)
        ends = (f"idle release: {fit.idle_said}; a block is released after it"
                + uep_template.skipped_end(fit.uep_exit_s, end=f"at its walltime ({spec.walltime})")
                + ", which this bound counts")
        blocks = (f"{spec.max_blocks} one-node block(s), billed in node-hours" if unit == "node-hours" else
                  f"{spec.max_blocks} block(s) × {fig(rate)} {unit} an hour")
        pinned = ""
        if spec.gpus:
            pinned = ((f"; pinned: {spec.gpus} of the node's {node_gpus} GPUs, one worker each"
                       + (" (the whole node bills)" if spec.gpus < node_gpus else "")) if node_gpus else
                      f"; pinned: {spec.gpus} workers, one GPU each (the node's GPU count is not known here)")
        life = shortest_life_s(fit.idle_s, fit.drain_s or None, spec.walltime_s)
        charged, last = slot_words(life, min_h, spec.walltime)
        basis = (f"{blocks}, back to back for the {horizon / 3600:.4g} h to the deadline — a block lives at least "
                 f"{life:g} s and is charged {charged}, so those hours bill at most {slot_factor(life, min_h):.4g}× — "
                 f"plus two more past it (no --deadline reaches a facility's blocks), each charged {last}; {ends}"
                 f"{pinned}"
                 + _usable_words(app, spec, size, partition, fit.usable_cpus, fit.workers))
        binds = (FACILITY_BINDS + " Drain-only: a facility endpoint gives hpc-bridge no channel to its scheduler, so "
                 "it cannot read or end this pool's blocks — a drain stops admission and each block ends by itself; "
                 + drain_words(fit.drain_s) + ". " + personal_route_pointer(app))
        account = fit.runtime.get("account") or None
        line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
        terms = CampaignTerms(
            facility=facility_key(app), scheduler=fit.scheduler, account=account, partition=partition,
            nodes_per_block=1, max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
            memory_gb=size.memory_gb, gpus_per_node=node_gpus or spec.gpus or size.gpus, workers_per_node=fit.workers,
            usable_cpus=fit.usable_cpus, walltime=spec.walltime, task_walltime_s=spec.task_walltime_s,
            drain_period_s=fit.drain_s, row_walltime_check=fit.drain_s == 0, max_idletime_s=fit.idle_s, rate=rate,
            unit=unit, min_charge_h=min_h, worst_case=worst, basis=basis, deadline=iso_utc(deadline) or "", binds=binds,
            site_backstop=backstop or "none", max_charge=line.max_charge,
            charge_unit=line.charge_unit, charge_basis=line.charge_basis)
        return PoolPlan(spec, fit.runtime, terms, rate, min_h, fit.idle_s, fit.workers, account, partition, deadline,
                        unit, fit.wire, life=f"{drain_words(fit.drain_s)}; released after {fit.idle_s:g} s idle",
                        binds=FACILITY_BINDS, own="its pool token (`hpcb_pool`)", no_abort=(
                            "drain-only here: a facility endpoint gives hpc-bridge no channel to its scheduler, "
                            "so an abort cannot be done"))

    async def prepare(self, app: AppCtx, plan: PoolPlan, campaign_id: str, taken: frozenset[int]) -> OpenPool:
        """Its pool token (`hpcb_pool`) where its template lets one ride, and a steward in each pool block, ITS stop:
        its key in the config the campaign keeps whole, only where the template carries it as an added line (stewards
        off: nothing, and the config as it was)."""
        token = draw_token(taken)
        fitted = await asyncio.to_thread(fit_facility_pool, app, plan.spec, pool_token=token, min_charge_h=plan.min_h)
        wire, prep = await _place_steward(app, plan, token, campaign_id, fitted)
        return OpenPool(wire, token, prep)
