"""A block's terms as the bound facility will receive them: its queue and account and where each came from, what it
holds and what it may cost (`BlockTerms`), whether a size request is refused, and the facility's own word for a queue.
The notices say these; this module only works them out."""
from __future__ import annotations

import re
from collections.abc import Collection, Mapping
from typing import Any, Literal, NamedTuple

from . import config, queues, resources
from .config import _parse_hhmmss
from .context import (
    AppCtx,
    ShapeRuntime,
    facility_caps,
    facility_meta,
    facility_ssh,
    facility_uep,
    sched_of,
    scheduler_of,
)
from .cost import _block_nodes
from .models import (
    BLOCK_WALLTIME,
    AccountSource,
    BlockTerms,
    PartitionShape,
    QueueSource,
    SizeSource,
    WalltimeSource,
)
from .sched_adapter import scheduler_named


def wire_keys(app: AppCtx, uec: dict) -> set[str]:
    """The config keys (hpc-bridge's names) the facility actually receives for `uec`: a facility endpoint renames keys
    (its `key_map`) and drops what its published schema forbids at the wire (`dispatch_uec`), so a value in the runtime
    config may never reach it. Every other facility sends the config as it is."""
    uep = facility_uep(app)
    try:
        sent = uep.dispatch_uec(dict(uec))
    except Exception:  # noqa: BLE001 - a facility that cannot say: read the config as sent
        sent = uec
    kmap = uep.key_map
    return {k for k, v in uec.items() if v not in (None, "") and kmap.get(k, k) in sent}


def _hhmmss(secs: int) -> str:
    return f"{secs // 3600:02d}:{secs % 3600 // 60:02d}:{secs % 60:02d}"


def walltime_arg(value: object) -> str | None:
    """ensure_endpoint_up's `walltime=` as the block's config carries it (HH:MM:SS), or None where it is not one:
    H:MM:SS or HH:MM:SS — hours may pass 24 (48:00:00 is two days), minutes under 60 — in whole minutes, at least one.
    parsl writes Slurm's --time in whole minutes, rounded down (`wtime_to_minutes`): seconds would be lost, and under a
    minute is --time=0, which Slurm reads as NO limit while the terms counted seconds (review of #319). Never Slurm's
    D-HH:MM:SS, which PBS does not read: one form on every scheduler. No queue's limit is known here: the facility's
    scheduler refuses a block over it (a REJECTED submission)."""
    m = BLOCK_WALLTIME.fullmatch(value) if isinstance(value, str) else None
    if m is None or int(m.group(3)) != 0:
        return None
    secs = int(m.group(1)) * 3600 + int(m.group(2)) * 60
    return _hhmmss(secs) if secs >= 60 else None


def walltime_refusal(app: AppCtx, uec: Mapping[str, Any], walltime: str) -> str | None:
    """Why the block cannot take `walltime` (ensure_endpoint_up's, checked: `walltime_arg`) — nothing is set or started
    then — or None. `uec`: the compute config as it would be with it.
    - a facility endpoint that does not take one: its strict schema has no such setting, or its published template
      does not render it (`takes_size_key`, under the facility's own name for it, `key_map`) — it would be dropped on
      the way;
    - a walltime the facility's own scheduler_options set (`Size.walltime_s`, resources.options_size): parsl writes the
      config's first, so that line stands over it."""
    from .notices.phrases import personal_route_pointer

    uep = facility_uep(app)
    if not facility_caps(app).owns_template:
        takes = uep.takes_size_key
        if not (takes("walltime") if takes is not None else "walltime" in wire_keys(app, dict(uec))):
            wire = uep.key_map.get("walltime", "walltime")
            return (f"this facility's endpoint fixes the block's walltime: its published template has no `{wire}` "
                    f"setting, so walltime={walltime!r} would be dropped on the way and the facility's own walltime "
                    "used. Nothing in this call was set or started: leave walltime= out and send the rest of it again, "
                    "telling the user the facility's template fixes how long a block runs. "
                    + personal_route_pointer(app))
    own = block_size(app, uec)[0].walltime_s
    if own is not None and own != _parse_hhmmss(walltime):
        said = _hhmmss(own) if own else "one hpc-bridge cannot read"
        return (f"walltime={walltime!r}: this facility's own scheduler_options set the block's walltime ({said}), and "
                "that line stands over the one hpc-bridge sends. Nothing in this call was set or started: leave "
                "walltime= out and send the rest of it again, telling the user the facility's configuration fixes how "
                "long a block runs.")
    return None


def block_terms(app: AppCtx, rt: ShapeRuntime, *, named: Collection[str] = ()) -> BlockTerms:
    """The block `rt` would start, or did (BlockTerms): its queue and account and where each came from, its size and
    walltime (and where it came from) — only what the facility actually receives (`wire_keys`): a value its schema drops
    is the facility's own default (None), never ours. `named`: the keys ("partition", "account", "walltime") THIS call
    passed; a key chosen by an earlier call this binding is in `app.compute_choice` (a runtime seeded after a stop
    carries it too); anything else is the facility's default, whose source was recorded with the binding
    (`app.terms_origin`)."""
    uec = rt.user_endpoint_config
    origin = app.terms_origin
    sent = wire_keys(app, uec)

    def chosen(key: str) -> Literal["this_call", "earlier_call"] | None:
        return "this_call" if key in named else "earlier_call" if key in app.compute_choice else None

    queue = str(uec["partition"]) if "partition" in sent else None
    queue_source: QueueSource
    if queue is None:
        queue_source = "facility_template"
    else:
        queue_source = chosen("partition") or (origin.partition if origin is not None else "registry")
    account = str(uec["account"]) if "account" in sent else None
    account_source: AccountSource
    if account is not None:  # a configured default account is only ever the HPC_BRIDGE_ACCOUNT preset
        account_source = chosen("account") or "env"
    elif origin is not None and origin.account_needed is False and not facility_meta(app).account_required:
        account_source = "none_needed"
    else:
        account_source = "none_set"
    nodes = _block_nodes(rt, app) if "nodes_per_block" in sent else None  # not sent: the facility's own size
    walltime = str(uec["walltime"]) if "walltime" in sent else None
    walltime_source: WalltimeSource | None = (chosen("walltime") or "default") if walltime is not None else None
    size, shape = block_size(app, uec, sent)
    # a node count or walltime the facility's own scheduler_options set stands over the config's (parsl writes its own
    # first: resources.options_size): the terms count the larger; a walltime set there that cannot be read leaves the
    # most it can bill not known
    if nodes is not None:
        nodes = max(nodes, size.nodes)
    secs = block_wall_s(uec, size, sent)
    if secs != _parse_hhmmss(walltime):
        walltime = _hhmmss(secs) if secs else None
        walltime_source = "default" if secs else None   # the facility's own line (walltime= is refused over it)
    # the most it can bill runs past the walltime by the charge allowance (a facility may bill a job past it), or to the
    # queue's minimum charge, in the allocation's own unit where the registry states one (`cost_line`, the one writer
    # every terms model shares)
    got = resources.rate_of(size, shape, scheduler_of(app))
    min_h = resources.min_hours(shape, got[0] if got is not None and got[1] == resources.BILLING_UNITS else None)
    billed = resources.billed_hours(secs, min_h) * 3600 if secs > 0 else 0
    line = cost_line(app, resources.charge(size, shape, billed) if nodes is not None else None, shape)
    size_source: SizeSource
    if size.proposed:   # its cores are hpc-bridge's proposal, whatever else this call named (the node count)
        size_source = "proposed"
    elif set(named) & set(resources.SIZE_KEYS):
        size_source = "this_call"
    elif any(k in app.compute_choice for k in resources.SIZE_KEYS):
        size_source = "earlier_call"
    elif size.by_partition:
        size_source = "partition"
    else:
        size_source = "facility"
    return BlockTerms(
        facility=app.machine or config.machine() or facility_meta(app).name,
        queue=queue, queue_source=queue_source, account=account, account_source=account_source,
        account_required=facility_meta(app).account_required,
        account_hint=origin.account_hint if origin is not None else None,
        nodes=nodes, walltime=walltime, walltime_source=walltime_source,
        # node-hours (the session spend's unit) up to the cent, never under the hours a block can bill
        max_node_hours=resources.cents_up(nodes * billed / 3600) if nodes is not None and secs > 0 else None,
        min_charge_h=min_h,
        compute_only=not facility_caps(app).has_login_channel,
        whole_node=size.whole_node, cores_per_node=size.cores, memory_gb=size.memory_gb,
        memory_default=size.memory_default,
        # a whole node's: the GPUs it holds and bills (all its node's, where known), not only those asked
        gpus_per_node=(resources.gpus_held(size, shape) or size.gpus) if size.whole_node is True else size.gpus,
        gpus_at_most=resources.gpus_vary(size, shape),
        usable_cpus=size.usable_cpus,
        size_source=size_source,
        cores_asked=size.cores_asked, memory_share_mb=resources.enforced_share_mb(shape),
        memory_share_known=not resources.share_unknown(shape),
        size_why=_size_why(size, app),
        max_charge=line.max_charge, charge_basis=line.charge_basis, charge_unit=line.charge_unit,
        quick_partition=quick_partition(app, queue),
    )


class CostLine(NamedTuple):
    """THE cost line of every terms model — BlockTerms, JobTerms, CampaignTerms and SwarmTerms (`cost_line`): the most
    it can be charged, `max_charge` in `charge_unit` and how that is reached (`charge_basis`) — all None where the
    partition's charge weights are not known: nothing here is in the scheduler's billing to convert."""

    max_charge: float | None = None
    charge_unit: str | None = None
    charge_basis: str | None = None


def cost_line(app: AppCtx, cost: tuple[float, str] | None, shape: PartitionShape | None) -> CostLine:
    """`cost` — the most a block, a job, a campaign's pool or a swarm can bill in Slurm's billing units, and how that
    is reached (resources.charge; a job's, pool's or swarm's worst case and basis: `billing_cost`) — as every terms
    model states it (step 3 of the one spend system, vault `Planned/One spend system.md` §6; the user's D3): in the
    allocation's own unit where the registry states one for the partition's kind (AllocationUnits: Delta's GPU-hours,
    billing ÷ 1000, rounded up to the cent, its billing said in the basis); else billing units — or, on a facility
    stating no allocation units, the allocation listing's unit (Anvil's SU, which a billing unit is there). So a
    registry unit's name on a charge always means the terms converted it (the live runner reads its factor so), never a
    listing's label on a raw figure. None: an empty line."""
    if cost is None:
        return CostLine()
    units = facility_meta(app).allocation_units
    charge_unit = (getattr(app, "charge_unit", None) if units is None else None) or resources.BILLING_UNITS
    name = units.unit_for(shape) if units is not None else None
    if units is not None and name:
        cost, charge_unit = resources.in_units(cost, name, units.billing_per_unit), name
    return CostLine(cost[0], charge_unit, cost[1])


def own_unit(app: AppCtx, unit: str, shape: PartitionShape | None) -> tuple[str, float]:
    """The unit the allocation counts a block or job on partition `shape` in, as `cost_line` names it, and how many of
    them one `unit` of an envelope's is: Delta's GPU-hours, a thousandth of a billing unit each; Anvil's SU, one. An
    envelope in node-hours, or a partition whose charge weights are not known, is in its own (`billing_cost`)."""
    if unit != resources.BILLING_UNITS or shape is None or not shape.billing:
        return unit, 1.0
    units = facility_meta(app).allocation_units
    if units is None:
        return app.charge_unit or unit, 1.0
    name = units.unit_for(shape)
    return (name, 1.0 / units.billing_per_unit) if name else (unit, 1.0)


def own_columns(app: AppCtx, unit: str, partition: str | None) -> dict[str, Any]:
    """`own_unit` as a ledger row keeps it (`own_unit`, `own_rate`), from the terms its yes was given on: so what the
    row bills is said in its allocation's unit for as long as it bills, whatever facility is bound by then. {}: that is
    the envelope's own unit."""
    name, per = own_unit(app, unit, resources.shape_of(facility_meta(app).partitions, partition))
    return {} if name == unit else {"own_unit": name, "own_rate": per}


def block_wall_s(uec: Mapping[str, Any], size: resources.Size, sent: Collection[str]) -> int:
    """How long a block of config `uec` may run, in seconds, as its terms say it: its walltime where the facility takes
    one (`sent`: `wire_keys`) — or a longer one its own scheduler_options set; 0: not known."""
    secs = _parse_hhmmss(uec.get("walltime")) if "walltime" in sent else 0
    if size.walltime_s is not None and (size.walltime_s == 0 or size.walltime_s > secs):
        return size.walltime_s
    return secs


def billing_cost(worst: float, unit: str, basis: str, shape: PartitionShape | None) -> tuple[float, str] | None:
    """A job's, a campaign pool's or a swarm's worst case as `cost_line` reads it: (`worst`, `basis`) where it is in
    the scheduler's billing units on a partition whose charge weights are known — as a block's cost is
    (resources.charge) — else None (node-hours on a PBS queue with no weights: already the allocation's unit; Slurm's
    default billing of a partition whose weights are not known: no unit to convert it to)."""
    if unit != resources.BILLING_UNITS or shape is None or not shape.billing:
        return None
    return float(worst), basis


# how a basis converted to an allocation's own unit ends (resources.in_units): "= 525 billing units, 1000 per GPU-hour"
_CONVERTED = re.compile(r" = (\S+ billing units, \S+ per .+)$")


def cost_words(t: Any, unit: str) -> str:
    """Terms `t`'s cost line (`max_charge`, `charge_unit`, `charge_basis`: any terms model) as a proposal says it beside
    its worst case in `unit`, where it says more: " (= 0.53 GPU-hours, the allocation's own unit: 525 billing units,
    1000 per GPU-hour)", or " (= 4.2 SU, as the facility's allocation listing counts it)" — "" where the line is empty
    or in `unit` itself."""
    charge, name = getattr(t, "max_charge", None), getattr(t, "charge_unit", None)
    basis = getattr(t, "charge_basis", None)
    if charge is None or not name or name == unit:
        return ""
    said = resources.charge_fig(float(charge))
    if (m := _CONVERTED.search(str(basis or ""))) is not None:
        return f" (= {said} {name}, the allocation's own unit: {m.group(1)})"
    return f" (= {said} {name}, as the facility's allocation listing counts it)"


def quick_partition(app: AppCtx, queue: str | None) -> str | None:
    """The queue the bound route keeps for short tests that serves a block on `queue` (queues.quick_lane: the
    registry's, described as a partition), where the block is not already on it and the facility takes a partition —
    a facility endpoint whose template has no partition setting would drop it — else None."""
    meta = facility_meta(app)
    lane = queues.quick_lane(queue, meta.quick_partition, meta.partitions)
    if lane is None or "partition" not in wire_keys(app, {"partition": lane.name, "compute": True}):
        return None
    return lane.name


def _size_why(size: resources.Size, app: AppCtx) -> str | None:
    """Where a block's size comes from when nothing here asked for it (BlockTerms.size_why): never a claim of a slice
    the wire does not make (review round 1)."""
    if size.why_whole == "default":
        return "the default: exclusive"
    if size.why_whole == "options":
        return "the facility's own scheduler_options ask for it"
    if size.why_whole == "unshared":   # a slice asked where the partition is not known to hand one out (round 2)
        return "not known to share its nodes: the partition decides, and it may hold — and bill — the whole node"
    if size.why_whole == "account_first":   # the facility's template renders nothing without one (facility/mep.py)
        return "read from the facility's template once an account is set: it renders nothing without one"
    if size.why_whole == "unsized":   # a size line of the template's own that nothing here reads (facility/mep.py)
        return ("the facility's template sets a size hpc-bridge does not read — a memory per CPU or GPU, a CPU or task "
                "count, or a PBS chunk of its own — so it may hold, and bill, the whole node")
    if size.whole_node is None and not facility_caps(app).owns_template:
        known = size.cores or size.gpus or size.memory_gb or facility_meta(app).partitions
        # said where a size is in play (cores sent, a GPU, a partition's cost); a plain node count claims nothing
        return "the facility template's own default — parsl's is the whole node" if known else None
    if size.whole_node is None and size.cores:
        return "ncpus; whether the node is shared is the queue's default placement"
    return None


def block_size(app: AppCtx, uec: Mapping[str, Any],
                sent: Collection[str] | None = None) -> tuple[resources.Size, PartitionShape | None]:
    """What a block of the compute config `uec` gets on the bound facility (resources.effective) and its partition's
    shape: a job of hpc-bridge's own is sized by what discovery saw (`SlurmFacility.block_size`); a facility endpoint by
    the keys it actually receives (`sent`, `wire_keys`); anything else only by its node count."""
    meta = facility_meta(app)
    shape = resources.shape_of(meta.partitions, uec.get("partition"))
    size_of = facility_uep(app).block_size
    if size_of is not None:   # SlurmFacility, MEPFacility: what is asked of the scheduler, in hpc-bridge's names
        return size_of(dict(uec)), shape
    if not facility_caps(app).owns_template:
        keys = wire_keys(app, dict(uec)) if sent is None else set(sent)
        return resources.effective({k: v for k, v in uec.items() if k in keys}, shape, channel="mep",
                                   scheduler=meta.scheduler), shape
    return resources.effective(uec, shape, channel="other"), shape


def size_key(app: AppCtx, uec: Mapping[str, Any]) -> tuple[Any, ...]:
    """What a block of `uec` holds on the bound facility, comparable (resources.Size.key)."""
    return block_size(app, uec)[0].key()


def _size_channel(app: AppCtx) -> resources.Channel:
    if not facility_caps(app).owns_template:
        return "mep"
    return "ssh" if facility_uep(app).block_size is not None else "other"


def size_refusal(app: AppCtx, uec: Mapping[str, Any], updates: Mapping[str, Any],
                  named: Collection[str]) -> str | None:
    """Why a resource request (resources.requested's `updates`, or a partition switch, on the compute config `uec` as it
    would be after the call) is refused — nothing is set or started then — or None:
    - a facility endpoint's template that does not take a size key: "this facility's endpoint sets the block size";
    - a facility with no scheduler block (local dev): there is nothing to size;
    - what discovery or the registry saw of the partition refuses it (resources.refusal: a slice of a whole-node
      partition, more than a node has, over a QOS per-job cap)."""
    uep = facility_uep(app)
    channel = _size_channel(app)
    asked = {k: v for k, v in updates.items() if v is not None}
    if channel == "mep" and (resources._int(asked.get(resources.NODES)) or 1) > 1:
        return (f"nodes={asked[resources.NODES]!r}: this facility's endpoint places its own workers across a block's "
                "nodes (its template's launcher may start one on every node), so hpc-bridge cannot say what several "
                "nodes would be there and does not ask for them. Nothing in this call was set or started: leave nodes= "
                "out and send the rest of it again.")
    if channel == "ssh" and asked.get(resources.GPUS):
        own = resources.options_size(facility_ssh(app).scheduler_options)
        if own.gpus:
            return (f"gpus={asked[resources.GPUS]!r}: this facility's own scheduler_options already ask for GPUs "
                    f"({own.line!r}), so the block would ask twice. Nothing in this call was set or started: leave "
                    "gpus= out (the terms count those GPUs), or take that line out of the facility's configuration.")
    if asked and channel == "mep":
        takes = uep.takes_size_key
        kmap = uep.key_map
        for key in asked:
            if takes is not None and not takes(key):
                wire = kmap.get(key, key)
                arg = resources.KEY_ARGS.get(key, key)
                opts = uep.user_opts
                entry_said = (f" (its own default comes from the registry entry: {key}={opts[key]!r})"
                              if key in opts else "")
                return (f"this facility's endpoint sets the block size: its published template has no `{wire}` "
                        f"setting, so {arg}={updates[key]!r} would be dropped on the way and the facility's own "
                        f"default used{entry_said}. Nothing in this call was set or started: leave {arg}= out and send "
                        "the rest of it again, telling the user the facility's template decides that part of the "
                        "block.")
    elif channel == "other" and any(k in asked for k in resources.SLICE_KEYS):
        return ("this facility runs no scheduler block (a local endpoint): there is no slice of a node to ask for. "
                "Nothing in this call was set or started.")
    parts = facility_meta(app).partitions
    shape = resources.shape_of(parts, uec.get("partition"))
    if channel == "mep" and (gpu_line := gpu_line_refusal(app, uec, shape)) is not None:
        return gpu_line
    chosen = {k for k in resources.SIZE_KEYS if k in app.compute_choice}
    # a size in the config that neither this call nor the session chose: the route's own default (the registry's)
    defaulted = {k for k in resources.SIZE_KEYS if uec.get(k) is not None and k not in app.compute_choice}
    return resources.refusal(uec, shape, named=named, word=queue_word(app),
                             partitions=parts, channel=channel, chosen=chosen,
                             defaulted=defaulted)


def gpu_line_refusal(app: AppCtx, uec: Mapping[str, Any], shape: PartitionShape | None) -> str | None:
    """Why a facility endpoint's block on `shape` cannot be what it asks, or None: its registry entry asks every block
    for a GPU in its template's own scheduler_options (Delta's `#SBATCH --gpus-per-node=1`, `uec`'s), which hpc-bridge
    cannot take out of the block, and the partition's nodes have none — the scheduler refuses the job, and the terms
    would count a GPU it cannot have. The session's request (`size_refusal`) and a campaign's pool
    (mep_pool.MepPool.plan) are refused alike."""
    own = resources.options_size(uec.get("scheduler_options"))
    if shape is None or shape.node_gpus != 0 or not own.gpus:
        return None
    from .notices.phrases import personal_route_pointer

    word = queue_word(app)
    gpu_parts = [p.name for p in facility_meta(app).partitions if p.node_gpus]
    return (f"{word} {shape.name!r} has no GPUs, but this facility's registry entry asks every block for one "
            f"({own.line!r}), which the scheduler refuses there; hpc-bridge cannot take that line out of a facility "
            f"endpoint's block. Nothing in this call was set or started: choose a {word} with GPUs"
            + (f" ({', '.join(gpu_parts[:6])})" if gpu_parts else "") + ". " + personal_route_pointer(app))


def default_gpus(app: AppCtx, partition: Any) -> int | None:
    """The GPUs per node the bound route asks for a block on `partition` that asks none (catalog
    `Defaults.gpus_per_node`: Delta's personal route, whose GPU partitions refuse a job that asks no GPU), or None: none
    set, or a partition whose nodes the registry knows to have none (Delta's `cpu`: a switch there needs no gpus=0). A
    partition it does not describe keeps the route's default. hpc-bridge's own Slurm template sends it as gpus= is."""
    n = _route_gpus(app)
    shape = resources.shape_of(facility_meta(app).partitions, partition)
    return None if not n or (shape is not None and shape.node_gpus == 0) else n


def _route_gpus(app: AppCtx) -> int | None:
    """The bound route's own default GPUs per node (a Slurm SSH route's `MachineProfile.gpus_per_node`), or None."""
    n = facility_ssh(app).gpus_per_node
    ad = scheduler_named(facility_meta(app).scheduler)
    ok = isinstance(n, int) and not isinstance(n, bool) and n > 0 and ad is not None and ad.route_gpus_per_node
    return n if ok else None


def with_default_gpus(app: AppCtx, uec: dict[str, Any], *, asked: bool) -> dict[str, Any]:
    """`uec` (a compute config) with the route's default GPUs for its partition (`default_gpus`) where nothing asked
    for GPUs (`asked` False: the session's `gpus=`, a pool's, a Job's), in place: set, or taken out where the partition
    has none. Unchanged where something asked, or the route sets no default. Every block of the route takes it: the
    session's (warmth._seed_uec, warmth._repoint, the size check's config), a campaign's pool, a Job's, a swarm's."""
    if asked or not _route_gpus(app):
        return uec
    n = default_gpus(app, uec.get("partition"))
    if n:
        uec[resources.GPUS] = n
    else:
        uec.pop(resources.GPUS, None)
    return uec


def queue_word(app: AppCtx) -> str:
    """'queue' on PBS, 'partition' elsewhere — the facility's own word for it."""
    return sched_of(app).queue_word


def block_key(app: AppCtx | None, rt: ShapeRuntime) -> tuple[Any, ...]:
    """A block's terms, comparable: its partition, account, what it HOLDS (`size_key`: the effective size, so a
    request equal to the proposed slice is the same block) and its walltime — a change in any one is a different block
    (warmth's `_repoint`), and a switch back to all four is back on the confirmed terms. With no app (a notice that has
    none), the size is None."""
    uec = rt.user_endpoint_config
    return (uec.get("partition"), uec.get("account"), (size_key(app, uec) if app is not None else None),
            uec.get("walltime"))


def terms_key(app: AppCtx, uec: Mapping[str, Any]) -> tuple[Any, ...]:
    """The terms of a block of config `uec`, comparable: whatever its worst case is worked out from, so two blocks with
    one key are the same block to a yes. Its partition, its account, what it holds (`size_key`), its walltime (in
    seconds: a respelt one is the same) and a derived block's worker count."""
    return (uec.get("partition"), uec.get("account"), size_key(app, uec), _parse_hhmmss(uec.get("walltime")),
            uec.get(resources.WORKERS))


def with_terms(app: AppCtx, uec: Mapping[str, Any], *, partition: str | None, account: str | None,
               walltime: str | None, sizing: Mapping[str, Any]) -> dict[str, Any]:
    """The compute config `uec` as a call naming these terms leaves it (a None in `sizing` clears that key), nothing
    set: what warmth._repoint makes of it under the lock. Another block than `uec`'s has the route's default GPUs for
    its partition, and no derived block's worker count but the one the call names."""
    after = dict(uec)
    for key, value in (("partition", partition), ("account", account), ("walltime", walltime)):
        if value is not None:
            after[key] = value
    for key, value in sizing.items():
        if value is None:
            after.pop(key, None)
        else:
            after[key] = value
    if terms_key(app, after) != terms_key(app, uec):
        if resources.WORKERS not in sizing:
            after.pop(resources.WORKERS, None)
        with_default_gpus(app, after, asked=resources.GPUS in sizing or resources.GPUS in app.compute_choice)
    return after


def beyond(now: BlockTerms, stated: BlockTerms, asked: Collection[str]) -> list[str]:
    """What a block on terms `now` holds or can cost above the ones last `stated` to a conversation, in words ("4 nodes
    (was 1)"); []: it is no bigger, and a yes to the stated terms covers it. A queue and an account are no sizes:
    another queue counts by what its block holds and costs. What was stated as not known counts where the block asks for
    it (`asked`: the config keys it sets), except inside a whole node of the same queue, which every part of it fits."""
    out: list[str] = []

    def more(key: str, new: float | None, old: float | None, words: str, was: object, known: bool = False) -> None:
        if new is not None and (key in asked and not known if old is None else new > old + 1e-9):
            out.append(f"{words} (was {was if old is not None else 'not known'})")

    elsewhere = now.queue != stated.queue
    whole = stated.whole_node is True and not elsewhere   # another queue's nodes may be bigger
    more(resources.NODES, now.nodes, stated.nodes or 1, f"{now.nodes} nodes", stated.nodes or 1)
    more("walltime", _parse_hhmmss(now.walltime) or None, _parse_hhmmss(stated.walltime) or None,
         f"a walltime of {now.walltime}", stated.walltime)
    if now.whole_node is not False and stated.whole_node is False:
        out.append(f"{'' if now.whole_node else 'possibly '}a whole node (was a part of one)")
    elif now.whole_node or not whole:
        more(resources.CORES, now.cores_per_node, stated.cores_per_node, f"{now.cores_per_node} cores per node",
             stated.cores_per_node, known=whole)
        more(resources.MEM, now.memory_gb, stated.memory_gb, f"{now.memory_gb or 0:g} GB per node",
             f"{stated.memory_gb or 0:g}", known=whole)
    if stated.gpus_per_node is not None or elsewhere or resources.GPUS in asked:
        more(resources.GPUS, now.gpus_per_node, stated.gpus_per_node or 0,
             f"{'up to ' if now.gpus_at_most else ''}{now.gpus_per_node} "
             f"GPU{'' if now.gpus_per_node == 1 else 's'} per node", stated.gpus_per_node or 0)
    if stated.max_charge is not None:
        was = f"{resources.charge_fig(stated.max_charge)} {stated.charge_unit}"
        same_unit = now.charge_unit == stated.charge_unit
        if now.max_charge is None:
            if elsewhere:
                out.append(f"a cost that is not known (was up to {was})")
        elif now.max_charge > stated.max_charge + 1e-9 if same_unit else elsewhere:
            out.append(f"up to {resources.charge_fig(now.max_charge)} {now.charge_unit} (was {was})")
    elif elsewhere and now.max_charge is not None:
        out.append(f"up to {resources.charge_fig(now.max_charge)} {now.charge_unit} (was not known)")
    return out


def same_block(a: BlockTerms, b: BlockTerms) -> bool:
    """Whether two answers' terms state one block: its queue, its account, and all it holds, known or not."""
    return all(getattr(a, f) == getattr(b, f) for f in ("queue", "account", "nodes", "whole_node", "cores_per_node",
                                                        "memory_gb", "gpus_per_node", "walltime"))


def size_moved(app: AppCtx | None, old: tuple[Any, ...], rt: ShapeRuntime) -> bool:
    size = old[2] if len(old) > 2 else None
    return app is not None and size is not None and size != size_key(app, rt.user_endpoint_config)


def walltime_moved(old: tuple[Any, ...], rt: ShapeRuntime) -> bool:
    """The block's walltime is not the one `old` (a `block_key`) was on."""
    return len(old) > 3 and old[3] != rt.user_endpoint_config.get("walltime")
