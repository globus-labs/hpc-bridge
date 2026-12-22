"""A block's terms as the bound facility will receive them: its queue and account and where each came from, what it
holds and what it may cost (`BlockTerms`), whether a size request is refused, and the facility's own word for a queue.
The notices say these; this module only works them out."""
from __future__ import annotations

import re
from collections.abc import Collection, Mapping
from typing import Any, Literal, NamedTuple

from . import config, queues, resources
from .config import _parse_hhmmss
from .context import AppCtx, ShapeRuntime, _has_login_shape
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


def wire_keys(app: AppCtx, uec: dict) -> set[str]:
    """The config keys (hpc-bridge's names) the facility actually receives for `uec`: a facility endpoint renames keys
    (its `key_map`) and drops what its published schema forbids at the wire (`dispatch_uec`), so a value in the runtime
    config may never reach it. Every other facility sends the config as it is."""
    fac = app.facility
    wire = getattr(fac, "dispatch_uec", None)
    try:
        sent = wire(dict(uec)) if callable(wire) else uec
    except Exception:  # noqa: BLE001 - a facility that cannot say: read the config as sent
        sent = uec
    kmap = getattr(fac, "key_map", None) or {}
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

    fac = app.facility
    if not _has_login_shape(app):
        takes = getattr(fac, "takes_size_key", None)
        if not (takes("walltime") if callable(takes) else "walltime" in wire_keys(app, dict(uec))):
            wire = (getattr(fac, "key_map", None) or {}).get("walltime", "walltime")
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
    elif origin is not None and origin.account_needed is False and not getattr(app.facility, "account_required", False):
        account_source = "none_needed"
    else:
        account_source = "none_set"
    nodes = _block_nodes(rt, app) if "nodes_per_block" in sent else None  # not sent: the facility's own size
    walltime = str(uec["walltime"]) if "walltime" in sent else None
    walltime_source: WalltimeSource | None = (chosen("walltime") or "default") if walltime is not None else None
    secs = _parse_hhmmss(walltime)
    size, shape = block_size(app, uec, sent)
    # a node count or walltime the facility's own scheduler_options set stands over the config's (parsl writes its own
    # first: resources.options_size): the terms count the larger; a walltime set there that cannot be read leaves the
    # most it can bill not known
    if nodes is not None:
        nodes = max(nodes, size.nodes)
    if size.walltime_s is not None and (size.walltime_s == 0 or size.walltime_s > secs):
        secs = size.walltime_s
        walltime = _hhmmss(secs) if secs else None
        walltime_source = "default" if secs else None   # the facility's own line (walltime= is refused over it)
    # the most it can bill runs past the walltime by the charge allowance (a facility may bill a job past it), in the
    # allocation's own unit where the registry states one (`cost_line`, the one writer every terms model shares)
    billed = resources.bill_bound_s(secs) if secs > 0 else 0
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
        facility=app.machine or config.machine() or getattr(app.facility, "name", None),
        queue=queue, queue_source=queue_source, account=account, account_source=account_source,
        account_required=bool(getattr(app.facility, "account_required", False)),
        account_hint=origin.account_hint if origin is not None else None,
        nodes=nodes, walltime=walltime, walltime_source=walltime_source,
        # node-hours (the session spend's unit) up to the cent, never under the hours a block can bill: its walltime
        # and the charge allowance past it
        max_node_hours=resources.cents_up(nodes * billed / 3600) if nodes is not None and secs > 0 else None,
        compute_only=not _has_login_shape(app),
        whole_node=size.whole_node, cores_per_node=size.cores, memory_gb=size.memory_gb,
        memory_default=size.memory_default,
        # a whole node's: the GPUs it holds and bills (all its node's, where known), not only those asked
        gpus_per_node=(resources.gpus_held(size, shape) or size.gpus) if size.whole_node is True else size.gpus,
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
    units = getattr(app.facility, "allocation_units", None)
    charge_unit = (getattr(app, "charge_unit", None) if units is None else None) or resources.BILLING_UNITS
    name = units.unit_for(shape) if units is not None else None
    if units is not None and name:
        cost, charge_unit = resources.in_units(cost, name, units.billing_per_unit), name
    return CostLine(cost[0], charge_unit, cost[1])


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
    fac = app.facility
    lane = queues.quick_lane(queue, getattr(fac, "quick_partition", None), getattr(fac, "partitions", None))
    if lane is None or "partition" not in wire_keys(app, {"partition": lane.name, "compute": True}):
        return None
    return lane.name


def _size_why(size: resources.Size, app: AppCtx) -> str | None:
    """Where a block's size comes from when nothing here asked for it (BlockTerms.size_why): never a claim of a slice
    the wire does not make (review round 1)."""
    if size.why_whole == "parsl":
        return "parsl's default: exclusive"
    if size.why_whole == "old_template":
        return "parsl's default: exclusive — this endpoint's template predates block sizes"
    if size.why_whole == "options":
        return "the facility's own scheduler_options ask for it"
    if size.why_whole == "unshared":   # a slice asked where the partition is not known to hand one out (round 2)
        return "not known to share its nodes: the partition decides, and it may hold — and bill — the whole node"
    if size.why_whole == "account_first":   # the facility's template renders nothing without one (facility/mep.py)
        return "read from the facility's template once an account is set: it renders nothing without one"
    if size.why_whole == "unsized":   # a size line of the template's own that nothing here reads (facility/mep.py)
        return ("the facility's template sets a size hpc-bridge does not read — a memory per CPU or GPU, a CPU or task "
                "count, or a PBS chunk of its own — so it may hold, and bill, the whole node")
    if size.whole_node is None and not _has_login_shape(app):
        known = size.cores or size.gpus or size.memory_gb or getattr(app.facility, "partitions", None)
        # said where a size is in play (cores sent, a GPU, a partition's cost); a plain node count claims nothing
        return "the facility template's own default — parsl's is the whole node" if known else None
    if size.whole_node is None and size.cores:
        return "ncpus; whether the node is shared is the queue's default placement"
    return None


def block_size(app: AppCtx, uec: Mapping[str, Any],
                sent: Collection[str] | None = None) -> tuple[resources.Size, PartitionShape | None]:
    """What a block of the compute config `uec` gets on the bound facility (resources.effective) and its partition's
    shape: hpc-bridge's own template sizes it by what discovery saw (`SlurmFacility.block_size`); a facility endpoint by
    the keys it actually receives (`sent`, `wire_keys`); anything else only by its node count."""
    fac = app.facility
    shape = resources.shape_of(getattr(fac, "partitions", None), uec.get("partition"))
    size_of = getattr(fac, "block_size", None)
    if callable(size_of):   # SlurmFacility, MEPFacility: what their wire sends, read back in hpc-bridge's names
        return size_of(dict(uec)), shape
    if not _has_login_shape(app):
        keys = wire_keys(app, dict(uec)) if sent is None else set(sent)
        return resources.effective({k: v for k, v in uec.items() if k in keys}, shape, channel="mep",
                                   scheduler=getattr(fac, "scheduler", None)), shape
    return resources.effective(uec, shape, channel="other"), shape


def size_key(app: AppCtx, uec: Mapping[str, Any]) -> tuple[Any, ...]:
    """What a block of `uec` holds on the bound facility, comparable (resources.Size.key)."""
    return block_size(app, uec)[0].key()


def _size_channel(app: AppCtx) -> resources.Channel:
    if not _has_login_shape(app):
        return "mep"
    return "ssh" if callable(getattr(app.facility, "block_size", None)) else "other"


def size_refusal(app: AppCtx, uec: Mapping[str, Any], updates: Mapping[str, Any],
                  named: Collection[str]) -> str | None:
    """Why a resource request (resources.requested's `updates`, or a partition switch, on the compute config `uec` as it
    would be after the call) is refused — nothing is set or started then — or None:
    - a facility endpoint's template that does not take a size key: "this facility's endpoint sets the block size";
    - an endpoint of ours whose template predates resource requests (`takes_resources` False): only a fresh configure
      renders them;
    - a facility with no scheduler block (local dev): there is nothing to size;
    - what discovery or the registry saw of the partition refuses it (resources.refusal: a slice of a whole-node
      partition, more than a node has, over a QOS per-job cap)."""
    fac = app.facility
    channel = _size_channel(app)
    asked = {k: v for k, v in updates.items() if v is not None}
    if channel == "mep" and (resources._int(asked.get(resources.NODES)) or 1) > 1:
        return (f"nodes={asked[resources.NODES]!r}: this facility's endpoint places its own workers across a block's "
                "nodes (its template's launcher may start one on every node), so hpc-bridge cannot say what several "
                "nodes would be there and does not ask for them. Nothing in this call was set or started: leave nodes= "
                "out and send the rest of it again.")
    if channel == "ssh" and asked.get(resources.GPUS):
        own = resources.options_size(getattr(getattr(fac, "profile", None), "scheduler_options", None))
        if own.gpus:
            return (f"gpus={asked[resources.GPUS]!r}: this facility's own scheduler_options already ask for GPUs "
                    f"({own.line!r}), so the block would ask twice. Nothing in this call was set or started: leave "
                    "gpus= out (the terms count those GPUs), or take that line out of the facility's configuration.")
    if asked and channel == "mep":
        takes = getattr(fac, "takes_size_key", None)
        kmap = getattr(fac, "key_map", None) or {}
        for key in asked:
            if callable(takes) and not takes(key):
                wire = kmap.get(key, key)
                arg = resources.KEY_ARGS.get(key, key)
                opts = getattr(fac, "_user_opts", None) or {}
                entry_said = (f" (its own default comes from the registry entry: {key}={opts[key]!r})"
                              if key in opts else "")
                return (f"this facility's endpoint sets the block size: its published template has no `{wire}` "
                        f"setting, so {arg}={updates[key]!r} would be dropped on the way and the facility's own "
                        f"default used{entry_said}. Nothing in this call was set or started: leave {arg}= out and send "
                        "the rest of it again, telling the user the facility's template decides that part of the "
                        "block.")
    elif resources.needs_new_template(updates) and channel == "ssh":
        takes = getattr(fac, "takes_resources", None)
        if takes is False or (takes is None and app.state.endpoint_id is not None):
            why = ("was configured before hpc-bridge wrote a block's size into its template" if takes is False else
                   "has a template hpc-bridge could not read")
            return (f"this endpoint {why}, so its blocks keep their old size (parsl's default whole node, or the "
                    "registry's "
                    f"default) whatever this call asks. Nothing in this call was set or started. To size blocks: "
                    "teardown_endpoint, then connect_facility, to configure it again (or leave the size out to run on "
                    "the old one).")
    elif channel == "other" and any(k in asked for k in resources.SLICE_KEYS):
        return ("this facility runs no scheduler block (a local endpoint): there is no slice of a node to ask for. "
                "Nothing in this call was set or started.")
    shape = resources.shape_of(getattr(fac, "partitions", None), uec.get("partition"))
    if channel == "mep" and (gpu_line := gpu_line_refusal(app, uec, shape)) is not None:
        return gpu_line
    chosen = {k for k in resources.SIZE_KEYS if k in app.compute_choice}
    # a size in the config that neither this call nor the session chose: the route's own default (the registry's)
    defaulted = {k for k in resources.SIZE_KEYS if uec.get(k) is not None and k not in app.compute_choice}
    return resources.refusal(uec, shape, named=named, word=queue_word(app),
                             partitions=getattr(fac, "partitions", None) or (), channel=channel, chosen=chosen,
                             defaulted=defaulted)


def gpu_line_refusal(app: AppCtx, uec: Mapping[str, Any], shape: PartitionShape | None) -> str | None:
    """Why a facility endpoint's block on `shape` cannot be what it asks, or None: its registry entry asks every block
    for a GPU in its template's own scheduler_options (Delta's `#SBATCH --gpus-per-node=1`, `uec`'s), which hpc-bridge
    cannot take out of the block, and the partition's nodes have none — the scheduler refuses the job, and the terms
    would count a GPU it cannot have. The session's request (`size_refusal`) and a campaign's pool
    (pool._facility_plan) are refused alike."""
    own = resources.options_size(uec.get("scheduler_options"))
    if shape is None or shape.node_gpus != 0 or not own.gpus:
        return None
    from .notices.phrases import personal_route_pointer

    word = queue_word(app)
    gpu_parts = [p.name for p in getattr(app.facility, "partitions", None) or () if p.node_gpus]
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
    shape = resources.shape_of(getattr(app.facility, "partitions", None), partition)
    return None if not n or (shape is not None and shape.node_gpus == 0) else n


def _route_gpus(app: AppCtx) -> int | None:
    """The bound route's own default GPUs per node (a Slurm SSH route's `MachineProfile.gpus_per_node`), or None."""
    prof = getattr(app.facility, "profile", None)
    n = getattr(prof, "gpus_per_node", None)
    ok = isinstance(n, int) and not isinstance(n, bool) and n > 0 and getattr(prof, "scheduler", None) == "slurm"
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
    fac = app.facility
    sched = getattr(fac, "scheduler", None) or getattr(getattr(fac, "profile", None), "scheduler", None)
    return "queue" if sched == "pbs" else "partition"


def block_key(app: AppCtx | None, rt: ShapeRuntime) -> tuple[Any, ...]:
    """A block's terms, comparable: its partition, account, what it HOLDS (`size_key`: the effective size, so a
    request equal to the proposed slice is the same block) and its walltime — a change in any one is a different block
    (warmth's `_repoint`), and a switch back to all four is back on the confirmed terms. With no app (a notice that has
    none), the size is None."""
    uec = rt.user_endpoint_config
    return (uec.get("partition"), uec.get("account"), (size_key(app, uec) if app is not None else None),
            uec.get("walltime"))


def size_moved(app: AppCtx | None, old: tuple[Any, ...], rt: ShapeRuntime) -> bool:
    size = old[2] if len(old) > 2 else None
    return app is not None and size is not None and size != size_key(app, rt.user_endpoint_config)


def walltime_moved(old: tuple[Any, ...], rt: ShapeRuntime) -> bool:
    """The block's walltime is not the one `old` (a `block_key`) was on."""
    return len(old) > 3 and old[3] != rt.user_endpoint_config.get("walltime")
