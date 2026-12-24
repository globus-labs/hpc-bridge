"""What a batch's block is, and what one derived from its rows would be (vault `Modules/block_terms.md`): what the queue
asks before a batch has a backend, and what the session block's backend asks after."""
from __future__ import annotations

import dataclasses
import json
from collections.abc import Awaitable, Callable
from typing import Any

from . import ledger_session, resources, warmth
from . import sizing as sz
from .context import AppCtx, ShapeRuntime, facility_caps, facility_meta, facility_ssh, fixed_workers
from .ledger import LedgerError, window_for
from .models import EndpointStatus
from .pool_backend import Record, uec_hash

# ensure_up(app, confirm_spend, size=None): the compute block's spend floor (core._batch_ensure_up); `size` a block
# derived from a batch's rows (sizing.DerivedBlock), asked for in the same call
EnsureUp = Callable[..., Awaitable[EndpointStatus]]


def workers_of(rt: ShapeRuntime) -> int | None:
    w = rt.user_endpoint_config.get("max_workers_per_node")
    try:
        return int(w) if w is not None else None
    except (TypeError, ValueError):
        return None


def capacity_for(workers: int | None) -> int:
    """The window: the block's workers less one kept for interactive work; 1 when the count is unknown or 1."""
    return window_for(workers)


def partition_shape(app: AppCtx) -> Any:
    """What discovery or the registry says of the session's compute partition (models.PartitionShape), or None."""
    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    parts = facility_meta(app).partitions or facility_ssh(app).profile_partitions
    return resources.shape_of(parts, uec.get("partition"))


def multi_node(rt: ShapeRuntime, measure: sz.BlockMeasure | None) -> str | None:
    """Why the block `rt` takes no batch, when it has several nodes; None when it has one."""
    nodes = rt.user_endpoint_config.get("nodes_per_block")
    try:
        n = int(nodes) if nodes is not None else 1
    except (TypeError, ValueError):
        n = 1
    if measure is not None and (measure.nodes or 1) > n:
        n = int(measure.nodes or 1)
    if n > 1:
        return (f"this block has {n} nodes, and a batch runs only on its first node (one worker pool there): its "
                "other nodes would bill and run nothing")
    return None


MULTI_NODE_NOTE = ("A batch over several nodes is phase 3's campaign pools (not built yet): for now ask for a 1-node "
                   "block (ensure_endpoint_up(nodes=1)), or run the rows with srun from one shell on this block.")


def rederive(app: AppCtx, b: Record, pre: ShapeRuntime | None) -> tuple[sz.DerivedBlock, sz.Sizing] | None:
    """A batch resumed with no block confirmed in this session (a server restart, a stop): when the user sized its rows
    with a concurrency, the block derived from them again (`sizing.derive_block`, as size first derives it) and that
    size — review G2: the yes had confirmed the new session's DEFAULT block, and the batch lost its own. None: the
    session's confirmed block serves (a reaped one keeps the batch's own config), or nothing to derive from (an unsized
    batch, a pilot, no concurrency)."""
    if pre is not None and pre.spend_confirmed:
        return None
    if not b.get("sized") or b.get("cores") is None:
        return None
    base = json.loads(b.get("pilot_saved") or "null") or b
    if not base.get("concurrency") or (b.get("pilot") and not b.get("pilot_saved")):
        return None
    defaulted = json.loads(b.get("sizing_defaulted") or "[]")
    s = sz.Sizing(cores=int(base.get("cores") or 1),
                  memory_mb=None if "memory_gb" in defaulted else base.get("memory_mb"),
                  gpus=int(base.get("gpus") or 0), concurrency=int(base["concurrency"]), pin=bool(b.get("pin", 1)))
    try:
        return sz.derive_block(s, shape=partition_shape(app), workers_fixed=fixed_workers(app),
                               whole_gb=facility_caps(app).whole_gb_memory), s
    except sz.SizingRefusal:
        return None


def _derived_key(d: sz.DerivedBlock) -> tuple[Any, ...]:
    """A derived block's size, comparable (`quote_key`)."""
    return (d.cores, d.memory_gb, d.gpus, d.workers, d.nodes, d.whole_node)


def quote_key(app: AppCtx, d: sz.DerivedBlock) -> tuple[Any, ...]:
    """The terms a yes to a derived block would start it on, comparable: the facility and the endpoint bound, the
    partition and account the block goes out with, and its size — what an answer quoted is what a yes starts
    (`AppCtx.batch_quoted`). Review round 3: keyed by the size alone, a quote outlived its facility, account and
    partition (a yes after a re-bind started 65 CPUs on another account that no answer of that binding had named)."""
    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    return (app.machine or facility_meta(app).name, app.state.endpoint_id, uec.get("partition"),
            uec.get("account"), *_derived_key(d))


def measure_of(app: AppCtx, rt: ShapeRuntime | None, known: sz.BlockMeasure | None = None,
               workers: int | None = None) -> sz.BlockMeasure | None:
    """The block `rt` as measured from inside: a batch's own note of it (`known`), else its check's, else the ledger's.
    A measure that names no worker count (no PARSL_WORKER_COUNT where it ran) takes the one PR 1's window used: a
    check's or a result's (`workers`), else the config's `max_workers_per_node` — every row of a batch waits for this
    measure now (review G3), so its slots are never more than the block's workers less the interactive one."""
    m = known if known is not None else _measured(app, rt)
    if m is None or m.workers is not None or rt is None:
        return m
    w = workers or workers_of(rt)
    return dataclasses.replace(m, workers=w) if w else m


def _measured(app: AppCtx, rt: ShapeRuntime | None) -> sz.BlockMeasure | None:
    if rt is None:
        return None
    c = rt.last_canary
    if c is not None and c.ok and c.block_measure is not None and (
            rt.confirmed_at is None or c.answered_at is None or c.answered_at >= rt.confirmed_at):
        m = c.block_measure
        return dataclasses.replace(m, workers=c.worker_count) if m.workers is None and c.worker_count else m
    try:
        d = ledger_session.ledger_of(app).block_measure(app.state.endpoint_id, uec_hash(rt), rt.block.job)
    except LedgerError:
        return None
    return sz.BlockMeasure.from_dict(d)
