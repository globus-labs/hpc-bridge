"""What a batch's block is, and what one derived from its rows would be (vault `Modules/block_terms.md`): what the queue
asks before a batch has a backend, and what the session block's backend asks after — the answer to `RowBackend.room`
included, as far as it does not depend on what runs the block (`env_gate`, `time_gate`, `sized_room`)."""
from __future__ import annotations

import dataclasses
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

from . import envs as env_mod
from . import ledger_session, resources, row_engine, warmth
from . import sizing as sz
from .context import AppCtx, ShapeRuntime, facility_caps, facility_meta, facility_ssh, fixed_workers
from .ledger import HOLDING, TERMINAL, LedgerError, window_for
from .models import EndpointStatus
from .pool_backend import Pause, Queue, Record, Room, Wait, uec_hash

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


def nodes_of(rt: ShapeRuntime) -> int:
    """How many nodes the block `rt` is asked for with."""
    nodes = rt.user_endpoint_config.get("nodes_per_block")
    try:
        return int(nodes) if nodes is not None else 1
    except (TypeError, ValueError):
        return 1


def multi_node(rt: ShapeRuntime, measure: sz.BlockMeasure | None) -> str | None:
    """Why the block `rt` takes no batch, when it has several nodes; None when it has one."""
    return several_nodes(nodes_of(rt), measure)


def several_nodes(n: int, measure: sz.BlockMeasure | None) -> str | None:
    """Why a block asked for with `n` nodes takes no batch: it has several, as asked for or as measured. None when it
    has one."""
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
    (`AppCtx.batch_quoted`) —, and the client it was quoted to. Review round 3: keyed by the size alone, a quote
    outlived its facility, account and partition (a yes after a re-bind started 65 CPUs on another account that no
    answer of that binding had named)."""
    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    return (app.client_key, app.machine or facility_meta(app).name, app.state.endpoint_id, uec.get("partition"),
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


# ---- what may go out on a session's block, whatever runs it ----
#
# Each takes the batch as the ledger has it (`rec`), and adds to `record` what the batch's record then says of it
# (`pool_backend.Room`): the queue writes that, whatever the answer is.

def env_gate(app: AppCtx, rec: Record, record: Record) -> Wait | Pause | None:
    """Why no row goes out as long as the batch's env is not there: it is being built, its build failed (the user's yes
    tries it once more, then it is final), or it can never be used. None: it is there, or the batch has none."""
    if (env := env_mod.record_of(rec)) is None:
        return None
    if env.get("unbuildable"):
        return Pause(f"the batch's env {env.get('key')} cannot be used: {env['unbuildable']}")
    state = env_mod.record_state(app, env)
    if state == "building":
        return Wait(f"the batch's env {env.get('key')} is being built on the login node (free): nothing is "
                    "admitted until it is ready")
    if state == "failed":
        why = env_mod.record_error(app, env)
        if env.get("retried"):   # the user's one retry failed too: final, said as such (review S1)
            fields, words = env_mod.unusable(env, f"its rebuild on the login node failed again — {why}")
            return Pause(words, record=fields)
        return Pause(f"the batch's env {env.get('key')} could not be rebuilt on the login node — {why} The "
                     "user's yes tries the build once more; if it fails again, only another env mends it")
    if (now := env_mod.current_record(app, env)) != env:
        record["env"] = json.dumps(now)
    return None


def time_gate(rec: Record, record: Record, *, left_s: float | None, job: str | None, next_block: bool,
              beside: bool, until: str = "walltime") -> Wait | Pause | None:
    """The admission gate: why no row goes out on a block (`job`) with `left_s` of its walltime left, None when that is
    not known yet; None when a row and the margin still fit. `next_block`: the user's yes covers the block after this
    one; `beside`: that one can be asked for while this one still runs; `until`: "deadline" where the block's deadline
    comes before the end of its walltime, and `left_s` is the time to it."""
    if left_s is None:
        return Wait("the block's remaining walltime is not known yet (its first check has not answered from inside "
                    "it): nothing is admitted until it is", record)
    wall = float(rec["task_walltime_s"])
    if row_engine.admit_ok(left_s, wall):
        return None
    left = f"~{max(0, int(left_s))} s " + ("of walltime left" if until == "walltime" else f"left before its {until}")
    if next_block:
        return Wait(f"the block in front (job {job or '?'}) has {left}, too little for a row; the next block, "
                    "which the user confirmed, is asked for once the tasks on this one finish"
                    + ("" if beside else " and this one ends"), record)
    named = f" (job {job})" if job else ""
    return Pause(f"the block{named} has {left}, under task_walltime_s + "
                 f"the {row_engine.MARGIN_S:g} s margin ({int(wall + row_engine.MARGIN_S)} s): the rest needs "
                 f"a new block, which needs the user's yes — run_batch(batch_id='{rec['id']}', confirm_spend=True)",
                 record=record)


def next_block_due(q: Queue, rec: Record, counts: Mapping[str, int], left_s: float | None) -> bool:
    """Whether the batch is ready for the next block, which the user's yes covers: rows wait, the block in front is
    known to be too short for one, and nothing of the batch is out on it. `counts`: its rows by state. A batch with
    nothing left to run, or no longer admitting, gives that yes up."""
    if not counts.get("backlog", 0) or rec["state"] != "admitting":
        q.next_block = False   # nothing left for a next block to run, or the batch was paused, drained or stopped
        return False
    return (q.next_block and left_s is not None and not row_engine.admit_ok(left_s, float(rec["task_walltime_s"]))
            and not q.sent and not counts.get("submit_unknown", 0) and not counts.get("in_flight", 0))


def sized_room(rec: Record, record: Record, *, measure: sz.BlockMeasure | None, nodes: int,
               tasks: Callable[[], Sequence[Record]], token: Callable[[], str]) -> Room | Wait | Pause:
    """The window and the slot of a batch recorded with a size, on a block of `nodes` nodes that measured itself as
    `measure` (None: not yet). `tasks`: the batch's tasks, asked for only when it runs a pilot; `token`: the block's
    slot token (`Ledger.slot_token`), only once a row fits."""
    if measure is None:
        # sized or not (review G3: an unsized row admitted before the measure ran with no slot and no memory watch):
        # every row of a batch recorded with a size waits for the block's own measure
        return Wait("the block's size is not measured yet (its first check has not answered from inside it): "
                    "nothing is admitted until it is — each row then runs in a slot of its own, watched at its "
                    "memory", record)
    sized = sized_now(rec, record, measure=measure, nodes=nodes, tasks=tasks)
    if not isinstance(sized, sz.Sizing):
        return sized
    # the node lock directory's name carries the block's token: every row of every batch on it the same one
    slot = row_engine.Slot(cores=sized.cores, cpu_ids=measure.cpu_ids, gpus=sized.gpus, gpu_ids=measure.gpu_ids,
                           gpu_kind=measure.gpu_kind, memory_mb=sized.memory_mb, pin=sized.pin, token=token())
    return Room(sz.fit(measure, sized).slots, slot, record=record)


def sized_now(rec: Record, record: Record, *, measure: sz.BlockMeasure, nodes: int,
              tasks: Callable[[], Sequence[Record]]) -> sz.Sizing | Wait | Pause:
    """The batch's row size on this measured block, as admission uses it — or why it pauses: a block of several
    nodes (refused), a row that cannot fit (needs_sizing, with the numbers), a defaulted size on a block with GPUs
    (asks), a pilot whose rows have all run (needs_sizing, with the proposal). A pilot's rows run with the whole
    block; a default memory is the block's share, taken here and kept as `_share_here` says, where a memory the user
    gave stays what it is. What the batch's record then says of its size is added to `record`."""
    bid = rec["id"]

    def ask(why: str, proposal: sz.Proposal | None = None) -> Pause:
        return Pause(why, sizing=True, proposal=proposal, record=record)

    if (why := several_nodes(nodes, measure)) is not None:
        return ask(f"{why}. {MULTI_NODE_NOTE}")
    defaulted = json.loads(rec.get("sizing_defaulted") or "[]")
    if "cores" in defaulted and measure.gpu_ids:
        return ask(f"this block has {len(measure.gpu_ids)} GPU(s): say how many each row takes "
                   "(gpus=0 for none), and its cores and memory")
    pilot = int(rec.get("pilot") or 0)
    if pilot and not rec.get("proposal"):
        saved = json.loads(rec.get("pilot_saved") or "null") or {
            "cores": rec.get("cores"), "memory_mb": rec.get("memory_mb"), "gpus": rec.get("gpus"),
            "concurrency": rec.get("concurrency")}
        user = sz.Sizing(cores=int(saved.get("cores") or 1), memory_mb=saved.get("memory_mb"),
                         gpus=int(saved.get("gpus") or 0), pin=bool(rec.get("pin", 1)))
        if (f := sz.fit(measure, user)).why_not:   # the rows the pilot sizes cannot fit this block at all
            record.update(sz.restored(saved))
            return ask(f"{f.why_not}: {sz.would_need(user)}")
        rows = tasks()
        # run = out or settled; a row sent back (a busy slot, a reap's requeue) runs again (review F5a)
        ran = [t for t in rows if int(t.get("attempt") or 0) > 0 and t["state"] in (*HOLDING, *TERMINAL)]
        settled = [t for t in ran if t["state"] in TERMINAL]
        if len(settled) >= min(pilot, len(rows)):
            record.update(sz.restored(saved))
            p = sz.pilot_proposal([sz.use_of(t) for t in settled], measure, gpus=user.gpus)
            cores = (f"{p.cores} CPU(s)" if p.cores is not None else
                     "no CPU count (their CPU-seconds could not be read, or they were killed before their end: "
                     "ask the user for cores=)")
            return ask(f"the pilot's {len(settled)} row(s) ran: their use suggests {cores} and "
                       f"{p.memory_gb:g} GB per row, {p.concurrency} at once on this block — confirm or "
                       f"change it with the user, then {sz.resize_call(bid, user.gpus)}", p)
        # the pilot's rows hold the whole block — its CPUs, its memory, its GPUs — the user's own size kept aside
        whole = (measure.cpus, measure.avail_mb, len(measure.gpu_ids))
        if not rec.get("pilot_saved"):
            record["pilot_saved"] = json.dumps(saved)
        if (rec.get("cores"), rec.get("memory_mb"), rec.get("gpus"), rec.get("concurrency")) != (*whole, pilot):
            record.update(cores=whole[0], memory_mb=whole[1], gpus=whole[2], concurrency=pilot)
        if pilot - len(ran) <= 0:
            return Wait(None, record)   # the pilot's rows are out: nothing else of the batch runs beside them
        return sz.Sizing(cores=whole[0], memory_mb=whole[1], gpus=whole[2], concurrency=pilot,
                         pin=bool(rec.get("pin", 1)))
    sized = sz.Sizing(cores=int(rec["cores"]), memory_mb=rec.get("memory_mb"), gpus=int(rec.get("gpus") or 0),
                      concurrency=rec.get("concurrency"), pin=bool(rec.get("pin", 1)))
    if "memory_gb" in defaulted:
        sized = _share_here(measure, sized)
    f = sz.fit(measure, sized)
    if f.why_not:
        return ask(f"{f.why_not}: {sz.would_need(sized)}; or size the rows to fit it: "
                   f"{sz.resize_call(bid, sized.gpus)}")
    if sized.memory_mb is None:
        sized = dataclasses.replace(sized, memory_mb=f.memory_mb or None)
    if sized.memory_mb != rec.get("memory_mb"):
        record["memory_mb"] = sized.memory_mb
    return sized


def _share_here(measure: sz.BlockMeasure, sized: sz.Sizing) -> sz.Sizing:
    """`sized` with its default memory, a share of the block it was taken on, as this block has it. No two blocks
    offer the same to the megabyte: where only that keeps one more row out (it lacks a tenth of its memory or
    less), each row gets that little less. Where not one row fits, the share is taken anew (None)."""
    avail, share = measure.avail_mb, sized.memory_mb
    if avail is None or not share:
        return sized
    rows = avail // share + 1
    if rows * share - avail <= share // 10:
        return dataclasses.replace(sized, memory_mb=avail // rows or None)
    return sized if share <= avail else dataclasses.replace(sized, memory_mb=None)
