"""The session's one confirmed compute block, as the work queue asks of it (`pool_backend.RowBackend`; vault
`Modules/session_block.md`): the place a batch's rows run when they run on no campaign's pool.

- **The window.** At most `window` tasks of a batch are out at once: the block's workers less one kept for interactive
  work (`max(1, workers - 1)`; an unknown count is 1 until a result reports PARSL_WORKER_COUNT), or, for rows with a
  size of their own, as many as fit the block as its check measured it from inside.
- **The admission gate** (`room`). A task is admitted only while the block's remaining walltime, read from INSIDE the
  block (the canary and every result: SLURM_JOB_END_TIME, `squeue %L`, PBS stime + walltime), is at least
  task_walltime_s + the margin; unknown admits nothing. Past it the batch pauses at needs_confirmation: a task admitted
  as the block ends waits at the interchange, and parsl starts a block nobody confirmed (#204's pattern).
- **No new spend semantics.** The rows ride the block the user confirmed (ensure_endpoint_up's floor, or
  run_batch(confirm_spend=True), the same floor). A block that ends, a reap or a stop pauses the batch; the one block
  asked for here is the next one a user's yes already covers (`next_block`).
- **A result is proof of life for the block it went out on, and for no other** (`warmth._same_block`): each task carries
  the wrong-block guard, and what it says is noted with the block it was sent to (`OnBlock`).
- **What became of a task with no answer** (`look`) is read from the scheduler, on an SSH endpoint: the block's job
  ended, or the config it was sent with can run nothing any more. A facility's endpoint offers no such evidence.

`stop_endpoint` ends the block, never this module: it cancels only a pilot nobody confirmed, which a reaped block's user
endpoint relaunched for the task that was out on it (`_release_old_uep`).
"""
from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import re
import shlex
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar

from . import cost, globus_tasks, ledger_session, live_work, resources, row_engine, runner, session_shell, warmth
from . import envs as env_mod
from . import sizing as sz
from .config import _task_ceiling_s
from .context import (
    AppCtx,
    Block,
    LetGoRow,
    SentCheck,
    ShapeRuntime,
    facility_caps,
    facility_meta,
    facility_ssh,
    facility_uep,
    fixed_workers,
)
from .ledger import HOLDING, TERMINAL, LedgerError, window_for
from .models import BlockLeft, EndpointStatus
from .pool_backend import (
    Answer,
    NextBlock,
    Pause,
    Queue,
    Record,
    Recovered,
    Room,
    RowBackend,
    RowRef,
    Sent,
    SliceFacts,
    Verdict,
    Wait,
    uec_hash,
)

EVIDENCE_EVERY_S = 30.0                # how often the block's job is looked up while tasks are out (SSH)
EVIDENCE_AFTER_S = 20.0                # …once the oldest task out is older than this
UNKNOWN_SETTLE_S = 120.0              # an unknown submit's POST is long over this far past its failure
MARKER_WAIT_S = 30.0                   # how long a MEP cancel waits for its marker task to answer
MARKER_MIN_REMAINING_S = 60.0          # a MEP block with less walltime left gets no marker task (it may be ending)

# how long the reaped block's user endpoint is watched for a relaunched pilot, and its rows hold a stop
# (`_keep_counted`)
RELEASE_OLD_UEP_S = 300.0
RELEASE_EVERY_S = 15.0

_ENDED = ("CANCELLED", "TIMEOUT", "FAILED", "COMPLETED", "NODE_FAIL", "PREEMPTED", "OUT_OF_MEMORY", "BOOT_FAIL",
          "DEADLINE", "F")

# ensure_up(app, confirm_spend, size=None): the compute block's spend floor (core._batch_ensure_up); `size` a block
# derived from a batch's rows (sizing.DerivedBlock), asked for in the same call
EnsureUp = Callable[..., Awaitable[EndpointStatus]]


def _now() -> float:
    return time.time()


# ---- what a block, and one derived from the rows, is -----------------------------------------------------------------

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


def fresh_ok(app: AppCtx) -> bool:
    """A new block can be asked for beside the one in front: an endpoint hpc-bridge stood up, whose each confirmation
    gets its own compute user endpoint (`fresh_ueps`); a facility MEP keeps one user endpoint, max_blocks 1."""
    return facility_caps(app).owns_template and facility_uep(app).fresh_ueps


def measure_of(app: AppCtx, rt: ShapeRuntime | None, backend: RowBackend | None = None) -> sz.BlockMeasure | None:
    """The block `rt` as measured from inside: this batch's note of it (`backend`), else its check's, else the
    ledger's. A measure that names no worker count (no PARSL_WORKER_COUNT where it ran) takes the one PR 1's window
    used: a check's or a result's, else the config's `max_workers_per_node` — every row of a batch waits for this
    measure now (review G3), so its slots are never more than the block's workers less the interactive one."""
    block = backend if isinstance(backend, SessionBlock) else None
    m = _measured(app, rt, block)
    if m is None or m.workers is not None or rt is None:
        return m
    w = (block.workers_seen if block is not None else None) or workers_of(rt)
    return dataclasses.replace(m, workers=w) if w else m


def _measured(app: AppCtx, rt: ShapeRuntime | None, block: SessionBlock | None) -> sz.BlockMeasure | None:
    if block is not None and block.block_measure is not None:
        return block.block_measure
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


def _iso(wall: float | None) -> str | None:
    return None if wall is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(wall))


def _bill_end(wall: float | None) -> float | None:
    """The latest a block whose run ends at `wall` (wall clock) can bill to: that end and the charge allowance a
    facility may bill past it (resources.CHARGE_ALLOWANCE_S) — every BlockLeft.bill_until here reads it."""
    return None if wall is None else wall + resources.CHARGE_ALLOWANCE_S


# ---- the runner a batch's tasks go out on ----------------------------------------------------------------------------

def _batch_runner(app: AppCtx, rt: ShapeRuntime) -> Any:
    """The batch's own runner: the compute shape's config (the same user endpoint, so the same confirmed block) on an
    Executor of its own, whose task group the service mints at its first submit and whose results nobody else
    consumes (S1). A COPY of the config: the shape's own changes with the next confirmation (a fresh `hpcb_block`)."""
    eid = app.state.endpoint_id
    ceiling = _task_ceiling_s(rt.user_endpoint_config)
    uec = copy.deepcopy(facility_uep(app).dispatch_uec(rt.user_endpoint_config))
    return app.runner_factory(eid, user_endpoint_config=uec, walltime=ceiling, timeout=5.0)


# ---- the backend -----------------------------------------------------------------------------------------------------

@dataclass
class OnBlock:
    """What this backend keeps of a task out (`Sent.note`): the block it went out on, whose life its result is proof
    of, and no other's (warmth._same_block)."""

    rt: ShapeRuntime
    block: Block
    guard: session_shell.Guard | None
    job: str | None
    counted: bool = True   # among the shape's and the block's tasks out, until `dropped` says it is out no more


@dataclass
class SessionBlock:
    """The session's compute block, for one batch (`RowBackend`)."""

    name: ClassVar[str] = "session_block"
    chunks: ClassVar[bool] = False

    batch_id: str
    rt: ShapeRuntime | None
    ensure_up: EnsureUp | None = None
    runner: Any = None
    runner_hash: str | None = None     # the block config `runner` sends with (uec_hash at its build)
    old_runners: list[Any] = field(default_factory=list)   # earlier configs' runners, closed once nothing is out
    block_end_at: float | None = None
    block_job: str | None = None
    block_seen_at: float | None = None
    workers_seen: int | None = None
    # batch row sizing: the block as its check measured it from inside (forgotten with the block)
    block_measure: sz.BlockMeasure | None = None
    # what the block knowledge above is about: the confirmation it was learnt under (a new one forgets it)
    confirmed_at: float | None = None
    last_evidence: float = 0.0
    last_unknown_look: float = 0.0
    last_warm: float = 0.0
    # no admission while the next block is being confirmed (`next_block` drops the shape, then awaits the new block's
    # start)
    switching: bool = False
    # after a reap on SSH: the reaped block's user endpoint (`uep.<eid>.<uep id>`), whose relaunched pilots — parsl's,
    # for the task that was out on the dead block — this batch cancels for a while (no one confirmed them)
    old_uep: str | None = None
    old_uep_until: float = 0.0
    last_release: float = 0.0
    # the config hash of the reaped block's user endpoint (`old_uep`): a block confirmed with the SAME config after the
    # reap goes to that same user endpoint, and is the user's, never released
    old_uep_hash: str | None = None
    # blocks of ours that can still bill though no shape holds them: one the next-block switch left to run out its
    # last minutes (job, the wall-clock end), and a block the facility started for a task of ours that reached it
    # after the confirmed one went (the wrong-block guard's job)
    switched_left: list[tuple[str | None, float | None]] = field(default_factory=list)
    relaunched: list[str] = field(default_factory=list)
    # the last task that refused to run on a block it was not sent to, until `learn` notes it: (that block's job, why
    # the confirmed block is gone, None when the refusal does not say so)
    refusal: tuple[str | None, str | None] = (None, None)
    marker_future: Any = None          # a MEP abort's marker task, while it is out: never a second one
    marker_written: bool = False       # …and once it wrote the marker, none again

    # ---- what is known of the block ----

    def remaining(self) -> float | None:
        return None if self.block_end_at is None else self.block_end_at - _now()

    def window(self) -> int:
        """How many tasks of a batch that sizes no row may be out at once, as far as the block is known."""
        workers = self.workers_seen or (workers_of(self.rt) if self.rt is not None else None)
        return capacity_for(workers)

    def config_hash(self) -> str:
        return uec_hash(self.rt) if self.rt is not None else ""

    def facts(self) -> SliceFacts:
        groups = (getattr(r, "task_group_id", None) for r in (self.runner, *self.old_runners) if r is not None)
        return SliceFacts(job=self.block_job, left_s=self.remaining(), seen_at=self.block_seen_at,
                          groups=tuple(str(g) for g in groups if g),
                          watching=bool(self.old_uep) and _now() < self.old_uep_until)

    def measure(self, app: AppCtx) -> sz.BlockMeasure | None:
        return measure_of(app, self.rt, self)

    def shares_worker(self, rt: ShapeRuntime | None) -> bool:
        """Whether an interactive command on `rt` waits behind a task of this batch: the block has one worker."""
        return rt is not None and self.rt is rt and (self.workers_seen or workers_of(rt) or 1) <= 1

    def _note_block(self, app: AppCtx, rt: ShapeRuntime) -> None:
        """What the shape's last check said of the block, from inside it: its job, its remaining walltime (aged by when
        it answered), its worker count — a first evidence a block started."""
        c = rt.last_canary
        if c is None or not c.ok:
            return
        if rt.block.job is not None and c.worker_job is not None and c.worker_job != rt.block.job:
            return
        if rt.confirmed_at is not None and c.answered_at is not None and c.answered_at < rt.confirmed_at:
            return   # an answer from before this block's confirmation: another block's
        age = max(0.0, time.monotonic() - c.answered_at) if c.answered_at else 0.0
        if c.worker_remaining_s is not None:
            self.block_end_at = _now() - age + c.worker_remaining_s
        if c.worker_job:
            self.block_job = c.worker_job
            if self.block_seen_at is None:
                self.block_seen_at = _now() - age
            try:   # a block the batch runs on (or was confirmed for): on the record, as a result naming it would put it
                ledger_session.ledger_of(app).add_block_seen(self.batch_id, c.worker_job)
            except LedgerError:
                pass
        if c.worker_count:
            self.workers_seen = c.worker_count
            self._learn_workers(app, c.worker_job, c.worker_count, uec=uec_hash(rt))
        if c.block_measure is not None:   # batch row sizing: what the block is, from inside: the block's, on the ledger
            m = c.block_measure
            if m.workers is None and c.worker_count:
                m = dataclasses.replace(m, workers=c.worker_count)
            self.block_measure = m
            try:
                ledger_session.ledger_of(app).learn_measure(app.state.endpoint_id, uec_hash(rt), c.worker_job,
                                                            m.to_dict(), now=_now())
            except LedgerError:
                pass

    def _learn_workers(self, app: AppCtx, job: str | None, workers: int, *, uec: str | None = None) -> None:
        """The block's worker count, as a check or a task on it reported it: on the ledger, the block's for every batch
        on it — the window is the smallest of it and each batch's (review round 2: a count one batch had learnt was lost
        with that batch's admission, and a second batch overfilled the block)."""
        uec = uec or self.runner_hash or (uec_hash(self.rt) if self.rt is not None else None)
        if not uec:
            return
        try:
            ledger_session.ledger_of(app).learn_workers(app.state.endpoint_id, uec, job, int(workers), now=_now())
        except (LedgerError, ValueError, TypeError):
            pass

    def _sync_block(self, app: AppCtx, q: Queue, rt: ShapeRuntime) -> None:
        """A new confirmation (a resume after a reap, a switch) is a new block: forget what was known of the old one."""
        if rt.confirmed_at == self.confirmed_at:
            return
        if self.confirmed_at is not None or self.block_job is not None:
            self._forget(q)
        self.confirmed_at = rt.confirmed_at
        self._note_block(app, rt)

    def _forget(self, q: Queue) -> None:
        self.block_end_at = self.block_job = self.block_seen_at = None
        self.workers_seen = self.block_measure = None
        q.busy_streak = 0

    def _runner_for_block(self, app: AppCtx, rt: ShapeRuntime) -> Any:
        """The batch's runner for the block the shape is confirmed for NOW: a new one when the shape's config changed (a
        new confirmation's fresh `hpcb_block` is a new user endpoint — tasks sent with the old config would go to the
        reaped block's user endpoint, live 2026-10-31). The old one is kept until its tasks out have settled."""
        h = uec_hash(rt)
        if self.runner is None or self.runner_hash != h:
            if self.runner is not None:
                self.old_runners.append(self.runner)
            self.runner, self.runner_hash = _batch_runner(app, rt), h
        return self.runner

    def passed(self, app: AppCtx, q: Queue) -> None:
        """Earlier configs' runners are closed once nothing is out."""
        if q.sent or not self.old_runners:
            return
        for r in self.old_runners:
            try:
                r.close()
            except Exception:  # noqa: BLE001
                pass
        self.old_runners.clear()

    # ---- what may go out now ----

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        if self.switching:
            return Wait(q.waiting)
        rt = app.shapes.get("compute")
        if rt is None or (self.rt is not None and rt is not self.rt):
            return Pause("the compute block this batch ran on was released (stop_endpoint, a switch or a teardown)")
        self.rt = rt
        if rt.reap.why:
            return Pause(f"the block is gone (reaped): {rt.reap.why}")
        if not rt.spend_confirmed:
            return Pause("the block's spend is no longer confirmed")
        if hold := warmth.held_block(rt):   # #212: a row is a task to the block request, which a hold never gets
            return Pause(hold)
        self._runner_for_block(app, rt)
        self._sync_block(app, q, rt)
        if self.block_end_at is None:
            self._note_block(app, rt)
        led = ledger_session.ledger_of(app)
        if not led.counts(q.id).get("backlog", 0):
            return Wait(q.waiting)   # nothing left to admit: the gate has nothing to hold back, and asks for no block
        record: Record = {}
        if (env := env_mod.record_of(rec)) is not None:   # block environments: rows go only once their env is there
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
        remaining, wall = self.remaining(), float(rec["task_walltime_s"])
        if remaining is None:
            return Wait("the block's remaining walltime is not known yet (its first check has not answered from inside "
                        "it): nothing is admitted until it is", record)
        if not row_engine.admit_ok(remaining, wall) and q.next_block:
            return Wait(f"the block in front (job {self.block_job or '?'}) has ~{max(0, int(remaining))} s of walltime "
                        "left, too little for a row; the next block, which the user confirmed, is asked for once the "
                        "tasks on this one finish" + ("" if fresh_ok(app) else " and this one ends"), record)
        if not row_engine.admit_ok(remaining, wall):
            job = f" (job {self.block_job})" if self.block_job else ""
            return Pause(f"the block{job} has ~{max(0, int(remaining))} s of walltime left, under task_walltime_s + "
                         f"the {row_engine.MARGIN_S:g} s margin ({int(wall + row_engine.MARGIN_S)} s): the rest needs "
                         f"a new block, which needs the user's yes — run_batch(batch_id='{q.id}', confirm_spend=True)",
                         record=record)
        if rec.get("cores") is None:
            return Room(self.window(), record=record)
        measure = self.measure(app)
        if measure is None:
            # sized or not (review G3: an unsized row admitted before the measure ran with no slot and no memory watch):
            # every row of a batch recorded with a size waits for the block's own measure
            return Wait("the block's size is not measured yet (its first check has not answered from inside it): "
                        "nothing is admitted until it is — each row then runs in a slot of its own, watched at its "
                        "memory", record)
        # batch row sizing: the rows' slots on the block as it measured
        sized = self._sized_now(app, rt, rec, measure, record)
        if not isinstance(sized, sz.Sizing):
            return sized
        # the node lock directory's name carries the block's token: every row of every batch on it the same one
        slot = row_engine.Slot(cores=sized.cores, cpu_ids=measure.cpu_ids, gpus=sized.gpus, gpu_ids=measure.gpu_ids,
                               gpu_kind=measure.gpu_kind, memory_mb=sized.memory_mb, pin=sized.pin,
                               token=led.slot_token(app.state.endpoint_id, uec_hash(rt), now=_now()))
        return Room(sz.fit(measure, sized).slots, slot, record=record)

    def _sized_now(self, app: AppCtx, rt: ShapeRuntime, rec: Record, measure: sz.BlockMeasure,
                   record: Record) -> sz.Sizing | Wait | Pause:
        """The batch's row size on this measured block, as admission uses it — or why it pauses: a block of several
        nodes (refused), a row that cannot fit (needs_sizing, with the numbers), a defaulted size on a block with GPUs
        (asks), a pilot whose rows have all run (needs_sizing, with the proposal). A pilot's rows run with the whole
        block; a default memory is the block's share, resolved here once. What the batch's record then says of its size
        is added to `record`."""
        led = ledger_session.ledger_of(app)
        bid = self.batch_id

        def ask(why: str, proposal: sz.Proposal | None = None) -> Pause:
            return Pause(why, sizing=True, proposal=proposal, record=record)

        if (why := multi_node(rt, measure)) is not None:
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
            tasks = led.tasks(bid)
            # run = out or settled; a row sent back (a busy slot, a reap's requeue) runs again (review F5a)
            ran = [t for t in tasks if int(t.get("attempt") or 0) > 0 and t["state"] in (*HOLDING, *TERMINAL)]
            settled = [t for t in ran if t["state"] in TERMINAL]
            if len(settled) >= min(pilot, len(tasks)):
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
        f = sz.fit(measure, sized)
        if f.why_not:
            return ask(f"{f.why_not}: {sz.would_need(sized)}; or size the rows to fit it: "
                       f"{sz.resize_call(bid, sized.gpus)}")
        if sized.memory_mb is None and f.memory_mb:
            record["memory_mb"] = f.memory_mb
            sized = dataclasses.replace(sized, memory_mb=f.memory_mb)
        return sized

    # ---- a task out, and what came back of it ----

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        rt = self.rt
        assert rt is not None   # `room` answered for this block, under the same lock
        guard = warmth._new_guard(rt)
        try:
            fut = self.runner.submit(session_shell.guard_prefix(guard) + script)
        except Exception:   # the Executor refused before sending (shut down): never sent
            rt.runner_stale = True
            self.runner = None
            raise
        rt.batch_inflight += 1
        rt.block.rows += 1   # our work on THIS block: it vouches for no other (warmth._confirm_worker)
        return Sent(key, rows, fut, OnBlock(rt, rt.block, guard, self.block_job))

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        on: OnBlock = sent.note
        if not on.counted:
            return
        on.counted = False
        if on.block.rows > 0:
            on.block.rows -= 1
        if on.rt.batch_inflight > 0:
            on.rt.batch_inflight -= 1

    def let_go(self, app: AppCtx, q: Queue) -> None:
        """Another server holds the batch's lease now. Its rows still out are the ledger's, which the lease holder
        collects; their counts come off this server's runtime and block too (`dropped`) — nothing here ticks the queue
        again, so left up they would read as work on the block for good, and as an earlier block's after a reap (review
        round 2 of the spend clock, N2: D9's clock never ended). Still running on the block they went out on, they are
        kept as `AppCtx.let_go_rows` until they end — their own future, or the ledger's row for their attempt settled
        by the lease holder (warmth._let_go_ended): work on that block, an earlier block's after a reap, and no idle
        presumption while they run (review round 3, N7: they were counted nowhere). No time bound ends them (review
        round 4, N8: one queued behind a relaunched block ran past it)."""
        kept = [r for r in app.let_go_rows if not warmth._let_go_ended(app, r)]
        for sent in q.sent.values():
            if not sent.handle.done():
                row = sent.rows[0]
                kept.append(LetGoRow(block=sent.note.block, future=sent.handle, endpoint_id=app.state.endpoint_id,
                                     batch_id=row.batch_id, index=row.idx, attempt=row.attempt))
            self.dropped(app, sent)
        app.let_go_rows = kept

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        rc, out, err = shell = row_engine.shell_fields(result)
        on: OnBlock | None = sent.note if sent is not None else None
        wrong = None
        if on is not None and on.guard is not None and rc is not None:
            wrong = session_shell.refusal(rc, err, on.guard)
        elif rc == session_shell.WRONG_BLOCK_EXIT and session_shell.WRONG_BLOCK_MARKER in err:
            wrong = session_shell.Refusal(None)
        if wrong is None:
            rep = row_engine.parse_result(out)
            return Answer(reports=[rep] if rep is not None else [], shell=shell)
        # it reached ANOTHER block than the one it went out on and ran nothing
        answer = Answer(refused="refused on a replacement block", shell=shell)
        self.refusal = (wrong.job, None)   # noted (`learn`) once the queue has settled the row
        rt = app.shapes.get("compute")
        if not warmth._same_block(rt, on.block if on is not None else None):
            # it went out on an earlier block — one a reap, a rejection or a switch has replaced since — or on one not
            # known here (pulled by REST after a restart): that block's end is known already, or is not this block's
            # to say. The block confirmed now is not the one it was sent to: it is left alone (review round 4 of the
            # spend clock, N10: it was reaped, the user's yes withdrawn and D9's clock banked)
            return answer
        job = "job " + wrong.job if wrong.job else "a job hpc-bridge cannot read"
        why = (f"the confirmed block (job {self.block_job or '?'}) is gone: a task of {self.batch_id} reached another "
               f"block ({job}) and refused to run there")
        self.refusal = (wrong.job, why)
        answer.pause = Pause(f"the block was reaped — {why}")
        return answer

    def failure(self, exc: BaseException) -> Answer | None:
        if globus_tasks.client_side(exc):
            # the SDK's own machinery failed (its result watcher quit: a laptop asleep, a network down) — not the task,
            # which runs on in the block. It keeps its slot (nothing is refilled on it), the runner is rebuilt, and its
            # result is pulled by REST
            if self.runner is not None:
                print(f"hpc-bridge: batch {self.batch_id}: the SDK's result channel failed ({type(exc).__name__}: "
                      f"{exc}); rebuilding its runner, results by REST", file=sys.stderr)
                self.old_runners.append(self.runner)
                self.runner, self.runner_hash = None, None
            return None
        text = f"{type(exc).__name__}: {exc}"
        return Answer(error=text, lost=bool(runner.LOST_WORKER.search(text)))

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        if answer.refused is not None:
            self._learn_refusal(app)
            return
        for rep in answer.reports:
            if rep.remaining_s is not None:
                # remaining_s held when the wrapper wrote its result (`ended`): a result delivered late (REST after the
                # laptop slept, a restart) never reads as fresh, and a worker clock ahead of ours adds no time (code
                # review C2)
                self.block_end_at = (_now() if rep.ended is None else min(_now(), rep.ended)) + rep.remaining_s
            if rep.job:
                self.block_job = rep.job
                if self.block_seen_at is None:
                    self.block_seen_at = _now()
                ledger_session.ledger_of(app).add_block_seen(self.batch_id, rep.job)
            if rep.workers:
                self.workers_seen = rep.workers
                self._learn_workers(app, rep.job, rep.workers)
        rt = app.shapes.get("compute")
        if answer.reports and warmth._same_block(rt, sent.note.block if sent is not None else None):
            rt.block.warm_confirmed_at = time.monotonic()   # a worker of the block it went out on answered: liveness

    def _learn_refusal(self, app: AppCtx) -> None:
        """What a task's refusal to run on another block says of the confirmed one, once its row is settled: marking the
        block retires its config in the ledger, which raises while the ledger is busy."""
        (job, why), self.refusal = self.refusal, (None, None)
        if job and job not in self.relaunched and job != self.block_job:
            self.relaunched.append(job)
            ledger_session.ledger_of(app).add_block_seen(self.batch_id, job)
        if why is None:
            return
        rt = app.shapes.get("compute")
        if rt is not None and rt is self.rt and rt.reap.why is None:
            warmth._mark_reaped(app, rt, why, warmth._release_bound(app, "compute", rt), kicked=True)
        live_work.retire_all(app, self.rt, why)

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: frozenset[str]) -> Recovered | None:
        client = globus_tasks.lookup_client(app, self.runner)
        if client is None:
            return None
        return await globus_tasks.recover(client, f"batch {self.batch_id}", q, known, groups, recorded,
                                          read=lambda result: self.read(app, q, None, result),
                                          names_its_rows=lambda answer: bool(answer.reports))

    # ---- the scheduler's word on what is out ----

    async def look(self, app: AppCtx, q: Queue, rec: Record) -> AsyncIterator[Verdict]:
        async for v in self._evidence(app, q):
            yield v
        await self._release_old_uep(app)
        async for v in self._unknown_evidence(app):
            yield v

    async def _evidence(self, app: AppCtx, q: Queue) -> AsyncIterator[Verdict]:
        """SSH only: while tasks are out, look up the job(s) they were sent to on the free login shape now and then; a
        job the scheduler says has ended settles the tasks out on it `lost`, on that evidence (a reaped block: sacct
        says CANCELLED). The rows are the ledger's — a dead server's too — and each one's job is the one it was sent to
        (this process's record, else the ledger's `sent_job`, else the last block the batch saw)."""
        if not facility_caps(app).can_meter_scheduler:
            return
        now = _now()
        led = ledger_session.ledger_of(app)
        out_rows = led.tasks(self.batch_id, states=("in_flight",))
        if not out_rows:
            return
        oldest = min((float(t["admitted_at"]) for t in out_rows if t.get("admitted_at")), default=None)
        if oldest is None or now - oldest < EVIDENCE_AFTER_S or now - self.last_evidence < EVIDENCE_EVERY_S:
            return
        self.last_evidence = now
        seen = json.loads(led.batch(self.batch_id).get("blocks_seen") or "[]")
        fallback = self.block_job or (str(seen[-1]) if seen else None)
        by_job: dict[str, list[RowRef]] = {}
        for t in out_rows:
            row = RowRef(self.batch_id, int(t["idx"]), int(t["attempt"]))
            sent = _sent_with(q, row)
            job = sent.note.job if sent is not None else (t.get("sent_job") or None)
            job = job or fallback
            if job and session_shell._JOB_ID.fullmatch(str(job)):
                by_job.setdefault(str(job), []).append(row)
        for job, rows in by_job.items():
            async for v in self._evidence_for(app, q, job, tuple(rows), now):
                yield v

    async def _evidence_for(self, app: AppCtx, q: Queue, job: str, rows: tuple[RowRef, ...],
                            now: float) -> AsyncIterator[Verdict]:
        j = shlex.quote(job)
        cmd = (f"s=$(squeue -h -j {j} -o %T 2>/dev/null | head -n 1); "
               f"a=$(sacct -X -n -P -j {j} -o State 2>/dev/null | head -n 1 | awk '{{print $1}}'); "
               f"u=$(sacct -X -n -P -j {j} -o SubmitLine%800 2>/dev/null | grep -o 'uep\\.[0-9a-f.-]*' | head -n 1); "
               f"p=$(qstat -x -f {j} 2>/dev/null | sed -n 's/^ *job_state = //p' | head -n 1); "
               'echo "HPCB_JOB_STATE squeue=$s sacct=$a pbs=$p uep=$u"')
        try:
            res = await app.login_channel.runner(app)(cmd)
        except Exception:  # noqa: BLE001 - no evidence this pass
            return
        m = re.search(r"HPCB_JOB_STATE squeue=(\S*) sacct=(\S*) pbs=(\S*) uep=(\S*)", res.stdout or "")
        if not m:
            return
        sq, sa, pb = m.group(1), m.group(2), m.group(3)
        if sq in ("RUNNING", "COMPLETING", "PENDING", "CONFIGURING", "SUSPENDED") or pb in ("R", "Q", "E", "H"):
            return
        state = sa if sa in _ENDED else ("F" if pb == "F" else "")
        if not state:
            return
        why = (f"sacct says the block's job {job} is {state}" if state != "F" else
               f"PBS says the block's job {job} finished")
        rt = self.rt
        # the block confirmed now is the one that ended only if these rows went out on it, or the job is its own (a dead
        # server's rows, which this process never sent): rows of an earlier block (a check found it gone, and the user
        # confirmed the next) say nothing of it (review round 4 of the spend clock, N10). `block_job` is no ground: it
        # still names the earlier block until the pass after a confirmation (`_sync_block` runs after this one)
        on_bound = rt is not None and (
            any(warmth._same_block(rt, s.note.block) for s in (_sent_with(q, row) for row in rows) if s is not None)
            or (rt.block.job is not None and job == rt.block.job))
        if re.fullmatch(r"uep\.[0-9a-f-]{36}\.[0-9a-f-]{36}", m.group(4) or "") and job == self.block_job:
            self.old_uep, self.old_uep_until = m.group(4), now + RELEASE_OLD_UEP_S
            self.old_uep_hash = self.runner_hash or (uec_hash(rt) if rt is not None else None)
        self._keep_counted(app, q, rows, now)
        yield Verdict(rows, why)
        if not on_bound:
            return
        full = f"the block (job {job}) ended under the batch — {why}"
        if rt is not None and job in (self.block_job, rt.block.job):   # (`block_job` may still name the earlier block)
            if app.shapes.get("compute") is rt and rt.reap.why is None:
                warmth._mark_reaped(app, rt, full, warmth._release_bound(app, "compute", rt), kicked=False)
            live_work.retire_all(app, rt, full)
        yield Verdict((), why, pause=Pause(
            f"the block was reaped — {full}; its tasks out were settled lost, the backlog is kept"))

    def _keep_counted(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], now: float) -> None:
        """The tasks of rows about to be settled on their block's end go on the endpoint's evidence
        (`AppCtx.sent_checks`): parsl counts a task out on a dead block until it gives the block's manager up (~105 s:
        S8), and each 60 s poll until then can start a block for it — so a stop waits for the service's word on them,
        never for the rows' alone (fake cluster 2026-12-22: `down`, and a block for them 10 s later). Nothing is awaited
        between this and the settling, so no stop finds the rows settled and their tasks not kept."""
        if app.state.endpoint_id is None or not facility_caps(app).can_cancel_blocks:
            return
        led, client = ledger_session.ledger_of(app), globus_tasks.lookup_client(app, self.runner)
        kept = []
        for ref in rows:
            sent, row = _sent_with(q, ref), led.task(self.batch_id, ref.idx) or {}
            fut = sent.handle if sent is not None else None
            tid = getattr(fut, "task_id", None) or row.get("task_id")
            if fut is not None or tid:
                kept.append(SentCheck(future=fut, client=client, task_id=str(tid) if tid else None, what="row",
                                      sent_at=float(row.get("admitted_at") or now),
                                      ceiling_at=now + RELEASE_OLD_UEP_S))
        warmth._keep_checks(app, app.state.endpoint_id, kept)

    async def _release_old_uep(self, app: AppCtx) -> None:
        """After a reap on SSH: parsl starts a block for the task that was out on the dead one (it stays outstanding
        until the interchange declares its manager lost, ~105 s: S8) — a block nobody confirmed (#204's pattern). That
        user endpoint's config is retired and nothing of ours runs there any more (the batch and the interactive shape
        wait for the user's yes, which asks for a fresh one), so its pilots are cancelled, by its own `uep.<eid>.<uep
        id>` marker — never the endpoint-wide one, which would take the new block too."""
        if (not self.old_uep or _now() > self.old_uep_until
                or not facility_caps(app).can_cancel_blocks
                or _now() - self.last_release < RELEASE_EVERY_S):
            return
        cur = app.shapes.get("compute")
        if (cur is not None and cur.spend_confirmed and self.old_uep_hash is not None
                and uec_hash(cur) == self.old_uep_hash):
            # the block the user confirmed after the reap went to the SAME user endpoint (the same config: no fresh one
            # per confirmation here): its pilot carries that marker and is the user's block — never released
            self.old_uep = None
            return
        self.last_release = _now()
        mark = shlex.quote(self.old_uep)
        cmd = (f"ids=$(squeue -h -u \"$USER\" -o '%i|%o' 2>/dev/null | awk -F'|' -v m={mark} "
               "'index($2,m){print $1}'); "
               '[ -n "$ids" ] && scancel $ids 2>/dev/null; echo "HPCB_RELEASED $ids"')
        try:
            res = await app.login_channel.runner(app)(cmd)
        except Exception:  # noqa: BLE001 - try again next pass
            return
        _, _, ids = (res.stdout or "").partition("HPCB_RELEASED")   # (squeue's lines: an id on each)
        jobs = [j for j in ids.split() if session_shell._JOB_ID.fullmatch(j)]
        led = ledger_session.ledger_of(app)
        cost.offer_cancelled(app, str(app.state.endpoint_id), jobs)   # a block ran there: the session's spend counts it
        for j in jobs:
            led.add_block_seen(self.batch_id, j)
            led.event(self.batch_id, "batch.release", {"job": j, "uep": self.old_uep})
            ledger_session.journal({"event": "batch.release", "batch_id": self.batch_id, "job_id": j,
                                    "uep": self.old_uep})

    async def _unknown_evidence(self, app: AppCtx) -> AsyncIterator[Verdict]:
        """SSH only: an unknown submit stops holding the stop once evidence says its task can never run nor start a
        block — the config it went out with is retired (a stop or a reap: nothing of ours submits with it again), and
        the user endpoint that config targets has exited, with no pilot of it queued, in two looks a few seconds apart.
        A task left pending at the service does not start a user endpoint again; only a new submit with its config would
        (spike S5). Counted from the failure (`unknown_since`), never the admission: the POST is long over by then. The
        row stays what it was in the ledger (its fate is still unknown), with that evidence (`unheld`)."""
        if not facility_caps(app).can_meter_scheduler or app.state.endpoint_id is None:
            return
        now = _now()
        if now - self.last_unknown_look < EVIDENCE_EVERY_S:
            return
        led = ledger_session.ledger_of(app)
        rows = [r for r in led.unknown_holding(self.batch_id)
                if r.get("unknown_since") and now - float(r["unknown_since"]) >= UNKNOWN_SETTLE_S
                and r.get("sent_uec") and led.retired(app.state.endpoint_id, str(r["sent_uec"]))]
        if not rows:
            return
        self.last_unknown_look = now
        seen = json.loads(led.batch(self.batch_id).get("blocks_seen") or "[]")
        by_job: dict[str, list[RowRef]] = {}
        for r in rows:
            job = str(r.get("sent_job") or (seen[-1] if seen else ""))
            if session_shell._JOB_ID.fullmatch(job):
                by_job.setdefault(job, []).append(RowRef(self.batch_id, int(r["idx"]), int(r["attempt"])))
        for job, group in by_job.items():
            j = shlex.quote(job)
            cmd = (f"u=$(sacct -X -n -P -j {j} -o SubmitLine%800 2>/dev/null | grep -o 'uep\\.[0-9a-f.-]*' "
                   "| head -n 1); "
                   'if [ -z "$u" ]; then echo "HPCB_UEPX none"; else '
                   'a=$(ps -eo args 2>/dev/null); sleep 3; b=$(ps -eo args 2>/dev/null); '
                   'q=$(squeue -h -u "$USER" -o %o 2>/dev/null | grep -cF "$u"); '
                   "echo \"HPCB_UEPX $u $(printf '%s\\n' \"$a\" | grep -cF \"$u\") "
                   "$(printf '%s\\n' \"$b\" | grep -cF \"$u\") $q ${#a} ${#b}\"; fi")
            try:
                res = await app.login_channel.runner(app)(cmd)
            except Exception:  # noqa: BLE001 - no evidence this pass
                continue
            m = re.search(r"HPCB_UEPX (uep\.[0-9a-f-]{36}\.[0-9a-f-]{36}) (\d+) (\d+) (\d+) (\d+) (\d+)",
                          res.stdout or "")
            if (not m or m.group(2) != "0" or m.group(3) != "0" or m.group(4) != "0"
                    or "0" in (m.group(5), m.group(6))):
                continue
            yield Verdict(tuple(group), f"its user endpoint ({m.group(1)}) has exited with no pilot of it queued, and "
                                        "the config it went out with is retired: a task left pending at the service "
                                        "does not start it again (only a new submit with that config would), so this "
                                        "submit can neither run nor start a block", unheld=True)

    # ---- the next block, and a block still starting ----

    async def next_block(self, app: AppCtx, q: Queue, rec: Record) -> NextBlock | None:
        rt = app.shapes.get("compute")
        led = ledger_session.ledger_of(app)
        rem = self.remaining()
        c = led.counts(q.id)
        if not c.get("backlog", 0) or rec["state"] != "admitting":
            q.next_block = False   # nothing left for a next block to run, or the batch was paused, drained or stopped
            return None
        if (not q.next_block or self.ensure_up is None or rt is None or rt is not self.rt or not fresh_ok(app)
                or rem is None or row_engine.admit_ok(rem, float(rec["task_walltime_s"])) or q.sent or rt.inflight
                or rt.batch_inflight or c.get("submit_unknown", 0) or c.get("in_flight", 0)
                or warmth._live_task_handles(app, "compute")):
            return None
        old_job = self.block_job
        async with app.lock:
            if app.shapes.get("compute") is not rt or led.batch(q.id)["state"] != "admitting":
                return None
            # the block in front runs out its last minutes on its own: banked to its end and the charge allowance a
            # facility may bill past it (resources.bill_bound_s), and named until then — while it can bill
            warmth._bank_warm_interval(rt, app)
            billed = resources.bill_bound_s(rem)
            if billed > 0:
                cost.accrue(rt, app, cost.node_hours(billed, cost._block_nodes(rt, app)))
            cost.end_block(rt, app, "left")   # it runs out its last minutes on its own
            self.switched_left.append((old_job, _now() + max(0.0, billed)))
            warmth._drop_compute_shape_locked(app)
            self.switching = True
        try:
            st = await self.ensure_up(app, True)
        finally:
            self.switching = False
        if st.status not in ("up", "provisioning"):   # a question, a refusal (the operator's ceiling), a call out…
            return NextBlock(st, old_job, pause=Pause(
                f"the next block could not be confirmed ({st.status}): {st.notice or ''}".strip()))
        self.rt = new = app.shapes.get("compute")
        if new is not None:
            self._runner_for_block(app, new)
        self._forget(q)
        q.next_block = False
        if new is None:
            return NextBlock(st, old_job)
        self._note_block(app, new)
        return NextBlock(st, old_job, record={"uec_hash": uec_hash(new)})

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        """Nothing known of the block yet (it is still starting, or a new one was just asked for) and nothing of the
        batch out: check it, as a run_shell would, at most every 10 s, so the batch learns when it answers."""
        if q.sent or self.remaining() is not None or _now() - self.last_warm < 10.0:
            return None
        rt = app.shapes.get("compute")
        if rt is None or not rt.spend_confirmed or rec["state"] != "admitting":
            return None
        self.last_warm = _now()
        async with app.lock:
            if app.shapes.get("compute") is rt:
                await warmth._ensure_warm_runner(app, "compute")
        if app.shapes.get("compute") is rt:
            self._note_block(app, rt)
        return None

    # ---- a cancelled batch's rows ----

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        """The CANCELLED marker in the batch's own directory, which each running wrapper watches: over the free login
        shape on an SSH endpoint; on a facility MEP as ONE small task on the batch's confirmed, live block
        (`_marker_block_why_not`) — never a second while one is out."""
        cmd = (f"mkdir -p {row_engine.quoted_dir(results_dir)} && touch {row_engine.quoted_dir(results_dir)}/"
               f"{row_engine.CANCEL_MARKER} && echo HPCB_MARKED")
        try:
            if facility_caps(app).has_login_channel:
                out = await app.login_channel.runner(app)(cmd)
                return None if "HPCB_MARKED" in (out.stdout or "") else "the login shape did not answer for it"
            if self.marker_written:   # a marker is never taken back: no second task for it
                return None
            fut = self.marker_future
            if fut is None:
                if (why := self._marker_block_why_not(app)) is not None:
                    return why
                rt = app.shapes.get("compute")
                guard = warmth._new_guard(rt) if rt is not None else None
                fut = self.marker_future = self.runner.submit(session_shell.guard_prefix(guard) + cmd)
            budget = MARKER_WAIT_S if deadline is None else max(0.0, min(MARKER_WAIT_S, deadline - time.monotonic()))
            try:
                res = await asyncio.to_thread(fut.result, budget)
            except TimeoutError:
                return (f"its task was sent to the block but has not run within {int(budget)} s — no other is sent; it "
                        "lands once a worker frees")
            self.marker_future = None
            if "HPCB_MARKED" in row_engine.shell_fields(res)[1]:
                self.marker_written = True
                return None
            return "its task ran but did not write it (another block answered, or the results dir is unwritable)"
        except Exception as exc:  # noqa: BLE001 - the marker is best effort; the answer says the tasks are still out
            self.marker_future = None
            print(f"hpc-bridge: the cancel marker could not be written ({type(exc).__name__}: {exc})", file=sys.stderr)
            return f"{type(exc).__name__}: {exc}"

    def _marker_block_why_not(self, app: AppCtx) -> str | None:
        """Why a MEP marker task may NOT be sent now, or None when it may. It is a submit: it may only go to the block
        the batch's tasks run on, while that block is confirmed, live and not ending, its config not retired, with a
        worker the batch keeps free — else it would revive the user endpoint and start a block nobody confirmed (#204's
        pattern), or wait behind the very row it is meant to end."""
        rt = app.shapes.get("compute")
        if self.runner is None or rt is None or self.rt is not rt:
            return "no confirmed block of this batch's is bound here (a restart, a stop or a switch)"
        if not rt.spend_confirmed or rt.reap.why:
            return "the block's spend is no longer confirmed" + (f" (reaped: {rt.reap.why})" if rt.reap.why else "")
        if hold := warmth.held_block(rt):   # #212
            return hold
        if self.runner_hash != uec_hash(rt) or (
                app.state.endpoint_id is not None
                and ledger_session.ledger_of(app).retired(app.state.endpoint_id, uec_hash(rt))):
            return "the block's config was retired"
        rem = self.remaining()
        if rem is None or rem < MARKER_MIN_REMAINING_S:
            return "the block's remaining walltime is unknown or nearly gone"
        if (self.workers_seen or workers_of(rt) or 1) <= 1:
            return ("the block has one worker, which the batch's task holds: a marker task would wait behind the very "
                    "row it is meant to end")
        return None

    # ---- what can still bill, and the end ----

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        """The session's confirmed block; the ones a stop, detach, reconnect or switch left draining on this endpoint
        (`app.left_blocks`, a facility endpoint's); the one the batch's next-block switch left to run out its last
        minutes; a block the facility started for a task of ours after the confirmed one went; and, for a while after a
        reap, the reaped block's user endpoint, which may start a pilot for the task that was out on it. Each
        `bill_until` is the latest it can bill to: its end and the charge allowance (`_bill_end`; a left block's `until`
        carries it already, warmth._bill_end)."""
        out: list[BlockLeft] = []
        named: set[str] = set()
        ssh = facility_caps(app).can_cancel_blocks
        rt = app.shapes.get("compute")
        if rt is not None and rt.spend_confirmed:
            job = rt.block.job or self.block_job
            how = ("stop_endpoint() releases it" if ssh else
                   "the facility idle-releases it once no work is sent (nothing here can cancel it); the user's own "
                   f"scancel {job} ends it now" if job else "the facility idle-releases it once no work is sent")
            out.append(BlockLeft(job_id=job, bill_until=_iso(_bill_end(self.block_end_at)), how_to_end=how))
            if job:
                named.add(str(job))
        now_m, now_w = time.monotonic(), _now()
        for left in warmth._prune_left(app):
            if left.endpoint_id not in (None, app.state.endpoint_id) or (left.job and left.job in named):
                continue
            until = None if left.until is None else now_w + (left.until - now_m)
            what = ("a check of ours still queued there" if left.kind == "check" else
                    f"a job that may be queued there ({left.held}, no job id read)" if left.kind == "held" else
                    f"left draining by a {left.how}")
            out.append(BlockLeft(job_id=left.job, bill_until=_iso(until), how_to_end=(
                f"{what}: the facility idle-releases it once no work is sent (nothing here can cancel it)"
                + (f"; the user's own scancel {left.job} ends it now" if left.job else ""))))
            if left.job:
                named.add(str(left.job))
        for job, end in self.switched_left:   # a job unknown here is never taken for another block: always listed
            if (end is None or end > now_w) and not (job and str(job) in named):
                out.append(BlockLeft(job_id=job, bill_until=_iso(end), how_to_end=(
                    "the block in front when the batch moved to the next one: it runs out its last minutes with "
                    "nothing of ours on it" + ("; stop_endpoint() cancels it" if ssh else
                                       f"; the user's own scancel {job} ends it"))))
                if job:
                    named.add(str(job))
        for job in self.relaunched:
            if job not in named:
                out.append(BlockLeft(job_id=job, how_to_end=(
                    "the facility started it for a task of ours that reached it after the confirmed block went; it "
                    "idle-releases once no work is sent" + ("; stop_endpoint() cancels it" if ssh else
                                                            f"; the user's own scancel {job} ends it now"))))
                named.add(job)
        if self.old_uep and now_w < self.old_uep_until:
            out.append(BlockLeft(job_id=None, bill_until=_iso(_bill_end(self.old_uep_until)), how_to_end=(
                f"the reaped block's user endpoint ({self.old_uep}) may start a pilot for the task that was out on it: "
                f"hpc-bridge cancels its pilots by that marker until {_iso(self.old_uep_until)}")))
        return out

    def close(self) -> None:
        if self.runner is not None:
            self.runner.close()


def _sent_with(q: Queue, row: RowRef) -> Sent | None:
    """The task this process has out for one attempt of a row, if it has one."""
    return next((s for s in q.sent.values() if row in s.rows), None)


def for_batch(app: AppCtx, bid: str, rt: ShapeRuntime, ensure_up: EnsureUp,
              old: RowBackend | None = None) -> SessionBlock:
    """The session's block `rt` for the batch `bid`. `old`: what ran it here before a resume — itself while it is on
    that same block; else what it knew of the blocks before `rt` goes on (their runners, whose tasks may still answer;
    the ones that can still bill)."""
    if isinstance(old, SessionBlock) and old.rt is rt:
        old.ensure_up = ensure_up
        block = old
    else:
        block = SessionBlock(bid, rt, ensure_up, runner=_batch_runner(app, rt), runner_hash=uec_hash(rt))
        if isinstance(old, SessionBlock):
            block.old_runners = old.old_runners + ([old.runner] if old.runner is not None else [])
            block.old_uep, block.old_uep_until, block.old_uep_hash = old.old_uep, old.old_uep_until, old.old_uep_hash
            block.switched_left, block.relaunched = old.switched_left, old.relaunched
    if block.block_end_at is None:   # never over what a result said since: a check can be older than that
        block._note_block(app, rt)
    return block
