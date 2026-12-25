"""A batch's rows on a session's block that the node program runs (`counterpart_driver.NodeBlock`; vault
`Modules/counterpart_block.md`).

- A row is one command, in a session of its own on the block's node, asked for under a name of its own. The name is on
  the ledger before the row goes, so a send whose answer was lost is asked for again by it, here or by a later server,
  and runs once.
- Its answer comes from the node, or from the files it left in the batch's directory and the job's. It is said lost only
  once the scheduler said that the block's job is over and a look at those files, begun after, found no exit code.
- What may go out (`room`) follows the rules every session block has (`block_terms`), with the size and the walltime the
  node program gave.

`Handover` is a batch resumed on a block of the other kind while rows are out: each row stays with the class that sent
it."""
from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import math
import secrets
import time
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar

from . import (
    block_terms,
    chunk_evidence,
    cost,
    counterpart_driver,
    counterpart_pool,
    ledger_session,
    live_work,
    node_job,
    resources,
    row_engine,
    sched_channel,
    warmth,
)
from .block_runner import CommandLost
from .config import _task_ceiling_s
from .context import AppCtx, Block, LetGoRow, ShapeRuntime
from .counterpart_driver import NodeBlock
from .ledger import HOLDING, JOB_LIVE, LedgerError
from .models import BlockLeft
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
from .sizing import BlockMeasure

# Asked for under a row's name where only its answer is wanted: a node that never got the row runs this in its place.
STAND_IN = f"echo {counterpart_pool.NOT_TAKEN}"

RECOVER_WAIT_S = 2.0         # how long one pass waits for the answers of rows an earlier server sent
ASK_AGAIN_S = 1.0            # between two tries at a ledger that was busy
FILES_QUIET_S = 2.0          # between two reads of what cut-off rows left: twice as long each time nothing was settled…
FILES_QUIET_MAX_S = 30.0     # …up to this
READY_EVERY_S = 10.0         # how often a pass asks after a block that has not started
MARK_WAIT_S = 30.0           # how long a stop waits for the block's node to write the cancel marker
DECLINES = 3                 # rows in a row that a live node would not start, before the batch says so and pauses


class RowLeft(Exception):
    """Nobody here waits for the row any more. It may still run: whoever holds the batch asks for it by its name."""


class Row(concurrent.futures.Future[Answer]):
    """One attempt of a row, given to a node job: what the queue waits on (`pool_backend.Handle`)."""

    def __init__(self, ref: RowRef, driver: NodeBlock, key: str, *, ceiling: float = 0.0) -> None:
        super().__init__()
        self.ref, self.driver, self.key, self.ceiling = ref, driver, key, ceiling
        self.task_id = counterpart_driver.row_id(driver.origin, key)
        self.wire: counterpart_driver.Sent | None = None   # the command, once it is on its way
        self.stopped = False
        self.over_at: float | None = None   # when the scheduler's word that its block is over was first had here
        self.set_running_or_notify_cancel()

    def answer(self, got: Answer) -> None:
        if not self.done():
            self.set_result(got)

    def leave(self, why: str) -> None:
        if not self.done():
            self.set_exception(RowLeft(why))

    def stop(self) -> None:
        """Its batch was stopped. One the node was not asked for never goes; one it may have ends by the marker."""
        self.stopped = True
        if self.wire is not None and not self.wire.asked:
            self.driver.cancel(self.wire)


@dataclass
class OnNode:
    """What this backend keeps of a row out (`Sent.note`): the block it went out on."""

    rt: ShapeRuntime
    block: Block
    counted: bool = True   # among the shape's and the block's rows out, until `dropped` says it is out no more


@dataclass
class CounterpartSessionBlock(RowBackend):
    """The session's compute block, run by the node program, for one batch."""

    name: ClassVar[str] = "counterpart_block"

    batch_id: str
    rt: ShapeRuntime | None
    ensure_up: block_terms.EnsureUp | None = None
    # no admission while the next block is being confirmed (`next_block` drops the shape, then awaits its start)
    switching: bool = False
    # the pause of a batch whose block is over or starts nothing: it asks for the user's yes once a row waits, whatever
    # block was confirmed meanwhile
    owed: Pause | None = None
    # what the four after it are about: the confirmation they were learnt under
    confirmed_at: float | None = None
    seen_at: float | None = None
    noted: tuple[str, bool] | None = None   # the job, and whether its size too, that the ledger was told
    last_ready: float = -math.inf
    declines: int = 0
    found: dict[str, Row] = field(default_factory=dict)          # rows an earlier server sent, being asked after
    cut: dict[str, Row] = field(default_factory=dict)            # rows only their files can answer for
    watched: dict[str, NodeBlock] = field(default_factory=dict)  # the blocks of `found`, by the row that names each
    reading: list[asyncio.Task[None]] = field(default_factory=list)   # the task that reads the files of `cut`

    # ---- what is known of the block ----

    def _driver(self) -> NodeBlock | None:
        d = self.rt.block.driver if self.rt is not None else None
        return d if isinstance(d, NodeBlock) else None

    def _ends(self) -> tuple[str, float] | None:
        """What ends the block first, its walltime or its deadline, and in how many seconds. None until its node
        answered and it is known when it began."""
        d = self._driver()
        return d.ends_in() if d is not None and d.agent is not None and d.remaining_s() is not None else None

    def _left(self) -> float | None:
        """The time a row has on the block; None while that is not known."""
        ends = self._ends()
        return ends[1] if ends is not None else None

    def config_hash(self) -> str:
        return uec_hash(self.rt) if self.rt is not None else ""

    def facts(self) -> SliceFacts:
        d = self._driver()
        unread = frozenset(r.ref for r in self.cut.values() if r.over_at is not None and not r.done())
        if self.rt is None or d is None:
            return SliceFacts(watching=bool(unread), unread=unread)
        return SliceFacts(job=d.native, workers=d.workers(), left_s=self._left(),
                          seen_at=self.seen_at, watching=bool(unread), unread=unread)

    def measure(self, app: AppCtx, rt: ShapeRuntime | None = None) -> BlockMeasure | None:
        d = self._driver() if rt is None or rt is self.rt else None
        return block_terms.measure_of(app, rt or self.rt, d.measure if d is not None else None,
                                      d.workers() if d is not None else None)

    def shares_worker(self, rt: ShapeRuntime | None) -> bool:
        """Never: run_shell's command and a row are two sessions of the node program, side by side."""
        return False

    def frees_unknown(self, app: AppCtx) -> str:
        return "it frees once its node answers for it, or the scheduler says that the block's job is over."

    def _note_block(self, app: AppCtx, rt: ShapeRuntime, driver: NodeBlock) -> None:
        """What the node program said of the block, on the record: its job, the batch's, and its size, every batch's."""
        if driver.agent is None:
            return
        if self.seen_at is None:
            self.seen_at = sched_channel._now()
        size = driver.measure
        now = (str(driver.native), size is not None)
        if driver.native is None or self.noted == now:
            return
        try:
            led = ledger_session.ledger_of(app)
            led.add_block_seen(self.batch_id, driver.native)
            workers = driver.workers()
            if workers is not None:
                led.learn_workers(app.state.endpoint_id, uec_hash(rt), driver.native, workers, now=sched_channel._now())
            if size is not None:
                led.learn_measure(app.state.endpoint_id, uec_hash(rt), driver.native,
                                  dataclasses.replace(size, workers=workers).to_dict(), now=sched_channel._now())
        except LedgerError:   # the next pass writes it
            return
        self.noted = now

    def _see_end(self, app: AppCtx) -> None:
        """The scheduler's word that the session's block is over, acted on once: its config admits nothing more, its
        clock stops, and the batch owes the user's yes. A row still out on it is answered for by itself."""
        rt, driver = app.shapes.get("compute"), self._driver()
        if rt is None or rt is not self.rt or driver is None or not rt.spend_confirmed:
            return
        if (over := driver.gone()) is None:
            return
        live_work.retire_all(app, rt, over.why)   # first: a busy ledger raises, and the next pass does all of it again
        warmth._check_reaped(app, "compute", rt)
        self.owed = Pause(f"the block is gone (reaped): {rt.reap.why or over.why}")

    # ---- what may go out ----

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        if self.switching:
            return Wait(q.waiting)
        led = ledger_session.ledger_of(app)
        backlog = led.counts(q.id).get("backlog", 0)
        self._see_end(app)
        if self.owed is not None:   # with no row to send there is nothing to ask the user for, unless one comes back
            return self.owed if backlog else Wait(q.waiting)
        rt = app.shapes.get("compute")
        if rt is None or rt is not self.rt:
            return Pause("the compute block this batch ran on was released (stop_endpoint, a switch or a teardown)")
        if rt.reap.why:
            self.owed = Pause(f"the block is gone (reaped): {rt.reap.why}")
            return self.owed if backlog else Wait(q.waiting)
        if not rt.spend_confirmed:
            return Pause("the block's spend is no longer confirmed")
        if hold := warmth.held_block(rt):
            return Pause(hold)
        driver = self._driver()
        if driver is None:   # a yes given since chose the other kind
            return Pause("the session's block is now a Globus Compute one: resume the batch to run its rows there — "
                         f"run_batch(batch_id={self.batch_id!r}, confirm_spend=True)")
        if driver.releasing:   # a row sent now would end with the block's job
            return Wait("the session's block is being released (stop_endpoint): its rows wait until that is settled")
        if driver.stopping is not None:   # its node refuses them; `ready` asks the scheduler for its end
            return Wait("the session's block is ending: its rows wait until the scheduler says that its job is over")
        if self.confirmed_at != rt.confirmed_at:   # another block, on the same runtime
            self.confirmed_at, self.seen_at, self.noted, self.declines = rt.confirmed_at, None, None, 0
            q.busy_streak = 0
        self._note_block(app, rt, driver)
        if not backlog:
            return Wait(q.waiting)
        record: Record = {} if rec.get("uec_hash") == uec_hash(rt) else {"uec_hash": uec_hash(rt)}
        if (held := block_terms.env_gate(app, rec, record)) is not None:
            return held
        what, left = self._ends() or ("walltime", None)
        if (held := block_terms.time_gate(rec, record, left_s=left, job=driver.native, next_block=q.next_block,
                                          beside=True, until=what)) is not None:
            return held
        if rec.get("cores") is None:
            return Room(block_terms.capacity_for(driver.workers()), record=record)
        return block_terms.sized_room(
            rec, record, measure=self.measure(app), nodes=block_terms.nodes_of(rt), tasks=lambda: led.tasks(q.id),
            token=lambda: led.slot_token(app.state.endpoint_id, uec_hash(rt), now=sched_channel._now()))

    # ---- a row out, and what came back of it ----

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        rt, driver = self.rt, self._driver()
        assert rt is not None and driver is not None   # `room` answered for this block, under the same lock
        ref = rows[0]
        row = Row(ref, driver, f"{ref.batch_id}-{ref.idx}-{ref.attempt}-{secrets.token_hex(4)}",
                  ceiling=_task_ceiling_s(rt.user_endpoint_config))
        if not self._start(app, row, script, asked=False):
            raise RuntimeError("this server is closing")
        rt.batch_inflight += 1
        rt.block.rows += 1
        return Sent(key, rows, row, OnNode(rt, rt.block))

    def _start(self, app: AppCtx, row: Row, script: str, *, asked: bool) -> bool:
        return app.reconciler.start_or_none("batch-row", self._run_row(app, row, script, asked), key=row.task_id,
                                            context=sched_channel.detached_context()) is not None

    async def _run_row(self, app: AppCtx, row: Row, script: str, asked: bool) -> None:
        """One row from its first ask to its answer. `asked`: an earlier server may have sent it, so `script` is the
        stand-in."""
        try:
            await self._ask(app, row, script, asked)
        except asyncio.CancelledError:   # the row runs on, and a later server asks for it
            row.leave("this server is closing")
            raise
        except Exception as exc:  # noqa: BLE001 - whoever holds the batch asks for it again
            row.leave(f"{type(exc).__name__}: {exc}")
        finally:
            row.driver._turns.pop(row.key, None)

    async def _ask(self, app: AppCtx, row: Row, script: str, asked: bool) -> None:
        driver = row.driver
        if asked and await driver._word() is not None:   # nothing to ask: what it left says
            self._from_files(app, row)
            return
        if not asked and not await self._noted(app, row):
            row.leave("the ledger's row is another send's now")
            return
        fresh = script != STAND_IN
        wall = float(ledger_session.ledger_of(app).batch(row.ref.batch_id)["task_walltime_s"])
        while True:
            if row.stopped and not asked:
                row.answer(Answer(unstarted=[row.ref.idx]))
                return
            s = row.wire = driver.send(
                script, session=row.key, key=None, ceiling=row.ceiling, task_id=row.key, asked=asked,
                kept_as=f"chunks/{row.key}.out" if fresh else None,
                least_s=wall + row_engine.MARGIN_S if fresh else None, stand_in=STAND_IN)
            try:
                got = await asyncio.wrap_future(s)
            except CommandLost as exc:
                if s.asked:
                    self._from_files(app, row)
                else:
                    self._never(row, wall, str(exc))
                return
            except LedgerError:   # its node took it, and the ledger was busy: asked for again, by its name
                asked = True
                await asyncio.sleep(ASK_AGAIN_S)
                continue
            if counterpart_pool.NOT_TAKEN in got.stdout.split():
                row.answer(Answer(unstarted=[row.ref.idx]))
                return
            rep = row_engine.parse_result(got.stdout)
            # (a signal ended it: its block's end does that to every row on it, while its job is listed yet)
            if rep is None and (got.killed or not got.whole or (got.returncode >= 128 and await _cut(driver))):
                self._from_files(app, row)
                return
            self.declines = 0
            said = (got.returncode, got.stdout, got.stderr)
            row.answer(Answer(reports=[rep] if rep is not None else [], shell=said))
            return

    async def _noted(self, app: AppCtx, row: Row) -> bool:
        """The row's name on the ledger, before it goes. False: the ledger's row is not this send's any more."""
        ref = row.ref
        while True:
            try:
                led = ledger_session.ledger_of(app)
                t = led.task(ref.batch_id, ref.idx) or {}
                if int(t.get("attempt") or 0) != ref.attempt:
                    return False
                if t.get("task_id"):
                    return bool(t["task_id"] == row.task_id)
                return led.settle(ref.batch_id, ref.idx, ref.attempt, "in_flight", only_from=("in_flight",),
                                  task_id=row.task_id)
            except LedgerError:
                await asyncio.sleep(ASK_AGAIN_S)

    def _never(self, row: Row, wall: float, why: str) -> None:
        """The node was never given the row: back to the backlog. A live node that starts nothing, with time left and
        nobody stopping it, pauses the batch after a few: they would go round for as long as the block bills. One whose
        job is ending is not such a node (`room`)."""
        if (row.driver.gone() is None and row.driver.stopping is None and not row.stopped
                and row.driver.ends_in()[1] >= wall + row_engine.MARGIN_S):
            self.declines += 1
            if self.declines >= DECLINES:
                self.declines, self.owed = 0, Pause(f"the block's node starts no command: {why}")
        row.answer(Answer(unstarted=[row.ref.idx]))

    # ---- a row its node does not answer for: what it left ----

    def _from_files(self, app: AppCtx, row: Row) -> None:
        self.cut[row.task_id] = row
        if self.reading and not self.reading[0].done():
            return
        task = app.reconciler.start_or_none("batch-row-files", self._read_files(app), key=self.batch_id,
                                            context=sched_channel.detached_context())
        if task is None:
            row.leave("this server is closing")
        else:
            self.reading[:] = [task]

    async def _read_files(self, app: AppCtx) -> None:
        """The files of the rows in `cut`, read until each one is told or is nobody's here."""
        quiet = FILES_QUIET_S
        try:
            while True:
                for row in list(self.cut.values()):
                    if not row.done() and not self._still(app, row):
                        row.leave("its row is settled")
                before = self._told()
                by: dict[str, list[Row]] = {}
                for row in self.cut.values():
                    by.setdefault(row.driver.origin, []).append(row)
                for rows in by.values():
                    for i in range(0, len(rows), chunk_evidence.CHUNKS_A_READ):
                        try:
                            await self._read_some(app, rows[i:i + chunk_evidence.CHUNKS_A_READ])
                        except Exception:  # noqa: BLE001 - not read: again after the rest
                            pass
                left = self._told()
                if not left:
                    return
                quiet = FILES_QUIET_S if left < before else min(2 * quiet, FILES_QUIET_MAX_S)
                await asyncio.sleep(quiet)
        except asyncio.CancelledError:
            for row in self.cut.values():
                row.leave("this server is closing")
            raise

    def _told(self) -> int:
        """`cut` without the rows that have their answer: how many are left."""
        for tid in [t for t, r in self.cut.items() if r.done()]:
            del self.cut[tid]
        return len(self.cut)

    def _still(self, app: AppCtx, row: Row) -> bool:
        """The ledger still holds this send of the row (one it cannot be asked about may be)."""
        try:
            t = ledger_session.ledger_of(app).task(row.ref.batch_id, row.ref.idx)
        except LedgerError:
            return True
        return (t is not None and int(t.get("attempt") or 0) == row.ref.attempt and t.get("task_id") == row.task_id
                and t.get("state") in HOLDING)

    async def _read_some(self, app: AppCtx, rows: Sequence[Row]) -> None:
        """One read of what these rows of one block left. "Lost" needs the scheduler's word on the block's job first,
        END_SETTLE_S for its last files to arrive, and then the read."""
        driver = rows[0].driver
        if not driver._here():   # `recover` looks for them again, once the facility is connected
            for row in rows:
                row.leave("its facility is not connected now")
            return
        over, now = await driver._word(), time.monotonic()
        for row in rows:
            if over is not None and row.over_at is None:
                row.over_at = now
        sure = {r.key for r in rows if r.over_at is not None and now - r.over_at >= counterpart_pool.END_SETTLE_S}
        where = driver._dir(driver._row())
        results = str(ledger_session.ledger_of(app).batch(self.batch_id)["results_dir"])
        asks = [chunk_evidence.Ask(r.key, where, {r.ref: chunk_evidence.attempt_dir(results, r.ref)}) for r in rows]
        try:
            with driver._bound():
                found = await chunk_evidence.read(driver._app, asks)
        except node_job.NoAnswer:
            return
        for r in rows:
            if (files := found.get(r.key)) is None:
                continue
            got = chunk_evidence.account(r.key, (r.ref,), "", files, lambda _job: over is not None, sure=r.key in sure)
            if got is None:
                continue
            if got.error is not None and over is not None:
                got = dataclasses.replace(got, lost=True, error=f"{got.error} ({over.why})")
            r.answer(got)

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        on: OnNode = sent.note
        if not on.counted:
            return
        on.counted = False
        if on.block.rows > 0:
            on.block.rows -= 1
        if on.rt.batch_inflight > 0:
            on.rt.batch_inflight -= 1

    def let_go(self, app: AppCtx, q: Queue) -> None:
        """Another server holds the batch's lease now, and asks the node for these rows itself. One still running stays
        work on the block it went out on (`AppCtx.let_go_rows`), until it ends or the ledger's row for it is settled."""
        kept = [r for r in app.let_go_rows if not warmth._let_go_ended(app, r)]
        for sent in q.sent.values():
            if not sent.handle.done():
                row = sent.rows[0]
                kept.append(LetGoRow(block=sent.note.block, future=sent.handle, endpoint_id=app.state.endpoint_id,
                                     batch_id=row.batch_id, index=row.idx, attempt=row.attempt))
            self.dropped(app, sent)
        app.let_go_rows = kept

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        return result if isinstance(result, Answer) else Answer()

    def failure(self, exc: BaseException) -> Answer | None:
        """None: a row nobody here waits for (`RowLeft`) is no answer. The next pass asks for it by its name."""
        return None

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        for rep in answer.reports:
            if rep.job:
                ledger_session.ledger_of(app).add_block_seen(self.batch_id, rep.job)
        rt = app.shapes.get("compute")
        if answer.reports and sent is not None and warmth._on_live_block(rt, sent.note.block):
            rt.block.warm_confirmed_at = time.monotonic()

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        """Rows with no handle here, asked for by their names. The asking goes on between the passes (`found`): a pass
        waits a moment for it and takes what has come."""
        if app.state.endpoint_id is None:
            return None
        if not known:
            if groups:   # the batch ran on Globus Compute too: a row with no name may be one of its tasks
                return Recovered()
            # a row's name is on the ledger before the row goes: one that has none was never sent
            led = ledger_session.ledger_of(app)
            return Recovered(complete=True, answers={
                at: Answer(unstarted=[int(t["idx"])])
                for t in led.tasks(self.batch_id, states=("in_flight",))
                if not t.get("task_id") and (at := f"{t['idx']}.{t['attempt']}") not in q.sent})
        want = {tid: at for tid, at in known.items() if counterpart_driver.is_row_id(tid)}
        for tid in [t for t in self.found if t not in want]:
            self.found.pop(tid).leave("its row is settled")
        for tid, at in want.items():
            if tid not in self.found and (row := self._look_for(app, tid, at)) is not None:
                self.found[tid] = row
        end = time.monotonic() + RECOVER_WAIT_S
        while time.monotonic() < end and not all(r.done() for r in self.found.values()):
            await asyncio.sleep(0.05)
        out = Recovered()
        for tid, row in list(self.found.items()):
            if not row.done():
                out.pending = True
                continue
            del self.found[tid]
            if row.exception() is None:
                out.answers[want[tid]] = row.result()
        return out

    def _look_for(self, app: AppCtx, tid: str, at: str) -> Row | None:
        origin, _, key = tid.partition(":")
        if (driver := self._watch(app, origin)) is None:
            return None
        idx, attempt = at.split(".")
        row = Row(RowRef(self.batch_id, int(idx), int(attempt)), driver, key)
        return row if self._start(app, row, STAND_IN, asked=True) else None

    def _watch(self, app: AppCtx, origin: str) -> NodeBlock | None:
        """The block whose job was submitted for the ledger's row `origin`: the session's, or one only looked at."""
        d = self._driver()
        if d is not None and d.origin == origin:
            return d
        if origin not in self.watched:
            if (j := counterpart_driver.row_of(ledger_session.ledger_of(app), origin)) is None:
                return None
            self.watched[origin] = NodeBlock(app, str(j["id"]), {}, origin=origin)
            self.watched[origin].let_go()
        return self.watched[origin]

    async def look(self, app: AppCtx, q: Queue, rec: Record) -> AsyncIterator[Verdict]:
        """No verdicts: each row's own answer says what became of it (`_read_some`). The block's end is seen here."""
        self._see_end(app)
        none: tuple[Verdict, ...] = ()
        for v in none:
            yield v

    # ---- the block after this one ----

    async def next_block(self, app: AppCtx, q: Queue, rec: Record) -> NextBlock | None:
        """The next block, under the yes the user gave for it, once this one is too short for a row and nothing that
        this session sent runs on it. This one is then ended, once its node says that nothing runs there: all it would
        do is bill."""
        led = ledger_session.ledger_of(app)
        if not block_terms.next_block_due(q, rec, led.counts(q.id), self._left()) or self.ensure_up is None:
            return None
        async with app.lock:   # what this session has on the block is asked here: nothing is sent to it meanwhile
            rt, driver = app.shapes.get("compute"), self._driver()
            left = driver.remaining_s() if driver is not None else None
            if (rt is None or rt is not self.rt or driver is None or left is None
                    or led.batch(q.id)["state"] != "admitting"
                    or rt.inflight or rt.batch_inflight or warmth._live_task_handles(app, "compute")):
                return None   # what still runs on this one must come home first
            old = driver.native
            warmth._bank_warm_interval(rt, app)
            # until its end is confirmed it counts to the last minute of its walltime, a nearer deadline or not
            billed = resources.bill_bound_s(left)
            if billed > 0:
                cost.accrue(rt, app, cost.node_hours(billed, cost._block_nodes(rt, app)))
            cost.end_block(rt, app, "left")
            if driver.gone() is None:
                app.leaving.append(driver)
                counterpart_driver.watch_leaving(app)   # the call may be cut from here on
            warmth._drop_compute_shape_locked(app)
            self.rt = warmth._shape_runtime(app, "compute")
            q.next_block, q.busy_streak = False, 0   # the yes is spent: a call that is cut asks for a new one
            self.switching = True
        try:
            st = await self.ensure_up(app, True)   # it ends the one before too (`counterpart_driver.end_switched`)
        finally:
            self.switching = False
        if st.status not in ("up", "provisioning"):
            return NextBlock(st, old, pause=Pause(
                f"the next block could not be confirmed ({st.status}): {st.notice or ''}".strip()))
        self.rt = new = app.shapes.get("compute")
        return NextBlock(st, old, record={"uec_hash": uec_hash(new)} if new is not None else {})

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        """The block brought on while rows wait for it: submitted, then heard from, then asked how big it is. One that
        is ending is asked after until it is over."""
        rt, driver = self.rt, self._driver()
        if (self.owed is not None or self.switching or rt is None or driver is None
                or app.shapes.get("compute") is not rt or not rt.spend_confirmed or rec["state"] != "admitting"
                or time.monotonic() - self.last_ready < READY_EVERY_S):
            return None
        if (driver.agent is not None and driver.stopping is None
                and (rec.get("cores") is None or self.measure(app) is not None)):
            return None
        self.last_ready = time.monotonic()
        await warmth.advance(app, "compute", force=driver.agent is not None)   # off the lock: it asks the scheduler
        async with app.lock:
            if app.shapes.get("compute") is rt:
                await warmth._ensure_warm_runner(app, "compute")
        return None

    # ---- the end ----

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        """The rows' commands ended, never the block: by the batch's cancel marker, which each row's wrapper watches
        for. Written over the login shape, else by the block's node, in a session of its own."""
        for sent in q.sent.values():
            if isinstance(sent.handle, Row):
                sent.handle.stop()
        for row in self.found.values():
            row.stop()
        why = await counterpart_pool.mark_cancelled(app, results_dir)
        driver = self._driver()
        if why is None or driver is None or driver.agent is None or driver.gone() is not None:
            return why
        d = row_engine.quoted_dir(results_dir)
        s = driver.send(f"umask 077; mkdir -p {d} && : > {d}/{row_engine.CANCEL_MARKER} && echo HPCB_MARKED",
                        session=f"mark-{secrets.token_hex(4)}", key=None, ceiling=MARK_WAIT_S, least_s=0.0)
        budget = MARK_WAIT_S if deadline is None else max(0.0, min(MARK_WAIT_S, deadline - time.monotonic()))
        try:
            got = await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(s)), budget)
        except (TimeoutError, CommandLost, LedgerError):
            driver.cancel(s)
            return why
        finally:
            driver._turns.pop(s.session, None)
        return None if "HPCB_MARKED" in got.stdout else why

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        """The session's confirmed block, and those it let go of whose jobs are not over. `bill_until` is the latest
        each can bill to."""
        led, now, rt = ledger_session.ledger_of(app), sched_channel._now(), app.shapes.get("compute")
        d = rt.block.driver if rt is not None and rt.spend_confirmed else None
        mine = [(d, "stop_endpoint() releases it")] if isinstance(d, NodeBlock) and d.gone() is None else []
        before = [(d, "the block before: hpc-bridge ends it once its node says that nothing runs there; "
                      "stop_endpoint() ends it too") for d in app.leaving
                  if isinstance(d, NodeBlock) and (led.job(d.row) or {}).get("state") in JOB_LIVE]
        out: list[BlockLeft] = []
        for d, how in mine + before:
            left = d.remaining_s() if d.agent is not None else None
            until = None if left is None else now + left + resources.CHARGE_ALLOWANCE_S
            out.append(BlockLeft(job_id=d.native, bill_until=sched_channel.iso_utc(until), how_to_end=how))
        return out

    def passed(self, app: AppCtx, q: Queue) -> None:
        return None

    def close(self) -> None:
        for row in (*self.found.values(), *self.cut.values()):
            row.leave("this server is done with the batch")


# ---- a resume ----

async def _cut(driver: NodeBlock) -> bool:
    """Whether the end of its block may be what ended a row there: then its files and the scheduler's word say what
    became of it. A row waits for its node to say so longer than a command does: on that word it is lost, or failed."""
    while True:
        try:
            return await driver._ending() is not None
        except node_job.NoAnswer:
            if not driver._here():
                return True


def for_batch(bid: str, rt: ShapeRuntime | None, ensure_up: block_terms.EnsureUp | None,
              old: CounterpartSessionBlock | None = None) -> CounterpartSessionBlock:
    """The session's block `rt` for the batch `bid` (`backends.for_batch`). `old`: what ran it here before a resume,
    itself while it is on that same runtime; else the rows it still asks after go on."""
    if old is not None and rt is not None and old.rt is rt:
        old.ensure_up, old.owed, old.declines = ensure_up, None, 0
        return old
    block = CounterpartSessionBlock(bid, rt, ensure_up)
    if old is not None:   # the same objects: the read under way settles rows for both
        block.found, block.cut, block.watched, block.reading = old.found, old.cut, old.watched, old.reading
    return block


def parts(old: RowBackend | None) -> tuple[CounterpartSessionBlock | None, RowBackend | None]:
    """What ran a batch before, as the node program's part and Globus Compute's."""
    both = (old.now, old.before) if isinstance(old, Handover) else (old,)
    return (next((b for b in both if isinstance(b, CounterpartSessionBlock)), None),
            next((b for b in both if b is not None and not isinstance(b, CounterpartSessionBlock)), None))


@dataclass
class Handover(RowBackend):
    """A batch resumed on a block of the other kind with rows still out. `now` sizes and sends; `before` only settles
    what went out on its kind. One of the two is the node program's, and the other Globus Compute's."""

    name: ClassVar[str] = "handover"

    now: RowBackend
    before: RowBackend

    @property
    def node(self) -> CounterpartSessionBlock:
        got = parts(self)[0]
        assert got is not None
        return got

    @property
    def globus(self) -> RowBackend:
        got = parts(self)[1]
        assert got is not None
        return got

    def _of(self, sent: Sent) -> RowBackend:
        return self.node if isinstance(sent.note, OnNode) else self.globus

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        return self.now.room(app, q, rec)

    def config_hash(self) -> str:
        return self.now.config_hash()

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        return self.now.send(app, q, rows, script, key)

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        self._of(sent).dropped(app, sent)

    def let_go(self, app: AppCtx, q: Queue) -> None:
        self.node.let_go(app, q)   # reads only what a row of either kind has: its block, and whether it is counted

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        if sent is None:
            return (self.node if isinstance(result, Answer) else self.globus).read(app, q, sent, result)
        return self._of(sent).read(app, q, sent, result)

    def failure(self, exc: BaseException) -> Answer | None:
        return None if isinstance(exc, RowLeft) else self.globus.failure(exc)

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        if sent is not None:
            self._of(sent).learn(app, q, sent, answer)
        elif answer.refused is not None:   # only a task of Globus Compute's is refused by the block it reached
            self.globus.learn(app, q, sent, answer)
        else:   # of either kind, on a block before: it says nothing of the one the batch is on now
            self.node.learn(app, q, sent, answer)

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        """Each row is asked for where its name comes from. A row with no name can only be a task of Globus Compute's,
        looked for in the `groups`: the node program's have theirs before they go."""
        ours = {tid: at for tid, at in known.items() if counterpart_driver.is_row_id(tid)}
        theirs = {tid: at for tid, at in known.items() if tid not in ours}
        node = await self.node.recover(app, q, ours, (), recorded) if ours else None
        rest = await self.globus.recover(app, q, theirs, groups, recorded) if theirs or groups or not ours else None
        if not ours or rest is None:
            return rest or node
        node = node or Recovered()
        pending = node.pending or rest.pending
        return Recovered(answers={**node.answers, **rest.answers}, strays=node.strays + rest.strays,
                         failed=node.failed + rest.failed, pending=pending, complete=rest.complete and not pending)

    async def look(self, app: AppCtx, q: Queue, rec: Record) -> AsyncIterator[Verdict]:
        async for v in self.before.look(app, q, rec):
            yield v
        async for v in self.now.look(app, q, rec):
            yield v

    async def next_block(self, app: AppCtx, q: Queue, rec: Record) -> NextBlock | None:
        return await self.now.next_block(app, q, rec)

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        return await self.now.ready(app, q, rec)

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        """One marker ends the rows of both kinds: whichever way gets it written."""
        why = await self.node.stop_rows(app, q, results_dir, deadline)
        return None if why is None else await self.globus.stop_rows(app, q, results_dir, deadline)

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        out = self.now.blocks_left(app, q, rec)
        named = {b.job_id for b in out if b.job_id}
        return out + [b for b in self.before.blocks_left(app, q, rec) if not b.job_id or b.job_id not in named]

    def facts(self) -> SliceFacts:
        now, before = self.now.facts(), self.before.facts()
        return dataclasses.replace(now, groups=now.groups + before.groups, watching=now.watching or before.watching,
                                   unread=now.unread | before.unread)

    def measure(self, app: AppCtx, rt: ShapeRuntime | None = None) -> BlockMeasure | None:
        return self.now.measure(app, rt)

    def shares_worker(self, rt: ShapeRuntime | None) -> bool:
        return self.now.shares_worker(rt)

    def frees_unknown(self, app: AppCtx) -> str:
        return self.now.frees_unknown(app)

    def passed(self, app: AppCtx, q: Queue) -> None:
        self.now.passed(app, q)
        self.before.passed(app, q)

    def close(self) -> None:
        self.now.close()
        self.before.close()
