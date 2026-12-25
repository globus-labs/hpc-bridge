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
  run_batch(confirm_spend=True), the same floor). A block that ends, a reap or a stop pauses the batch: no block is
  asked for here.
- **A result is proof of life for the block it went out on, and for no other** (`warmth._same_block`): each task carries
  the wrong-block guard, and what it says is noted with the block it was sent to (`OnBlock`).
- **What became of a task with no answer** is not known here: the block is the endpoint's, and nothing asks the
  scheduler about its job. The service may still have the result (`recover`); else the queue presumes the row lost by
  the clock.

`stop_endpoint` ends the block, never this module.
"""
from __future__ import annotations

import asyncio
import copy
import dataclasses
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar

from . import (
    block_terms,
    globus_tasks,
    ledger_session,
    live_work,
    resources,
    row_engine,
    runner,
    session_shell,
    warmth,
)
from . import sizing as sz
from .config import _task_ceiling_s
from .context import (
    AppCtx,
    Block,
    LetGoRow,
    ShapeRuntime,
    facility_caps,
    facility_uep,
)
from .ledger import LedgerError
from .models import BlockLeft
from .pool_backend import (
    Answer,
    Pause,
    Queue,
    Record,
    Recovered,
    Room,
    RowBackend,
    RowRef,
    Sent,
    SliceFacts,
    Wait,
    uec_hash,
)

MARKER_WAIT_S = 30.0                   # how long a MEP cancel waits for its marker task to answer
MARKER_MIN_REMAINING_S = 60.0          # a MEP block with less walltime left gets no marker task (it may be ending)


def _now() -> float:
    return time.time()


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
    consumes (S1). A COPY of the config: the shape's own changes with the next confirmation."""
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
    counted: bool = True   # among the shape's and the block's tasks out, until `dropped` says it is out no more


@dataclass
class SessionBlock(RowBackend):
    """The session's compute block, for one batch (`RowBackend`)."""

    name: ClassVar[str] = "session_block"
    own_jobs: ClassVar[bool] = False

    batch_id: str
    rt: ShapeRuntime | None
    ensure_up: block_terms.EnsureUp | None = None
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
    last_warm: float = 0.0
    # the jobs of blocks the facility started for a task of ours that reached one after the confirmed block went (the
    # wrong-block guard's word): no shape holds them, and each can still bill
    relaunched: list[str] = field(default_factory=list)
    marker_future: Any = None          # a MEP abort's marker task, while it is out: never a second one
    marker_written: bool = False       # …and once it wrote the marker, none again

    # ---- what is known of the block ----

    def remaining(self) -> float | None:
        return None if self.block_end_at is None else self.block_end_at - _now()

    def _workers(self) -> int | None:
        """The block's workers, as far as it is known."""
        return self.workers_seen or (block_terms.workers_of(self.rt) if self.rt is not None else None)

    def config_hash(self) -> str:
        return uec_hash(self.rt) if self.rt is not None else ""

    def facts(self) -> SliceFacts:
        groups = (getattr(r, "task_group_id", None) for r in (self.runner, *self.old_runners) if r is not None)
        return SliceFacts(job=self.block_job, workers=self._workers(), left_s=self.remaining(),
                          seen_at=self.block_seen_at, groups=tuple(str(g) for g in groups if g))

    def measure(self, app: AppCtx, rt: ShapeRuntime | None = None) -> sz.BlockMeasure | None:
        return block_terms.measure_of(app, rt or self.rt, self.block_measure, self.workers_seen)

    def shares_worker(self, rt: ShapeRuntime | None) -> bool:
        """Whether an interactive command on `rt` waits behind a task of this batch: the block has one worker."""
        return rt is not None and self.rt is rt and (self.workers_seen or block_terms.workers_of(rt) or 1) <= 1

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
        """The batch's runner for the block the shape is confirmed for NOW: a new one when the shape's config changed
        (tasks sent with the old config would go to the user endpoint of the block before, live 2026-10-31). The old
        one is kept until its tasks out have settled."""
        h = uec_hash(rt)
        if self.runner is None or self.runner_hash != h:
            if self.runner is not None:
                self.old_runners.append(self.runner)
            self.runner, self.runner_hash = _batch_runner(app, rt), h
        return self.runner

    def frees_unknown(self, app: AppCtx) -> str:
        # nothing here can tell when it no longer can run
        return "it frees only when its result arrives; until then the window stays smaller by that row."

    def passed(self, app: AppCtx, q: Queue) -> None:
        """Earlier configs' runners are closed once nothing is out."""
        if not q.sent:
            globus_tasks.close_all(self.old_runners)

    # ---- what may go out now ----

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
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
        if rt.block.driver is not None:   # a yes given since chose the other kind: this one's rows go to the endpoint
            return Pause("the session's block is now one that hpc-bridge's own node program runs: resume the batch to "
                         f"run its rows there — run_batch(batch_id={rec['id']!r}, confirm_spend=True)")
        self._runner_for_block(app, rt)
        self._sync_block(app, q, rt)
        if self.block_end_at is None:
            self._note_block(app, rt)
        led = ledger_session.ledger_of(app)
        if not led.counts(q.id).get("backlog", 0):
            return Wait(q.waiting)   # nothing left to admit: the gate has nothing to hold back, and asks for no block
        record: Record = {}
        if (held := block_terms.env_gate(app, rec, record)) is not None:
            return held
        if (held := block_terms.time_gate(rec, record, left_s=self.remaining(), job=self.block_job,
                                          next_block=q.next_block, beside=False)) is not None:
            return held
        if rec.get("cores") is None:
            return Room(block_terms.capacity_for(self._workers()), record=record)
        return block_terms.sized_room(
            rec, record, measure=self.measure(app), nodes=block_terms.nodes_of(rt), tasks=lambda: led.tasks(q.id),
            token=lambda: led.slot_token(app.state.endpoint_id, uec_hash(rt), now=_now()))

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
        return Sent(key, rows, fut, OnBlock(rt, rt.block, guard))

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
        answer = Answer(refused="refused on a replacement block", refusal_job=wrong.job, shell=shell)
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
        answer.refusal_why = why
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
            self._learn_refusal(app, answer.refusal_job, answer.refusal_why)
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

    def _learn_refusal(self, app: AppCtx, job: str | None, why: str | None) -> None:
        """What a task's refusal to run on another block (its `job`) says of the confirmed one (`why` it is gone), once
        its row is settled: marking the block retires its config in the ledger, which raises while the ledger is busy.
        The next pass reads the answer again then."""
        if job and job not in self.relaunched and job != self.block_job:
            ledger_session.ledger_of(app).add_block_seen(self.batch_id, job)
            self.relaunched.append(job)
        if why is None:
            return
        live_work.retire_all(app, self.rt, why)   # first: the block marked gone, `read` would not know it again
        rt = app.shapes.get("compute")
        if rt is not None and rt is self.rt and rt.reap.why is None:
            warmth._mark_reaped(app, rt, why, warmth._release_bound(app, "compute", rt), kicked=True)

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        if not known and not groups:   # its server died before the service named a group: nowhere to look
            return Recovered()
        client = globus_tasks.lookup_client(app, self.runner)
        if client is None:
            return None
        return await globus_tasks.recover(client, f"batch {self.batch_id}", q, known, groups, recorded,
                                          read=lambda result: self.read(app, q, None, result),
                                          names_its_rows=lambda answer: bool(answer.reports))

    # ---- a block still starting ----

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
        if (self.workers_seen or block_terms.workers_of(rt) or 1) <= 1:
            return ("the block has one worker, which the batch's task holds: a marker task would wait behind the very "
                    "row it is meant to end")
        return None

    # ---- what can still bill, and the end ----

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        """The session's confirmed block; the ones a stop, detach, reconnect or switch left draining on this endpoint
        (`app.left_blocks`); and a block the facility started for a task of ours after the confirmed one went. Each
        `bill_until` is the latest it can bill to: its end and the charge allowance (`_bill_end`; a left block's `until`
        carries it already, warmth._bill_end)."""
        out: list[BlockLeft] = []
        named: set[str] = set()
        rt = app.shapes.get("compute")
        if rt is not None and rt.spend_confirmed:
            job = rt.block.job or self.block_job
            how = ("the facility idle-releases it once no work is sent (nothing here can cancel it); the user's own "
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
        for job in self.relaunched:
            if job not in named:
                out.append(BlockLeft(job_id=job, how_to_end=(
                    "the facility started it for a task of ours that reached it after the confirmed block went; it "
                    f"idle-releases once no work is sent; the user's own scancel {job} ends it now")))
                named.add(job)
        return out

    def close(self) -> None:
        globus_tasks.close_all(self.old_runners)
        if self.runner is not None:
            self.runner.close()


def for_batch(app: AppCtx, bid: str, rt: ShapeRuntime | None, ensure_up: block_terms.EnsureUp | None,
              old: RowBackend | None = None) -> SessionBlock:
    """The session's block `rt` for the batch `bid` (`backends.for_batch`). `old`: what ran it here before a resume —
    itself while it is on that same block; else what it knew of the blocks before `rt` goes on (their runners, whose
    tasks may still answer; the ones that can still bill)."""
    if rt is not None and isinstance(old, SessionBlock) and old.rt is rt:
        old.ensure_up = ensure_up
        block = old
    else:
        block = (SessionBlock(bid, None) if rt is None else
                 SessionBlock(bid, rt, ensure_up, runner=_batch_runner(app, rt), runner_hash=uec_hash(rt)))
        if isinstance(old, SessionBlock):
            block.old_runners = old.old_runners + ([old.runner] if old.runner is not None else [])
            block.relaunched = old.relaunched
    if rt is not None and block.block_end_at is None:   # never over a result's word: a check can be older than that
        block._note_block(app, rt)
    return block
