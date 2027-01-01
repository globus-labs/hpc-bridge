"""A campaign's pool whose blocks are scheduler jobs of hpc-bridge's own (vault `Modules/counterpart_pool.md`).

Each block is one node job (`hpc_bridge.node_job`): submitted over the login shape, reserved in the ledger first, and
run by the node program, which takes commands over the Academy exchange. A chunk of the campaign's rows is one such
command. No user endpoint and no parsl is part of it, so a block's submit, its charge and its end are the scheduler's
own, and the campaign lives on when the endpoint it was opened on is torn down.

How it works:

- **From none to `max_blocks` and back.** `ready` submits a block, one at a time, while the rows that wait need more
  slots than the blocks up and on their way have. A block ends itself once it has run nothing for its idle time, but
  not before it is as old as its queue's minimum charge: that time is paid already, and rows may still come.
- **A chunk goes to a block that has the time for it.** `room` counts the free slots of the blocks that are up, and
  leaves out one with less walltime than a chunk may take, or one that said it is ending. On the node the chunk takes
  one of the block's slots, and that slot's share of its CPUs and GPUs (chunk_slots.sh).
- **What is out is known from the ledger.** A chunk's id there names its block, and is on the record before the chunk
  is first handed over: a row without one was never sent. After a restart the block is asked under the chunk's own
  name, which a node that has it answers with the ticket it gave.
- **A missing answer proves nothing.** While the scheduler still has the block, its chunks are asked for again. Once it
  says the job is over, the rows' files on the shared disk decide (`hpc_bridge.chunk_evidence`), by a look that began
  after that word. A look that fails decides nothing: the rows keep their state until one succeeds.
- **Three blocks in a row that came to nothing are the last.** A block worked once its node took a chunk; one that
  ended without that, though rows waited for it, came to nothing, and its row says why. After three no more are
  submitted: those up or queued have their turn, and the campaign pauses once none is left. A refusal beside another
  block does not count, since the queue may take no more at once; nor does a submit it never answered.
- **No wait holds up a pass.** What needs the network runs beside the queue's pass, one task per thing to do; a pass
  waits for them a few seconds and goes on. Each is bound to the endpoint of that moment: none stands one up.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import math
import sys
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, ClassVar, cast

from . import (
    chunk_evidence,
    earlier,
    exchange,
    governance,
    login_gate,
    node_job,
    pool_terms,
    resources,
    row_engine,
    sched_channel,
    sched_jobs,
    stewards,
    terms,
)
from .context import AppCtx, facility_key, facility_meta, facility_ssh, sched_of, serves
from .ledger import (
    JOB_ENDED,
    JOB_LIVE,
    CampaignNotOpen,
    EnvelopeClosed,
    EnvelopeExhausted,
    EnvelopeLimit,
    Ledger,
    LedgerError,
    RetiredConfig,
)
from .ledger_session import ledger_of
from .models import BlockLeft, CancelResult, EndpointStatus
from .notices.block import _never_starts_notice
from .pool_backend import (
    Answer,
    Ended,
    Listing,
    OpenPool,
    Pause,
    PoolBackend,
    PoolBusy,
    PoolPlan,
    PoolRefusal,
    PoolSpec,
    Queue,
    Record,
    Recovered,
    Room,
    RowRef,
    Sent,
    Wait,
)

WAIT_S = 5.0                # what a pass waits for the work beside it
CHUNKS_AT_ONCE = 16         # chunks handed to one block, or read back from it, at the same time
SILENT_S = 60.0             # a block that has not answered for this long: its chunks' files are read instead
FILES_EVERY_S = 10.0        # between two reads of the same chunk's files
END_SETTLE_S = 60.0         # after a chunk is over: until then a file that is not there may still be on its way (NFS)
ABORT_READ_S = 600.0        # an abort waits this long for the results of blocks that are gone, then does without
LAST_READ_S = 65.0          # ...after one last read: longer than the login node is given for it (chunk_evidence.read)
HEAR_EVERY_S = 2.5          # between two reads of a starting block's mailbox
HEAR_SLOWLY_S = 30.0        # ...once it has waited QUEUED_LONG_S in the queue
QUEUED_LONG_S = 600.0
QUIET_START_S = 60.0        # a block that runs this long and has not said so: its directory is read
LOOK_EVERY_S = 10.0         # ...no more often than this, on the login node; nor what an ended block left
METER_S = 30.0              # between two readings of the scheduler, with a block running
METER_QUEUED_S = 60.0       # ...and with none running
REST_S = 60.0               # after a submit that did not go, or a block that came to nothing
FULL_S = 600.0              # after one the scheduler refused beside another: the queue may take no more at once
START_S = 180.0             # what a block's program may take to come up: the smallest walltime leaves room for it
BREAK_AFTER = 3             # blocks in a row that came to nothing: no more are submitted
DEADLINE_SLACK_S = 120.0    # a block's walltime ends this long before the campaign's deadline
SLOT_WAIT_S = 20            # how long a chunk waits on its node for a slot to come free
NOT_TAKEN = "HPCB_NOT_TAKEN"
SLOTS_FILE = "chunk_slots.sh"
STATUS_FILE = "/proc/self/status"
TOPOLOGY_DIR = "/sys/devices/system/cpu"
DEV_DIR = "/dev"
UNREACHED = "its program most likely could not reach the Academy exchange from its node"
NOT_BOUND = "no endpoint of its facility is bound here"
NOT_SENT = "the last one could not be submitted"

_NEVER = float("-inf")


class _Handle(concurrent.futures.Future[Answer]):
    """A chunk out, as the queue holds it. `task_id`: the block it went to and its key, known as it is sent."""

    def __init__(self, task_id: str) -> None:
        super().__init__()
        self.task_id = task_id


@dataclass(eq=False)
class _Chunk:
    """One chunk on its block. `script` None: another server sent it, or this one is done with the queue. `asked`: it
    may be on its node; False: certainly not. `ticket`: its node's name for it. `over_at`: since when it is known to
    run no more; `outlived`: its node said so itself. `read_at`: the last try to read its files; `unread`: why that did
    not tell all of its rows. `rest_until`: it is not handed over again before."""

    key: str
    job: str
    rows: tuple[RowRef, ...]
    handle: _Handle
    script: str | None = None
    asked: bool = False
    noted: bool = False
    ticket: str | None = None
    text: str = ""
    over_at: float | None = None
    outlived: bool = False
    read_at: float = _NEVER
    unread: str | None = None
    rest_until: float = _NEVER


def _why(exc: BaseException) -> str:
    return stewards._why(exc)


async def mark_cancelled(app: AppCtx, results_dir: str) -> str | None:
    """The CANCELLED marker written in a batch's directory over the login shape: every running wrapper watches for it
    and ends its command. Why it was not written, or None."""
    if not sched_jobs.reachable(app):
        return "no login shape is bound here"
    d = row_engine.quoted_dir(results_dir)
    try:
        with sched_channel.bound_call(app):
            await sched_channel._login(app, f"umask 077; mkdir -p {d} && : > {d}/{row_engine.CANCEL_MARKER}")
    except Exception as exc:  # noqa: BLE001 - its rows run to their own end then: the queue's answer says so
        return _why(exc)
    return None


class CounterpartPoolBackend(PoolBackend):
    """The pool of node jobs. What it knows here is lost with the process and found again: what is out from the ledger,
    the rest by asking."""

    name: ClassVar[str] = "counterpart"
    starter: ClassVar[str] = "blocks"
    own_jobs: ClassVar[bool] = True
    SEND_GRACE_S: ClassVar[float] = 0.0

    def __init__(self, rec: Record | None = None) -> None:
        self.rec = rec
        self.out: dict[str, _Chunk] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self.closed = False
        self.near: set[str] = set()          # blocks that take no more: they said they are ending
        self.silent: dict[str, float] = {}   # block -> since when it has not answered
        self.declines: dict[str, int] = {}   # block -> commands in a row it would not start
        self.said_no: dict[str, str] = {}    # ...and what it said to the last
        self.withdrawn: set[str] = set()     # blocks whose cancel was asked for in case they had not started
        self.boxes: dict[str, str] = {}      # block -> its mailbox, to end once the block is gone
        self.at: dict[str, float] = {}       # what is done at a pace -> when it was last done
        self.resting: str | None = None      # why no block is submitted before `rest_until`: what the last one came to
        self.rest_until = _NEVER
        self.full: str | None = None         # why the scheduler refused one more block beside another
        self.stuck: str | None = None        # why no block can be submitted at all, for the user
        self.signed_out: str | None = None   # the exchange refuses this server
        self.idle_since: float | None = None
        self.per_chunk = 1                   # rows in the last chunk sent

    # ---- work beside the pass ----------------------------------------------------------------------------------------

    def _beside(self, app: AppCtx, name: str, work: Callable[[], Awaitable[None]]) -> asyncio.Task[None] | None:
        """`work` as a task of its own, unless the last one of this name still runs. The caller's locks are not its.
        Its use of the login node goes to the endpoint bound now or nowhere: with none bound, or another by then, it is
        refused, and never stands one up. None where nothing can be started any more: the server is closing."""
        going = self.tasks.get(name)
        if going is not None and not going.done():
            return going
        facility, endpoint, called = app.facility, app.state.endpoint_id or "", facility_key(app)

        async def run() -> None:
            try:
                with sched_channel.bound_call(app, facility=facility, endpoint=endpoint, name=called, given=True):
                    await work()
            except Exception as exc:  # noqa: BLE001 - the next pass does it again
                print(f"hpc-bridge: a campaign's {name}: {_why(exc)}", file=sys.stderr)

        task = app.reconciler.start_or_none("campaign's", run(), key=name, context=sched_channel.detached_context())
        if task is not None:
            self.tasks[name] = task
            task.add_done_callback(lambda t: self.tasks.pop(name, None) if self.tasks.get(name) is t else None)
        return task

    @staticmethod
    async def _join(tasks: Iterable[asyncio.Task[None] | None], timeout_s: float | None) -> None:
        """Wait for them, at most so long (None: until all have ended). They go on after it."""
        if going := [t for t in tasks if t is not None]:
            await asyncio.wait(going, timeout=timeout_s)

    def _due(self, what: str, every_s: float) -> bool:
        """Is it time again? If so it counts as done now."""
        now = time.monotonic()
        if now - self.at.get(what, _NEVER) < every_s:
            return False
        self.at[what] = now
        return True

    # ---- what is out -------------------------------------------------------------------------------------------------

    def _not_here(self, led: Ledger, cid: str) -> dict[str, list[Record]]:
        """The rows on the record as out whose chunk this process holds nothing of, by chunk."""
        found: dict[str, list[Record]] = {}
        for t in led.campaign_holding(cid):
            if t.get("chunk") and t["chunk"] not in self.out:
                found.setdefault(str(t["chunk"]), []).append(t)
        return found

    def _adopt(self, led: Ledger, cid: str) -> None:
        """The chunks a server before this one sent: those with an id on the record, on whichever of their rows."""
        for key, rows in self._not_here(led, cid).items():
            ids = [str(t["task_id"]) for t in rows if t.get("task_id")]
            if ids:
                self.out[key] = _Chunk(key, ids[0].partition(":")[0], tuple(_ref(t) for t in rows), _Handle(ids[0]),
                                       asked=True, noted=len(ids) == len(rows))

    def _waiting(self, job: str | None = None) -> list[_Chunk]:
        """The chunks out with no answer yet (on block `job`)."""
        return [c for c in self.out.values() if not c.handle.done() and (job is None or c.job == job)]

    def _answer(self, c: _Chunk, answer: Answer) -> None:
        if not c.handle.done():
            c.handle.set_result(answer)
        if not self._waiting(c.job):
            self.silent.pop(c.job, None)   # nothing is asked of it now, so nothing would say that it answers again

    def _never_ran(self, c: _Chunk) -> None:
        self._answer(c, Answer(key=c.key, unstarted=[r.idx for r in c.rows]))

    # ---- admission ---------------------------------------------------------------------------------------------------

    def _open_blocks(self, led: Ledger, rec: Record) -> list[tuple[Record, int]]:
        """The blocks that can take a chunk now, each with its free slots."""
        out: list[tuple[Record, int]] = []
        for row in led.campaign_blocks(str(rec["id"]), states=JOB_LIVE):
            jid = str(row["id"])
            if (not row.get("lead_agent") or row.get("cancel_requested") or jid in self.near or jid in self.silent
                    or self.declines.get(jid, 0) >= BREAK_AFTER or row.get("came_to_nothing")
                    or not _has_time(rec, row)):
                continue
            out.append((row, max(0, _workers(rec) - len(self._waiting(jid)))))
        return out

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        led = ledger_of(app)
        self._adopt(led, str(rec["id"]))
        if self.signed_out is not None:
            return Wait(self._signed_out_words())
        up = self._open_blocks(led, rec)
        if not up:
            return Wait(self._why_none_up(app, led, rec))
        return Room(window=led.chunks_out(str(rec["id"])) + sum(free for _row, free in up), check_left=False)

    def _why_none_up(self, app: AppCtx, led: Ledger, rec: Record) -> str:
        live = led.campaign_blocks(str(rec["id"]), states=JOB_LIVE)
        coming = [r for r in live if not r.get("lead_agent") and not r.get("came_to_nothing")]
        if coming:
            said = ", ".join(str(r.get("native_id") or r["id"]) for r in coming)
            return f"no block of the campaign has started yet ({said} asked for)"
        if live:
            return "the campaign's blocks have too little walltime left for another chunk, or do not answer"
        if not sched_jobs.reachable(app):
            return f"{NOT_BOUND}, so no block can be submitted"
        if self.resting is not None and time.monotonic() < self.rest_until:
            return f"no block is up, and {self.resting}"
        if unknown := self._streak(led, rec)[1]:
            said = ", ".join(str(r.get("native_id") or r["id"]) for r in unknown)
            return f"no block is up, and what became of the last ({said}) is not known yet"
        return pool_terms.NO_BLOCK_YET

    def _signed_out_words(self) -> str:
        return (f"The exchange that carries the rows to their blocks refuses this server ({self.signed_out}). What "
                f"runs goes on, and its results are read from the facility's disk. To send more: {login_gate.SIGN_IN}")

    def config_hash(self) -> str:
        assert self.rec is not None
        return str(self.rec["uec_hash"])

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        led = ledger_of(app)
        rec = led.campaign(q.id)
        up = [] if rec is None or self.closed else [b for b in self._open_blocks(led, rec) if b[1] > 0]
        if not up:
            raise RuntimeError("no block of the campaign has a free slot")
        row, _free = max(up, key=lambda b: b[1])
        jid = str(row["id"])
        handle = _Handle(f"{jid}:{key}")
        c = self.out[key] = _Chunk(key, jid, tuple(rows), handle, script=script)
        self.per_chunk = max(1, len(rows))
        self.idle_since = None
        try:
            asyncio.get_running_loop()
        except RuntimeError:   # no loop here: the next pass hands it over
            pass
        else:
            self._beside(app, f"chunk {key}", lambda: self._hand_over(app, c))
        return Sent(key, tuple(rows), handle)

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        self.out.pop(sent.key, None)

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        return cast(Answer, result)

    def failure(self, exc: BaseException) -> Answer | None:
        return None

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        return

    # ---- a chunk and its block ---------------------------------------------------------------------------------------

    def _on_record(self, led: Ledger, c: _Chunk) -> bool:
        """Is the chunk's id on the record of each of its rows? Written where it is not: a server that takes over must
        find every chunk that may have reached a node."""
        if not c.noted:
            rows = {_ref(t): t for t in led.chunk_rows(c.key)}
            if any(r not in rows for r in c.rows):
                return False
            led.set_task_ids([r for r in c.rows if rows[r].get("task_id") != c.handle.task_id], c.handle.task_id)
            c.noted = True
        return True

    def _command(self, led: Ledger, rec: Record, script: str) -> str:
        """The chunk's script with its slot taken before it."""
        said = pool_terms.terms_of(rec)
        slots = slot_script(workers=_workers(rec), gpus=(said.gpus_per_node if said is not None else 0) or 0,
                            token=led.slot_token(rec.get("endpoint_id"), str(rec["uec_hash"])))
        return f"{slots}\n{script}"

    async def _hand_over(self, app: AppCtx, c: _Chunk) -> None:
        """The chunk asked of its block, by its key: a node that has it already answers the same ticket. One that is not
        to start any more, its script being gone or its block's time too short by now, is asked for with a stand-in: a
        node that never had it runs the stand-in, and can never run the chunk after it."""
        led = ledger_of(app)
        row = led.job(c.job)
        if c.handle.done() or c.ticket is not None or self.out.get(c.key) is not c or time.monotonic() < c.rest_until:
            return
        if row is None or row["state"] in JOB_ENDED or not row.get("lead_agent"):
            return
        rec = led.campaign_of_block(row) if self.rec is None else led.campaign(str(self.rec["id"]))
        if rec is None or rec["state"] == "aborting" or not self._on_record(led, c):
            return
        if not _has_time(rec, row):   # it had when the chunk was admitted: this machine slept, or no call got through
            if not c.asked:
                self._never_ran(c)
                return
            c.script = None
        first, c.asked = not c.asked, True
        if row.get("offered_at") is None:
            led.update_job(c.job, offered_at=pool_terms._now())
        command, result = f"echo {NOT_TAKEN}", None
        if c.script is not None:
            command, result = self._command(led, rec, c.script), f"chunks/{c.key}.out"
        try:
            said = await node_job.run(app, str(row["lead_agent"]), command, job_id=c.job, session=c.key,
                                      request=c.key, result=result)
        except (node_job.NoAnswer, node_job.MailboxGone) as exc:
            if isinstance(exc, node_job.MailboxGone):
                self._not_offered(led, c.job)
            self._no_answer(c.job, exc)
            return
        self._answers(led, c.job)
        if isinstance(said, node_job.Taken):
            c.ticket, c.script = said.ticket, None
            self.declines.pop(c.job, None)
            self._worked(led, c.job)
        elif said.reason == "busy" and said.ticket is not None:   # a chunk's session has one command: the chunk itself
            c.ticket, c.script = said.ticket, None
            self._worked(led, c.job)
        elif said.reason == "stopping":
            self._not_offered(led, c.job)
            self._ending(c.job)
            if first and not said.maybe_ran:
                self._never_ran(c)
        elif said.reason in ("busy", "not_staged") or not first or said.maybe_ran:
            c.asked = not first or said.maybe_ran   # it did not get there, or what became of it is not known: again
            c.rest_until = time.monotonic() + FILES_EVERY_S
        else:   # the block starts no command of ours
            self.said_no[c.job] = said.why
            self.declines[c.job] = self.declines.get(c.job, 0) + 1
            if self.declines[c.job] >= BREAK_AFTER and (led.job(c.job) or {}).get("took_at") is None:
                self._came_to(led, c.job, f"{_block_name(row)} starts no command: {said.why}")
            self._never_ran(c)

    def _answers(self, led: Ledger, jid: str) -> None:
        self.silent.pop(jid, None)
        self.signed_out = None
        self._heard(led, jid)

    def _ending(self, jid: str) -> None:
        """The block said it is stopping: it gets no more, and the scheduler is asked soon."""
        if jid not in self.near:
            self.near.add(jid)
            self.at.pop("meter", None)

    def _no_answer(self, jid: str, exc: Exception) -> None:
        self.silent.setdefault(jid, time.monotonic())
        self._signed_out(exc)
        if isinstance(exc, node_job.MailboxGone):
            self._ending(jid)

    def _signed_out(self, exc: BaseException) -> None:
        cause: BaseException | None = exc
        while cause is not None:
            if isinstance(cause, exchange.NoExchangeToken | exchange.LoginRefused):
                self.signed_out = "it holds no sign-in for it"
                return
            cause = cause.__cause__

    async def _round(self, app: AppCtx, rec: Record, jid: str) -> None:
        """One look at a block and its chunks: what is not on it yet is handed over, and what is done is brought in."""
        led = ledger_of(app)
        row, now = led.job(jid), time.monotonic()
        mine = self._waiting(jid)
        if row is None or row["state"] in JOB_ENDED:
            for c in mine:
                if not c.asked:
                    self._never_ran(c)
                elif c.over_at is None:
                    c.over_at = now
            await self._read_files(app, rec, self._waiting(jid))
            return
        if rec["state"] == "aborting" or not row.get("lead_agent"):
            return
        new = [c for c in mine if c.ticket is None][:CHUNKS_AT_ONCE]
        if new:
            await self._join([self._beside(app, f"chunk {c.key}", lambda c=c: self._hand_over(app, c))  # type: ignore[misc]
                              for c in new], None)
        there = [c for c in self._waiting(jid) if c.ticket is not None and c.over_at is None]
        if there:
            await self._ask(app, led, rec, row, there)
        since = self.silent.get(jid)
        quiet = since is not None and time.monotonic() - since >= SILENT_S
        await self._read_files(app, rec, [c for c in self._waiting(jid)
                                          if c.over_at is not None or (quiet and c.asked)])

    async def _ask(self, app: AppCtx, led: Ledger, rec: Record, row: Record, there: list[_Chunk]) -> None:
        """Which of these chunks still run, by one question to their node; the output of the others."""
        jid, agent = str(row["id"]), str(row["lead_agent"])
        try:
            st = await node_job.status(app, agent)
            self._answers(led, jid)
            if isinstance(st, node_job.Declined):
                return
            if st.ending is not None:
                self._ending(jid)
            over = [c for c in there if c.ticket not in st.sessions.get(c.key, ())][:CHUNKS_AT_ONCE]
            got = await asyncio.gather(*(node_job.poll(app, agent, str(c.ticket)) for c in over),
                                       return_exceptions=True)
        except (node_job.NoAnswer, node_job.MailboxGone) as exc:
            self._no_answer(jid, exc)
            return
        for c, said in zip(over, got, strict=True):
            if isinstance(said, (node_job.NoAnswer, node_job.MailboxGone)):
                self._no_answer(jid, said)
            elif isinstance(said, BaseException):
                raise said
            elif isinstance(said, node_job.Declined):   # its node has forgotten it: its files say what it did
                self._over_there(c)
            elif said.state != "running":
                self._bring_in(led, rec, c, said.stdout)

    def _bring_in(self, led: Ledger, rec: Record, c: _Chunk, text: str) -> None:
        """The output of a chunk that is over. Cut short, or with a row missing, its files have the rest."""
        c.text = text
        if NOT_TAKEN in text.split():
            self._never_ran(c)
            return
        answer = chunk_evidence.account(c.key, c.rows, text, None, self._is_over(led, rec, c.job))
        if answer is not None:
            self._answer(c, answer)
        else:
            self._over_there(c)

    def _over_there(self, c: _Chunk) -> None:
        """Its node says that it runs no more, and not all of its rows are told. A block that is ending cut it off; one
        that goes on outlived it."""
        c.over_at, c.outlived = time.monotonic(), c.job not in self.near

    def _is_over(self, led: Ledger, rec: Record, jid: str) -> Callable[[str], bool]:
        """Does this scheduler job run no more, as far as a chunk of block `jid` that is over itself goes?"""
        rows = led.campaign_blocks(str(rec["id"]))

        def over(native: str) -> bool:
            return not any(chunk_evidence.same_job(native, r.get("native_id")) and r["id"] != jid
                           and r["state"] in JOB_LIVE for r in rows)
        return over

    async def _read_files(self, app: AppCtx, rec: Record, chunks: Sequence[_Chunk]) -> None:
        """What these chunks left on the shared disk. One that may still run is answered only when every row of it is
        done; so is one that ended a moment ago, whose last files may not be seen here yet."""
        led, now = ledger_of(app), time.monotonic()
        due = [c for c in chunks if now - c.read_at >= FILES_EVERY_S][:chunk_evidence.CHUNKS_A_READ]
        dirs = {jid: node_job._directory(app, jid) for jid in {c.job for c in due}}
        due = [c for c in due if dirs[c.job] is not None]
        if not due:
            return
        where: dict[str, str] = {}
        for bid in {r.batch_id for c in due for r in c.rows}:
            where[bid] = str((led.batch(bid) or {}).get("results_dir") or "")
        for c in due:
            c.read_at = now
        asks = [chunk_evidence.Ask(c.key, str(dirs[c.job]),
                                   {r: chunk_evidence.attempt_dir(where[r.batch_id], r) for r in c.rows}) for c in due]
        try:
            left = await chunk_evidence.read(app, asks)
        except node_job.NoAnswer as exc:
            for c in due:
                c.unread = _why(exc)
            return
        aborted = rec["state"] == "aborting"
        for c in due:
            files = left.get(c.key)
            if files is None:   # not looked at: this chunk's turn comes again
                c.read_at = _NEVER
                continue
            c.unread = files.unread
            native = (led.job(c.job) or {}).get("native_id")
            if files.taken or any(chunk_evidence.same_job(f.job, native) for f in files.rows.values()):
                self._worked(led, c.job)
            sure = c.over_at is not None and (aborted or now - c.over_at >= END_SETTLE_S)
            answer = chunk_evidence.account(c.key, c.rows, c.text, files, self._is_over(led, rec, c.job), sure=sure,
                                            cancelled=aborted, outlived=c.outlived)
            if answer is not None:
                self._answer(c, answer)

    # ---- the pass ----------------------------------------------------------------------------------------------------

    def _rounds(self, app: AppCtx, rec: Record) -> list[asyncio.Task[None] | None]:
        return [self._beside(app, f"block {jid}", lambda jid=jid: self._round(app, rec, jid))  # type: ignore[misc]
                for jid in sorted({c.job for c in self._waiting()})]

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        led = ledger_of(app)
        rec = led.campaign(q.id)
        if rec is None:
            return None
        self._adopt(led, q.id)
        if known:
            keys = set(known.values())
            await self._join(self._rounds(app, rec), WAIT_S)
            done = {k: answer for k, answer in self._answered().items() if k in keys}
            return Recovered(done, pending=len(done) < len(keys))
        for c in self._waiting():   # a row of theirs with no id is no row that was never sent
            self._on_record(led, c)
        # an id is on the record before its chunk is handed over (`_on_record`): one without any was never sent
        return Recovered({k: Answer(key=k, unstarted=[int(t["idx"]) for t in rows])
                          for k, rows in self._not_here(led, q.id).items()}, complete=True)

    async def look(self, app: AppCtx, q: Queue, rec: Record) -> None:
        if rec["facility"] == facility_key(app):
            led = ledger_of(app)
            self._adopt(led, str(rec["id"]))
            tasks = self._rounds(app, rec) + self._chores(app, led, rec)
            await self._join(tasks, WAIT_S)

    def _chores(self, app: AppCtx, led: Ledger, rec: Record) -> list[asyncio.Task[None] | None]:
        """What the pool's blocks need done now, beside their chunks."""
        rows = led.campaign_blocks(str(rec["id"]))
        live = [r for r in rows if r["state"] in JOB_LIVE]
        tasks: list[asyncio.Task[None] | None] = []
        for r in live:
            jid = str(r["id"])
            if r.get("mailbox"):
                self.boxes[jid] = str(r["mailbox"])
            if jid in self.withdrawn:
                self._spare_after_all(led, rec, r)
            if r.get("lead_agent"):
                continue
            asked = float(r.get("created_at") or 0.0)
            slow = r["state"] != "running" and pool_terms._now() - asked > QUEUED_LONG_S
            if self._due(f"hear {jid}", HEAR_SLOWLY_S if slow else HEAR_EVERY_S):
                tasks.append(self._beside(app, f"start of {jid}", lambda jid=jid: self._hear(app, jid)))  # type: ignore[misc]
        ended = {str(r["id"]) for r in rows if r["state"] in JOB_ENDED}
        unjudged = {str(r["id"]): r for r in _since_resume(rec, rows) if r["state"] in JOB_ENDED and _unjudged(r)}
        for jid, r in unjudged.items():
            if r.get("mailbox"):
                self.boxes[jid] = str(r["mailbox"])
            if not self._waiting(jid) and self._due(f"hear {jid}", LOOK_EVERY_S):
                tasks.append(self._beside(app, f"end of {jid}",
                                          lambda jid=jid: self._judge(app, rec, jid)))  # type: ignore[misc]
        running = any(r["state"] == "running" for r in live)
        if live and self._due("meter", METER_S if running else METER_QUEUED_S):
            tasks.append(self._beside(app, "reading of the scheduler", lambda: self._meter(app, rec)))
        spare = self._spare(led, rec, live)
        if spare and self._due("spare", REST_S):
            tasks.append(self._beside(app, "spare blocks", lambda: self._cancel_waiting(app, rec, spare)))
        done = [j for j in self.boxes if j in ended and j not in unjudged and not self._waiting(j)]
        if done:
            tasks.append(self._beside(app, "mailboxes", lambda: self._end_boxes(app, done)))
        if self.silent and all(j in self.silent for j in {c.job for c in self._waiting()}) \
                and time.monotonic() - min(self.silent.values()) >= SILENT_S and self._due("reconnect", SILENT_S):
            tasks.append(self._beside(app, "listener", lambda: self._reconnect(app)))
        if self.signed_out is not None and self._due("sign-in", HEAR_SLOWLY_S):
            tasks.append(self._beside(app, "sign-in", lambda: self._sign_in(app, live)))
        return tasks

    async def _reconnect(self, app: AppCtx) -> None:
        """No block answers: this process's own connection may be the dead one."""
        await stewards._maybe(exchange.exchange_of(app).reconnect())

    async def _sign_in(self, app: AppCtx, live: Sequence[Record]) -> None:
        """Is there a sign-in again? One that is at hand is tried on a block: the exchange may refuse it still."""
        if await stewards._no_token(app, WAIT_S) is not None:
            return
        refused: Exception | None = None
        if (lead := next((str(r["lead_agent"]) for r in live if r.get("lead_agent")), None)) is not None:
            try:
                await node_job.status(app, lead)
            except (node_job.NoAnswer, node_job.MailboxGone) as exc:
                refused = exc
        self.signed_out = None
        if refused is not None:
            self._signed_out(refused)

    async def _meter(self, app: AppCtx, rec: Record) -> None:
        await governance.tick(app, envelope_ids=[str(rec["envelope_id"])])

    def _keep_start(self, app: AppCtx, jid: str, said: node_job.Started) -> None:
        if said.lead:
            ledger_of(app).update_job(jid, lead_agent=said.agent, lead_started_at=said.began)
            if said.ended:
                self._ending(jid)

    async def _listen(self, app: AppCtx, jid: str) -> str | None:
        """The block's first word, from its mailbox. None: the mailbox was read, or is gone; else why it was not."""
        led = ledger_of(app)
        box = (led.job(jid) or {}).get("mailbox")

        def keep(said: node_job.Started) -> None:
            self._keep_start(app, jid, said)
            if said.lead:
                self._heard(led, jid)
        if box:
            try:
                await node_job.hear(app, str(box), job_id=jid, keep=keep)
            except node_job.MailboxGone as exc:
                self._signed_out(exc)
            except node_job.NoAnswer as exc:
                self._signed_out(exc)
                return _why(exc)
        return None

    async def _hear(self, app: AppCtx, jid: str) -> None:
        """A starting block's first word, from its mailbox; from its directory where the mailbox does not answer, or
        where the block has run a while without one."""
        led = ledger_of(app)
        unread = await self._listen(app, jid)
        row = led.job(jid) or {}
        if row.get("lead_agent") or row.get("state") != "running":
            return
        if unread is None and pool_terms._now() - float(row.get("run_started_at") or 0.0) < QUIET_START_S:
            return
        if not self._due(f"look {jid}", LOOK_EVERY_S):
            return
        try:
            said = await node_job.look(app, jid)
        except node_job.NoAnswer:
            return
        if isinstance(said, node_job.Started):
            self._keep_start(app, jid, said)
        elif isinstance(said, node_job.Refused):
            self._came_to(led, jid, _no_start(said))

    # ---- blocks that come to nothing ---------------------------------------------------------------------------------

    def _heard(self, led: Ledger, jid: str) -> None:
        """The block's program reached this side over the exchange."""
        if (led.job(jid) or {"heard_at": 0.0}).get("heard_at") is None:
            led.update_job(jid, heard_at=pool_terms._now())

    def _worked(self, led: Ledger, jid: str) -> None:
        """The block took a chunk: its node gave a ticket for one, or left what only a node that has it leaves."""
        if (led.job(jid) or {"took_at": 0.0}).get("took_at") is None:
            led.update_job(jid, took_at=pool_terms._now(), came_to_nothing=None)

    def _not_offered(self, led: Ledger, jid: str) -> None:
        """The chunk came to a block that was going already: that it took none is not its fault."""
        if (led.job(jid) or {"took_at": 0.0}).get("took_at") is None:
            led.update_job(jid, offered_at=None)

    def _came_to(self, led: Ledger, jid: str, why: str) -> None:
        """What a block that took no chunk came to, on its row: nothing, and why; or "", where that is not its fault.
        One that came to nothing is not replaced at once."""
        led.update_job(jid, came_to_nothing=why)
        if why:
            self._rest(f"the last one came to nothing: {why}")

    def _was_refused(self, led: Ledger, rec: Record, jid: str, why: str) -> None:
        """The scheduler took no such block. Beside another that may work this says only that it takes no more at once:
        one more is asked for later, or as soon as none is left."""
        others = [r for r in led.campaign_blocks(str(rec["id"]), states=JOB_LIVE) if str(r["id"]) != jid]
        if not any(_may_work(r) for r in others):
            self._came_to(led, jid, why)
            return
        self._came_to(led, jid, "")
        self.full = why
        self._rest(f"one more was refused beside another ({why})", FULL_S)

    async def _judge(self, app: AppCtx, rec: Record, jid: str) -> None:
        """An ended block that took no chunk, as far as is known: did it come to nothing? It did unless hpc-bridge
        cancelled it, or it was heard and had nothing to run. While what tells that cannot be read it stays open."""
        led = ledger_of(app)
        row = led.job(jid) or {}
        if row.get("cancel_requested") or jid in self.withdrawn:
            self._came_to(led, jid, "")
            return
        name, how = _block_name(row), str(row.get("sched_state") or row.get("state"))
        if row.get("state") == "refused":
            why = str(row.get("reason") or "no reason is known")
            if governance.never_made(row):
                self._came_to(led, jid, "")
                self._rest(f"{NOT_SENT}: {why}")
            else:
                self._was_refused(led, rec, jid, f"{name} never reached the queue ({why})")
            return
        if row.get("heard_at") is None:
            unread = await self._listen(app, jid)
            row = led.job(jid) or {}
        if row.get("heard_at") is None:
            if self.signed_out is not None:
                return   # this side is what cannot be reached: known once it is signed in again
            try:
                left = await node_job.look(app, jid)
            except node_job.NoAnswer:
                return
            if isinstance(left, node_job.Refused):
                self._came_to(led, jid, _no_start(left))
            elif left is None and not row.get("lead_agent"):
                self._came_to(led, jid, f"{name} left no sign that it ran ({row['reason']})" if governance.maybe_made(
                    row) else f"{name} ended before it said it had started ({how})")
            elif unread is None:
                self._came_to(led, jid, f"{name} ran and was never heard here ({how}): {UNREACHED}")
            elif pool_terms._now() - float(row.get("ended_at") or 0.0) >= ABORT_READ_S:
                self._came_to(led, jid, f"{name} ran and was never heard here ({how}), and its mailbox could not be "
                                        f"read ({unread})")
            return
        offered = row.get("offered_at")
        if offered is not None and float(offered) < float(row.get("ended_at") or 0.0):
            why = self.said_no.get(jid) or (
                UNREACHED if row.get("state") in ("done", "cancelled") else "it ended first")
            self._came_to(led, jid, f"{name} was offered rows and took none ({how}): {why}")
        elif self._rows_waited(led, rec, row):
            self._came_to(led, jid, f"{name} ended without taking any of the rows that waited for it ({how})")
        else:
            self._came_to(led, jid, "")

    def _rows_waited(self, led: Ledger, rec: Record, row: Record) -> bool:
        """Do rows still wait that waited already when this block was submitted?"""
        now, due = led.campaign(str(rec["id"])), led.due(str(rec["id"]))
        return now is not None and now["state"] == "open" and any(
            float(b["created_at"]) <= float(row["created_at"]) and b["id"] in due
            for b in led.campaign_batches(str(rec["id"])))

    def _streak(self, led: Ledger, rec: Record) -> tuple[list[str], list[Record]]:
        """The blocks submitted since the last resume, the newest first, back to the last that took a chunk: why each
        came to nothing that did, and the ended ones of which that is not known yet. From the ledger alone, so that a
        server that starts later counts the same."""
        failed: list[str] = []
        unknown: list[Record] = []
        for row in reversed(_since_resume(rec, led.campaign_blocks(str(rec["id"])))):
            if row.get("took_at") is not None:
                break
            if row.get("came_to_nothing"):
                failed.append(str(row["came_to_nothing"]))
            elif row["state"] in JOB_ENDED and _unjudged(row):
                unknown.append(row)
        return failed, unknown

    # ---- blocks nothing needs ----------------------------------------------------------------------------------------

    def _spare(self, led: Ledger, rec: Record, live: Sequence[Record]) -> list[Record]:
        """The queued blocks nothing needs: no row waits or is out for the pool's idle time, or at once when the
        campaign sends no more rows, or the block could run none before the deadline. The queue's minimum charge holds
        none of them back, as it does a running block: one that never starts is charged nothing."""
        cid, now = str(rec["id"]), pool_terms._now()
        queued = [r for r in live if r["state"] in ("queued", "held") and not r.get("lead_agent")
                  and r.get("native_id") and not r.get("run_started_at")]
        late = (now + row_engine.chunk_bound_s(float(rec["task_walltime_s"])) + row_engine.MARGIN_S
                > float(rec["deadline"]))
        if rec["state"] != "open":
            return queued
        # a row that is out may come back to the backlog
        if led.campaign_holding(cid) or (not late and led.campaign_counts(cid).get("backlog")):
            self.idle_since = None
            return []
        if self.idle_since is None:
            self.idle_since = now
        return queued if late or now - self.idle_since >= float(rec["max_idletime_s"] or 0.0) else []

    async def _cancel_waiting(self, app: AppCtx, rec: Record, rows: Sequence[Record]) -> None:
        """These blocks cancelled, but for one that has started meanwhile: it runs on, takes rows as the others do, and
        ends itself as they do."""
        led = ledger_of(app)
        natives = [str(r["native_id"]) for r in rows if r.get("native_id")]
        names = [str(r["id"]) for r in rows if not r.get("native_id")]
        if not rows or not sched_jobs.reachable(app):
            return
        ids = {str(r["id"]) for r in rows}
        self.withdrawn |= ids   # before the cancel goes: a reading may see it done before this call has its answer
        said = await sched_channel._scancel(app, natives, names=names, pending_only=True, ssh=True)
        if sched_jobs._cancel_went(said, True) == "none":
            self.withdrawn -= ids
            return
        failed = {str(r["id"]) for r in rows if str(r.get("native_id")) in said.failed}
        self.withdrawn = (self.withdrawn | ids) - failed
        for jid in ids - failed:
            led.update_job(jid, cancel_requested=1)
        await governance.tick(app, envelope_ids=[str(rec["envelope_id"])])
        for jid in ids - failed:
            self._spare_after_all(led, rec, led.job(jid) or {})

    def _spare_after_all(self, led: Ledger, rec: Record, row: Record) -> None:
        """A block whose cancel came too late, since it runs, is one of the pool's again. An abort's cancel stands."""
        if rec["state"] != "aborting" and row.get("cancel_requested") and row["state"] in JOB_LIVE and (
                row["state"] == "running" or row.get("lead_agent")):
            self.withdrawn.discard(str(row["id"]))
            led.update_job(row["id"], cancel_requested=0)

    async def withdraw(self, app: AppCtx, rec: Record) -> None:
        """A submit still being made is told by its row, and sends the cancel itself: it is waited for."""
        led = ledger_of(app)
        rows = [r for r in led.campaign_blocks(str(rec["id"]), states=JOB_LIVE)
                if r["state"] != "running" and not r.get("lead_agent")]
        going = [r for r in rows if r["state"] == "reserved"]
        for r in going:
            led.update_job(r["id"], cancel_requested=1)
        with sched_channel.bound_call(app):
            await self._cancel_waiting(app, rec, [r for r in rows if r["state"] != "reserved"])
        if going:
            await self._join([self.tasks.get("submit")], WAIT_S)

    async def _end_boxes(self, app: AppCtx, jobs: Sequence[str]) -> None:
        for jid in jobs:
            await self._end_box(app, self.boxes[jid])
            self.boxes.pop(jid, None)

    @staticmethod
    async def _end_box(app: AppCtx, mailbox: str) -> None:
        """A mailbox no job writes to any more, ended on the exchange. Best effort: an old one costs nothing."""
        try:
            async with asyncio.timeout(stewards.DISCARD_S):
                await stewards._maybe(exchange.exchange_of(app).end_mailbox(mailbox))
        except Exception:  # noqa: BLE001
            pass

    # ---- one more block ----------------------------------------------------------------------------------------------

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        led, cid = ledger_of(app), str(rec["id"])
        if rec["facility"] != facility_key(app) or self.closed or not sched_jobs.reachable(app):
            return None
        live = led.campaign_blocks(cid, states=JOB_LIVE)
        if not live and self.stuck is not None:
            why, self.stuck = self.stuck, None
            return Pause(why)
        if self.full is not None and not live:   # there is room again
            self.full, self.rest_until = None, _NEVER
        failed, unknown = self._streak(led, rec)
        if len(failed) >= BREAK_AFTER:
            # beside one that works or still may, the campaign stays open on it, with no more submitted (`status_words`)
            return None if any(_may_work(r) for r in live) else Pause(_stopped_words(failed))
        # what became of the last blocks comes first; not of one whose chunks' files are still to be read, which may
        # take long, but together with those that came to nothing there are never more than would stop the submits
        if any(not self._waiting(str(r["id"])) for r in unknown) or len(failed) + len(unknown) >= BREAK_AFTER:
            return None
        if time.monotonic() >= self.rest_until and self._wants_a_block(led, rec, live):
            await self._join([self._beside(app, "submit", lambda: self._submit(app, cid))], WAIT_S)
        return None

    def _walltime(self, rec: Record) -> float:
        """The walltime a block submitted now would have: 0 where it would be over before a chunk could run."""
        left = float(rec["deadline"]) - pool_terms._now() - DEADLINE_SLACK_S
        wall = min(float(rec["walltime_s"]), left)
        need = _least_walltime(float(rec["task_walltime_s"]))
        return float(int(wall)) if wall >= min(need, float(rec["walltime_s"])) else 0.0

    def _wants_a_block(self, led: Ledger, rec: Record, live: Sequence[Record]) -> bool:
        if len(live) >= int(rec["max_blocks"]) or not self._walltime(rec) or self.signed_out is not None:
            return False
        waiting = sum(led.due(str(rec["id"])).values())
        coming = [r for r in live if not r.get("lead_agent") and not r.get("cancel_requested")
                  and not r.get("came_to_nothing")]
        slots = sum(free for _r, free in self._open_blocks(led, rec)) + _workers(rec) * len(coming)
        return -(-waiting // self.per_chunk) > slots

    def _rest(self, why: str, for_s: float | None = None) -> None:
        self.resting, self.rest_until = why, time.monotonic() + (REST_S if for_s is None else for_s)

    async def _submit(self, app: AppCtx, cid: str) -> None:
        """One block: its mailbox and the node's software first, its reservation, then its submit."""
        led = ledger_of(app)
        rec = led.campaign(cid)
        wall = self._walltime(rec) if rec is not None else 0.0
        if rec is None or not wall:
            return
        ready = await stewards.make_ready(app, walltime_s=wall)
        if ready.state != "ready" or not ready.mailbox:
            self._rest(f"{NOT_SENT}: {ready.why}")
            if ready.state == "no_consent":
                self.stuck = f"its blocks need the user's sign-in to the exchange ({ready.why}): {login_gate.SIGN_IN}"
            return
        job_id, spec = sched_channel._new_id("job"), _spec(app, rec, wall)
        refusal: str | None = None
        # a stop, a teardown or a connect while that was made ready, or its client left: nothing goes out after it
        async with app.lock:
            if self.closed or (moved := sched_channel.call_changed(app)) is not None or not sched_jobs.reachable(app):
                refusal = "this server is done with it" if self.closed else str(moved or NOT_BOUND)
            elif rec["session"] in app.left_tokens:
                refusal = "the client whose user said yes to it has left"
            else:
                try:
                    led.reserve_block(cid, job_id, session=str(rec["session"]), worst_case=spec.worst_case,
                                      mailbox=ready.mailbox, walltime_s=wall, deadline=float(rec["deadline"]),
                                      no_requeue=int(sched_jobs.asks_no_requeue(sched_jobs.scheduler_of(app), spec)))
                except (CampaignNotOpen, RetiredConfig, EnvelopeClosed) as exc:   # the queue sees the same and pauses
                    refusal = _why(exc)
                except (EnvelopeLimit, EnvelopeExhausted) as exc:
                    refusal = str(exc)
                    if not led.campaign_blocks(cid, states=JOB_LIVE):
                        self.stuck = f"no block can be paid for: {refusal}"
                except LedgerError as exc:
                    refusal = str(exc)
        if refusal is not None:
            self._rest(f"{NOT_SENT}: {refusal}")
            await self._end_box(app, ready.mailbox)
            return
        got = await node_job.submit(app, node_job.NodeJob(
            job_id=job_id, holder=cid, spec=spec, mailbox=ready.mailbox, deadline_at=float(rec["deadline"]),
            idle_s=float(rec["max_idletime_s"] or 0.0), min_life_s=pool_terms.min_life_of(rec),
            whole_node=spec.whole_node, setup=facility_ssh(app).block_setup))
        if got.fate in ("submitted", "unknown"):   # one of unknown fate may be there: a reading finds it by its name
            self.boxes[job_id], self.full = ready.mailbox, None
            if got.fate == "unknown":
                self.at.pop("meter", None)
            return
        why = got.why or (_why(got.error) if got.error is not None else "the submit did not go")
        if got.fate == "refused":
            self._was_refused(led, rec, job_id, why)
        elif got.cause == "script_refused" and not isinstance(got.error, sched_channel.LoginFailed):
            self._came_to(led, job_id, why)   # its script or directory cannot be made or used: nor can the next one's
        else:   # a stop came first, or hpc-bridge's own channel failed: that says nothing of the next one
            self._came_to(led, job_id, "")
            self._rest(f"{NOT_SENT}: {why}")
        await self._end_box(app, ready.mailbox)

    # ---- opening -----------------------------------------------------------------------------------------------------

    async def takes_pools(self, app: AppCtx) -> PoolRefusal | None:
        if not sched_jobs.reachable(app):
            return PoolRefusal(pool_terms.NO_CHANNEL)
        if not serves(app):
            return PoolRefusal("a campaign's blocks are batch jobs hpc-bridge submits on a facility that names Slurm "
                               "or PBS, and this endpoint is one the user runs (HPC_BRIDGE_ENDPOINT_ID), which names "
                               "neither. run_batch with no campaign_id runs the rows on the session's block here; for "
                               "a campaign, connect the facility itself (connect_facility)")
        if facility_meta(app).node_exchange == "none":
            return PoolRefusal("a campaign's blocks take their work over the Academy exchange, and the registry says "
                               "this facility's compute nodes cannot reach it, so hpc-bridge cannot run campaigns "
                               "here. submit_job runs work here as a batch job of its own", reason="unreachable")
        no = await stewards.consent(app)
        if no is not None and no.state == "no_consent":   # asked for, and waited for, as before the session's block
            why = await login_gate.ask_compute_consent(app, "a campaign's block")
            return None if why is None else PoolRefusal(why, reason="no_consent")
        return None

    def why_no_abort(self, app: AppCtx) -> str | None:
        return None

    def plan(self, app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
        if spec.nodes > 1:
            raise PoolRefusal(f"nodes={spec.nodes}: each block of this pool is one node. Ask for nodes=1 and a "
                              f"max_blocks as large as the nodes you want at once")
        if spec.walltime_s < (need := _least_walltime(spec.task_walltime_s)):
            raise PoolRefusal(f"a block's walltime of {spec.walltime_s:g} s leaves no room for a task of "
                              f"task_walltime_s {spec.task_walltime_s:g} s: a block's program may take {START_S:g} s "
                              f"to come up, a task runs at most {row_engine.chunk_bound_s(spec.task_walltime_s):g} s, "
                              f"and the block needs a {pool_terms.POOL_MARGIN_S:g} s margin. Ask for a walltime of at "
                              f"least {need} s or a shorter task_walltime_s")
        plan = pool_terms.pool_plan(app, spec, deadline, backstop)
        size, _shape = _block(app, plan.config)
        shown = {"partition": plan.partition, "account": plan.account, "nodes": 1, "cores": size.cores,
                 "memory_gb": None if size.memory_default else size.memory_gb, "gpus": size.gpus,
                 "whole_node": size.whole_node, "walltime": spec.walltime, "workers_per_node": plan.workers,
                 "max_idletime": plan.idle_s, "max_blocks": spec.max_blocks}
        return replace(plan, shown=shown, own="its blocks' own jobs, by their ids",
                       life=f"a block takes no chunk it has too little walltime left for; it is released after "
                            f"{plan.idle_s:g} s idle{pool_terms.held_words(plan.idle_s, plan.min_life_s)}, and one "
                            f"still queued when nothing waits is cancelled")

    async def prepare(self, app: AppCtx, plan: PoolPlan, campaign_id: str, taken: frozenset[int]) -> OpenPool:
        """What each block needs is on the facility before the user's yes is used: a yes for a pool that cannot start a
        block would be lost. The mailbox this made is ended: each block has one of its own."""
        ready = await stewards.make_ready(app, walltime_s=plan.spec.walltime_s)
        if ready.state == "no_consent":
            raise PoolRefusal(_consent_words(), reason="no_consent")
        if ready.state != "ready":
            raise PoolBusy(ready.state, f"the program each block runs is not on the facility yet: {ready.why}")
        if ready.mailbox:
            await self._end_box(app, ready.mailbox)
        token = pool_terms.draw_token(taken)
        return OpenPool({**plan.config, "pool_token": token}, token)

    # ---- the end -----------------------------------------------------------------------------------------------------

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        return await mark_cancelled(app, results_dir)

    def why_no_end(self, app: AppCtx, rec: Record) -> str | None:
        """Any endpoint of its facility with a login channel ends and reads its blocks."""
        if rec["facility"] == facility_key(app) and sched_jobs.reachable(app):
            return None
        return pool_terms.NO_CHANNEL

    async def end(self, app: AppCtx, rec: Record) -> Ended:
        """Every block of it cancelled by its job id; one whose submit was never answered by its name. A submit still
        being made is told by its row, and sends the cancel itself."""
        if (no := self.why_no_end(app, rec)) is not None:
            return Ended(no, went="none")
        with sched_channel.bound_call(app):
            return await self._end(app, rec)

    async def _end(self, app: AppCtx, rec: Record) -> Ended:
        led, cid = ledger_of(app), str(rec["id"])
        rows = led.campaign_blocks(cid, states=JOB_LIVE)
        natives = [str(r["native_id"]) for r in rows if r.get("native_id")]
        for r in rows:
            if not r.get("native_id"):
                led.update_job(r["id"], cancel_requested=1)
        names = [str(r["id"]) for r in rows if not r.get("native_id") and (
            r["state"] == "submit_unknown" or (r["state"] == "reserved" and r["id"] not in app.jobs_admitting))]
        if self._due("orphans", ABORT_READ_S):
            # Blocks the record gave up on less than a walltime ago, should one be there after all. By their names: an
            # id may be another job's by now
            now = pool_terms._now()
            names += [str(r["id"]) for r in led.campaign_blocks(cid, states=("refused", "ended"))
                      if now - float(r["ended_at"] or now) < float(r["walltime_s"]) + governance.RAN_OUT_GRACE_S]
        if not natives and not names:
            return Ended("none of its blocks is left", went="sent")
        try:
            said = await sched_channel._scancel(app, natives, names=names, listing=True, ssh=True)
        except sched_channel.EndpointChanged as exc:
            return Ended(str(exc), changed=exc)
        went = sched_jobs._cancel_went(said, True)
        if went == "none" or said.changed is not None:
            self.at.pop("orphans", None)
            if said.changed is not None:
                return Ended(str(said.changed), changed=said.changed)
            return Ended(said.unrun or said.error or "the cancel was not sent", went="none")
        for r in rows:
            if str(r.get("native_id")) not in said.failed:
                led.update_job(r["id"], cancel_requested=1)
        await governance.tick(app, envelope_ids=[str(rec["envelope_id"])])
        # (as the reading left them: what it read of one is never written over; `listed` speaks of the ids sent alone)
        governance._end_unlisted(led, [r for r in led.campaign_blocks(cid, states=JOB_LIVE)
                                       if str(r.get("native_id")) in natives], said.listed)
        # What the scheduler answered with a refusal is still up; one asked for by its name alone has no answer of its
        # own, so it is only taken for sent once the scheduler lists it no more
        left = led.campaign_blocks(cid, states=JOB_LIVE)
        if went != "sent":   # (no answer came back: `failed` names them all then, and none of them was refused)
            self.at.pop("orphans", None)
            return Ended(f"no answer came back: {said.error or 'the scheduler said nothing'}", went="maybe")
        if refused := [why for r in left if (why := said.failed.get(str(r.get("native_id")))) is not None]:
            self.at.pop("orphans", None)
            return Ended(f"the scheduler did not take the cancel: {refused[0]}",
                         went="none" if len(refused) == len(rows) else "maybe")
        if asked := [f"hpcb-{r['id']}" for r in left if str(r["id"]) in names]:
            return Ended(f"the end of {', '.join(asked)}, asked for by name, was not seen yet", went="maybe")
        return Ended("", went="sent")

    async def listing(self, app: AppCtx, rec: Record) -> Listing:
        """Its blocks that can still bill, after a reading of the scheduler. An abort's is quiet only once what its
        blocks had finished is read, or ABORT_READ_S after the last of them was seen to be gone, whichever server asks:
        the queue settles what is out then, by what was read (`Listing.answers`) and the rest as cancelled."""
        if (no := self.why_no_end(app, rec)) is not None:
            return Listing(False, said=no)
        led, cid = ledger_of(app), str(rec["id"])
        read = await governance.tick(app, envelope_ids=[str(rec["envelope_id"])])
        live = led.campaign_blocks(cid, states=JOB_LIVE)
        jobs = [str(r["native_id"]) for r in live if r.get("native_id")]
        if not read.ok:
            return Listing(False, jobs, said=read.error or "the scheduler was not read")
        if live:
            asked = any(r["state"] in ("reserved", "submit_unknown") for r in live)
            return Listing(True, jobs, quiet=not asked, unproven="a submit of its has no answer yet" if asked else "")
        self._adopt(led, cid)
        if rec["state"] == "aborting" and self.out:
            gone = max([float(rec["abort_at"] or 0.0)]
                       + [float(r["ended_at"] or 0.0) for r in led.campaign_blocks(cid)])
            late, waiting = pool_terms._now() - gone >= ABORT_READ_S, len(self._waiting())
            # Past the time a read is waited for to its own end, and while one brings rows in the next goes on: nobody
            # may have looked before
            await self._join(self._rounds(app, rec), LAST_READ_S if late else WAIT_S)
            if self._unread_rows(led, cid) and (not late or len(self._waiting()) < waiting):
                return Listing(True, unproven="its blocks are gone, and what their rows left is being read" + (
                    f" ({unread})" if (unread := self._unread()) else ""), answers=self._answered())
        return Listing(True, quiet=True, answers=self._answered())

    def _unread_rows(self, led: Ledger, cid: str) -> bool:
        waiting = {c.key for c in self._waiting()}
        return any(t.get("chunk") in waiting for t in led.campaign_holding(cid))

    def _answered(self) -> dict[str, Answer]:
        return {key: c.handle.result() for key, c in self.out.items() if c.handle.done()}

    def over_by_clock(self, app: AppCtx, rec: Record) -> bool:
        return False

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        cancel, out = sched_of(app).cancel, []
        for r in ledger_of(app).campaign_blocks(str(rec["id"]), states=JOB_LIVE):
            began, until = _began(r), float(r.get("deadline") or rec["deadline"])
            if began is not None:
                until = min(until, began + float(r["walltime_s"]))
            native = r.get("native_id")
            out.append(BlockLeft(
                job_id=str(native) if native else None,
                bill_until=None if governance.unanswered(r) else sched_channel.iso_utc(until),
                how_to_end=f"{cancel} {native}" if native else
                f"cancel('{rec['id']}', 'abort') looks for it by its name, hpcb-{r['id']}"))
        return out

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        led = ledger_of(app)
        live = led.campaign_blocks(str(rec["id"]), states=JOB_LIVE)
        up = sum(r["state"] == "running" for r in live)
        out = (f" Blocks now: {up} running, {len(live) - up} in the queue or on their way to it. Each is a job of its "
               f"own: it is released once idle, and cancel(…, 'abort') ends them all.")
        if self.signed_out is not None:
            out += f" {self._signed_out_words()}."
        elif rec["state"] == "open" and len(failed := self._streak(led, rec)[0]) >= BREAK_AFTER:
            out += f" {_stopped_words(failed)}. Those up or queued have their turn; with none left the campaign pauses."
        elif rec["state"] == "open" and led.campaign_counts(str(rec["id"])).get("backlog") \
                and not self._open_blocks(led, rec):
            out += f" Its rows wait: {self._why_none_up(app, led, rec)}."
        out += self.never_starts(app, rec)
        if rec["state"] == "open" and live and self.full is not None:
            out += (f" One more block was refused while another was up or queued ({self.full}): it is asked for again "
                    "later.")
        if (unread := self._unread()) is not None:
            out += (f" What some of its rows left on the facility's disk could not be read yet ({unread}): they keep "
                    f"their state until it is.")
        return out

    def never_starts(self, app: AppCtx, rec: Record) -> str:
        if rec["state"] not in ("open", "paused"):   # its blocks are being cancelled
            return ""
        stuck: list[tuple[str, str, str]] = []
        for r in ledger_of(app).campaign_blocks(str(rec["id"]), states=("queued", "held")):
            reason = str(r.get("reason") or "")
            kind = earlier._state(str(r.get("sched_state") or ""), reason)
            if r.get("native_id") and kind in ("H", "N"):
                stuck.append((str(r["native_id"]), reason, kind))
        if not stuck:
            return ""
        job, reason, kind = stuck[0]
        out = f" {_never_starts_notice(app, job, reason, held=kind == 'H', campaign=str(rec['id']))}"
        if len(stuck) > 1:
            out += f" The same goes for {', '.join(j for j, _reason, _kind in stuck[1:])}."
        return out

    def _unread(self) -> str | None:
        """Why the files of a chunk that runs no more could not be read, until a read of them that worked."""
        return next((c.unread for c in self._waiting() if c.over_at is not None and c.unread is not None), None)

    def cancel_answer(self, app: AppCtx, rec: Record, mode: str, holding: int, dropped: int,
                      ended: Ended | None) -> CancelResult | None:
        return None

    def ended_words(self, ended: Ended) -> str:
        why = f" ({ended.said})" if ended.said else ""
        if ended.went == "none":
            return f"its blocks' jobs not cancelled{why}"
        if ended.went == "maybe":
            return f"its blocks' jobs may not all be cancelled{why}"
        return "its blocks' jobs cancelled (the session's block, other campaigns and Jobs-mode jobs untouched)"

    def stop_answer(self, app: AppCtx, st: EndpointStatus, recs: Sequence[Record],
                    choice: str | None) -> EndpointStatus:
        return st

    # ---- this process is done ----------------------------------------------------------------------------------------

    def passed(self, app: AppCtx, q: Queue) -> None:
        """A chunk whose rows are all settled is forgotten."""
        old = [k for k in self.out if k not in q.sent]
        if old:
            held = {t.get("chunk") for t in ledger_of(app).campaign_holding(q.id)}
            for k in old:
                if k not in held:
                    self.out.pop(k, None)

    def _stop_tasks(self) -> None:
        for name, task in list(self.tasks.items()):
            if name != "submit":   # a submit that is cut off leaves a job nobody knows the id of
                task.cancel()

    def close(self) -> None:
        self.closed = True
        self._stop_tasks()
        for c in self._waiting():
            if not c.asked:
                self._never_ran(c)
            c.script = None


def _ref(t: Mapping[str, Any]) -> RowRef:
    return RowRef(str(t["batch_id"]), int(t["idx"]), int(t["attempt"]))


def _workers(rec: Record) -> int:
    return max(1, int(rec.get("workers_per_node") or 1))


def slot_script(*, workers: int, gpus: int, token: str) -> str:
    """What comes before a chunk's own script: it takes one of the block's `workers` slots and that slot's share of the
    CPUs and of the `gpus` a node has (chunk_slots.sh). `token` names the lock directory on the node."""
    text = row_engine.without_comment_lines(row_engine.read_wrapper(name=SLOTS_FILE))
    for name, value in {"WORKERS": workers, "WAIT": SLOT_WAIT_S, "GPUS": gpus, "TOKEN": token, "STATUS": STATUS_FILE,
                        "TOPOLOGY": TOPOLOGY_DIR, "DEV": DEV_DIR}.items():
        text = text.replace(f"@@{name}@@", str(value))
    return text


def _began(row: Record) -> float | None:
    """When the block began: the scheduler's word or its own, the earlier one, so that its end is never put too late."""
    said = [float(row[k]) for k in ("run_started_at", "lead_started_at") if row.get(k)]
    return min(said) if said else None


def _has_time(rec: Record, row: Record) -> bool:
    """Can a chunk that starts now still end, at the longest it may take, before its block and its campaign do?"""
    ends, began = pool_terms._now() + row_engine.chunk_bound_s(float(rec["task_walltime_s"])), _began(row)
    return (began is not None and ends + pool_terms.POOL_MARGIN_S <= began + float(row["walltime_s"])
            and ends + row_engine.MARGIN_S <= float(rec["deadline"]))


def _least_walltime(task_walltime_s: float) -> int:
    """The shortest walltime a block takes a chunk at, though its program took START_S to come up."""
    return math.ceil(row_engine.chunk_bound_s(task_walltime_s) + pool_terms.POOL_MARGIN_S + START_S)


def _block_name(row: Record) -> str:
    return f"block {row.get('native_id') or row.get('id')}"


def _no_start(said: node_job.Refused) -> str:
    return f"the node program could not start on {said.host}: {said.why}"


def _since_resume(rec: Record, rows: Sequence[Record]) -> Sequence[Record]:
    """The blocks submitted since the campaign was last resumed: a resume starts the count of those that came to
    nothing again."""
    return rows[int(rec.get("blocks_before") or 0):]


def _may_work(row: Record) -> bool:
    """Does this live block work, or may it still?"""
    return not row.get("came_to_nothing") and not row.get("cancel_requested")


def _unjudged(row: Record) -> bool:
    return row.get("took_at") is None and row.get("came_to_nothing") is None


def _stopped_words(failed: Sequence[str]) -> str:
    return (f"{len(failed)} blocks in a row came to nothing, so no more are submitted: "
            + "; ".join(dict.fromkeys(failed[:BREAK_AFTER])))


def _consent_words() -> str:
    return ("this pool's blocks take their work over the Academy exchange, and hpc-bridge holds no consent of the "
            f"user's to it: {login_gate.SIGN_IN}, then open the campaign again")


def _block(app: AppCtx, uec: Mapping[str, Any]) -> tuple[resources.Size, resources.PartitionShape | None]:
    """What one block asks of the scheduler, as the session's block does (`counterpart_driver._spec`). Where the config
    leaves it open whether a block has its node to itself, a slice that was asked for stays a slice, and a Slurm job
    asks for a whole node; on PBS (`whole_node` None: a queue nobody described) no placement is asked for, and the
    queue's own default decides, as the terms say. Without CPUs of its own, a block asks for the config's, or for those
    of the queue's nodes: the terms count a node."""
    size, shape = terms.block_size(app, uec)
    if size.whole_node is None and size.wire_slice:
        size = replace(size, whole_node=False)
    elif size.whole_node is None and not sched_of(app).has_select:
        size = resources._whole(1, shape, size.gpus)
    if size.cores is None:
        size = replace(size, cores=resources._int(uec.get("cpus_per_node")) or (shape.cores if shape else None))
    return size, shape


def _spec(app: AppCtx, rec: Record, wall: float) -> sched_jobs.Spec:
    """One block as the scheduler is asked for it: the size and the rate of the campaign's terms."""
    uec, said = pool_terms.uec_of(rec), pool_terms.terms_of(rec)
    if said is None:
        raise RuntimeError(f"campaign {rec['id']}'s terms cannot be read, so its blocks' charge is not known")
    size, shape = _block(app, uec)
    cost = float(said.rate) * resources.billed_hours(wall, said.min_charge_h)
    return sched_jobs.Spec(
        command="", session_id="", account=said.account, partition=said.partition, nodes=1, whole_node=size.whole_node,
        cores=size.cores, memory_gb=None if size.memory_default else size.memory_gb, gpus=size.gpus, walltime_s=wall,
        tasks=1, throttle=None, array=None, depends=[], rate=float(said.rate), per_task=cost, worst_case=cost,
        basis="a block of the campaign's pool", min_charge_h=said.min_charge_h, shape=shape, unit=said.unit,
        place=resources.slice_place(1, shape) if size.whole_node is False else None, select=uec.get("select_options"))
