"""What the work queue (`hpc_bridge.work_queue`) asks of the place its rows run: the seam between the one engine and
each kind of slice (vault `Modules/pool_backend.md`).

What it is: the queue owns the record (the ledger's rows, the lease, the campaign's states), the pass, chunking, and
every settlement and pause. A backend owns the slice: what may go out now, how a task is sent and read, what became of
one no answer came for, and how the slice ends. There are two sizes of backend:

- `RowBackend`: runs rows on a slice somebody else opened and ends. The session's own compute block is one
  (`hpc_bridge.session_block`): `stop_endpoint` ends it, never the queue.
- `PoolBackend`: a `RowBackend` that also plans, opens, reads and ends a pool of blocks of its own, for a campaign:
  `hpc_bridge.parsl_pool` (an endpoint hpc-bridge stood up over SSH), `hpc_bridge.counterpart_pool` (scheduler jobs of
  hpc-bridge's own) and `hpc_bridge.mep_pool` (a facility's).

How it works:

- **The backend answers, the queue acts.** `room` returns `Room`, `Wait` or `Pause`; `read` and `recover` return
  `Answer`s; `look` returns `Verdict`s. A backend may write what it learns of its own slice (a block's workers, its
  measure, its steward's words), never a row's state and never a batch's or a campaign's. So no backend imports the
  queue, and `hpc_bridge.backends` alone chooses one.
- **`send` only enqueues.** It is called under `app.lock`, so no stop can come between a row's reservation and its send.
  A backend that must wait on a network hands the task to a sender of its own and returns a `Handle` at once.
- **A task is found again by its `key`**, which its output or its result file names, after a restart that lost its
  handle, whether or not the service's own id for it was ever recorded.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple, Protocol

from .context import AppCtx, ShapeRuntime
from .models import BlockLeft, CampaignTerms, CancelResult, EndpointStatus
from .row_engine import Slot, TaskReport
from .sizing import BlockMeasure, Proposal

if TYPE_CHECKING:
    from .stewards import Prepared

Record = dict[str, Any]   # a ledger row: a batch's, or a campaign's


def uec_hash(rt: ShapeRuntime | dict[str, Any]) -> str:
    """The identity of the block request a task goes out on (its user endpoint config: on SSH its `hpcb_block` token
    makes each confirmation unique) — what a stop or a reap retires."""
    uec = rt if isinstance(rt, dict) else rt.user_endpoint_config
    return hashlib.sha256(json.dumps(uec, sort_keys=True, default=str).encode()).hexdigest()[:24]


# ---- what is out -----------------------------------------------------------------------------------------------------

class RowRef(NamedTuple):
    """One attempt of one row."""

    batch_id: str
    idx: int
    attempt: int


class Handle(Protocol):
    """A task out, as this process holds it: a Globus Compute future is one. The service's id for it (`task_id`) may
    come later than the send, so it is read with getattr, at each pass."""

    def done(self) -> bool: ...
    def cancelled(self) -> bool: ...
    def exception(self) -> BaseException | None: ...
    def result(self) -> Any: ...
    def add_done_callback(self, fn: Callable[[Any], object], /) -> object: ...


@dataclass
class Sent:
    """One task out: its rows, its handle, and what its backend keeps of it (`note`: the block it went out on, …).
    `noted`: the service's id for it is on the record."""

    key: str
    rows: tuple[RowRef, ...]
    handle: Handle
    note: Any = None
    noted: bool = False


@dataclass
class Queue:
    """This process's live part of one queue: a batch on the session's block, or a campaign and all its batches. The
    record is the ledger's; what is here is lost with the process, and `recover` makes up for it."""

    id: str
    backend: RowBackend
    sent: dict[str, Sent] = field(default_factory=dict)
    # rows in flight on the record that the backend was never given: a pass a busy ledger cut off leaves them here, and
    # the next one gives them back
    unsent: set[RowRef] = field(default_factory=set)
    names: dict[str, set[str]] = field(default_factory=dict)   # batch id -> its rows' placeholder names
    groups: set[str] = field(default_factory=set)              # task groups on the record
    waiting: str | None = None                                 # why nothing is admitted now, for the answer
    held_by: str | None = None      # the other queues whose tasks fill the slice while this one is refused slots
    busy_streak: int = 0            # how many rows in a row found no free slot on their node (`slot_busy`)
    # the user's yes covers the slice's NEXT block while the one in front cannot take a row (`RowBackend.next_block`)
    next_block: bool = False
    last_recover: float = 0.0
    last_unsent: float = 0.0
    last_end: float = 0.0
    # one pass at a time: the background loop's and a tool call's
    passing: asyncio.Lock = field(default_factory=asyncio.Lock)
    wake: asyncio.Event = field(default_factory=asyncio.Event)   # ends the loop's rest early; it alone waits on it
    loop: asyncio.Task[None] | None = None


# ---- what a backend answers ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Room:
    """Rows may go out: at most `window` tasks at once. `slot`: what each row holds of its node (None: a whole worker).
    `check_left`: each row starts only while its block has the row's own bound left, which the row's wrapper checks
    (False: the slice sees to it itself).
    `record`: what the backend worked out for the queue's own record (a size, an environment), which the queue writes
    before anything else; so in `Wait` and `Pause` too."""

    window: int
    slot: Slot | None = None
    check_left: bool = False
    record: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Wait:
    """Nothing goes out now, and nothing is asked of the user: the next pass looks again."""

    why: str | None = None
    record: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Pause:
    """Admission stops until the user acts: their yes, or a size for the rows (`sizing`, with what a pilot proposes)."""

    why: str
    sizing: bool = False
    proposal: Proposal | None = None
    record: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NearEnd:
    """A block with too little walltime left for a row: its job, where it said, and the seconds it had."""

    job: str | None
    left_s: float


@dataclass
class Answer:
    """What came back of one task. `key`: the task the output itself names, where it does. `reports`: the rows that ran.
    `unstarted`: the rows it never started, which go back to the backlog unrun; `near_end`: since their block was too
    near its end for them. `refused`: it reached a block it was not sent to and ran nothing; `refusal_job`: that block's
    job, where it said one; `refusal_why`: why the block it was sent to is gone, where the refusal shows that. `error`:
    the service's own word that the task failed; `lost`: that word names a worker or manager that died, so its rows had
    started; `outlived`: their block ran on after them. `shell`: what a task that is one row's command gave, as (exit
    code, stdout, stderr). `pause`: what the answer means for admission, once its rows are settled. All a backend has to
    `learn` from it is in it, so an answer read twice, or beside others, says the same."""

    key: str | None = None
    reports: list[TaskReport] = field(default_factory=list)
    unstarted: list[int] = field(default_factory=list)
    near_end: NearEnd | None = None
    refused: str | None = None
    refusal_job: str | None = None
    refusal_why: str | None = None
    error: str | None = None
    lost: bool = False
    outlived: bool = False
    shell: tuple[int | None, str, str] | None = None
    pause: Pause | None = None


@dataclass
class Recovered:
    """What `recover` found of tasks this process holds no handle for. `answers`: by key, of those it was asked for and
    of those it can tell were never sent. `strays`: answers of tasks the record names nowhere, each with the service's
    id for it; its rows are the ones its `key` or its reports name.
    `failed`: failures of such tasks, which name no row. `pending`: one of them has not answered, so absence proves
    nothing yet. `complete`: every task the service could know of was accounted for, so a row still without one was
    never sent as far as the record can tell. `read_all`: the service answered everything it was asked; after a read
    that failed, a task without an answer may have one there."""

    answers: dict[str, Answer] = field(default_factory=dict)
    strays: list[tuple[str, Answer]] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    pending: bool = False
    complete: bool = False
    read_all: bool = False


@dataclass(frozen=True)
class Verdict:
    """The slice's own evidence about rows out (the scheduler says their block ended): settled `lost`, or sent again
    where the batch is idempotent. `unheld`: rows whose send was never confirmed, on a block that ended: whether they
    ran stays unknown, so they keep their state, and hold a stop no longer. `pause`: what it means for admission."""

    rows: tuple[RowRef, ...]
    why: str
    pause: Pause | None = None
    unheld: bool = False


@dataclass(frozen=True)
class SliceFacts:
    """What this process knows of the slice now, for the answers. `job`: the block rows run on; `workers`: that block's;
    `left_s`: its walltime left; `seen_at`: the first evidence that a block started; `groups`: the task groups its
    sends went out in; `watching`: a block that ended may still start another for a task that was out on it, or rows it
    left wait for a read of their results, so the pass goes on; `unread`: those rows, which are on no live block."""

    job: str | None = None
    workers: int | None = None
    left_s: float | None = None
    seen_at: float | None = None
    groups: tuple[str, ...] = ()
    watching: bool = False
    unread: frozenset[RowRef] = frozenset()


@dataclass(frozen=True)
class NextBlock:
    """The block the user said yes to after the one in front was asked for. `receipt`: the answer that asking gave.
    `after`: the job of the block it follows. `pause`: it could not be confirmed. `record`: as `Room.record`."""

    receipt: EndpointStatus
    after: str | None = None
    pause: Pause | None = None
    record: Mapping[str, Any] = field(default_factory=dict)


# ---- a pool: what it would be, and how it ends -----------------------------------------------------------------------

@dataclass(frozen=True)
class PoolSpec:
    """open_campaign's `pool`, checked (`work_queue.parse_pool`)."""

    max_blocks: int
    walltime: str
    walltime_s: float
    task_walltime_s: float
    drain_period_s: int
    partition: str | None = None
    account: str | None = None
    nodes: int = 1
    cores: int | None = None
    memory_gb: float | None = None
    gpus: int | None = None
    whole_node: bool | None = None
    workers_per_node: int | None = None
    max_idletime: float | None = None

    def asked(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if v is not None}


class PoolRefusal(Exception):
    """A pool that cannot be opened: `reason` (invalid, unbounded, …) and the text."""

    def __init__(self, msg: str, reason: str = "invalid") -> None:
        super().__init__(msg)
        self.reason = reason


class PoolBusy(Exception):
    """A pool that cannot be opened just now, nothing wrong with it: the user's yes is kept (`reason`, and the text)."""

    def __init__(self, reason: str, msg: str) -> None:
        super().__init__(msg)
        self.reason = reason


@dataclass
class PoolPlan:
    """What a pool would be: its config, its terms (the worst case among them), and how the answers say it. `config` is
    the backend's own and opaque to the queue."""

    spec: PoolSpec
    config: Any
    terms: CampaignTerms
    rate: float
    min_h: float | None
    idle_s: float
    workers: int | None
    account: str | None
    partition: str | None
    deadline: float
    unit: str
    shown: dict[str, Any] = field(default_factory=dict)   # what it would send, as the ask shows it
    life: str = ""                                        # how each block lives and ends
    binds: str = ""                                       # what the envelope binds
    own: str = ""                                         # what makes the pool its own, by its name
    no_abort: str = ""                                    # why cancel(…, "abort") cannot end it; "" where it can


@dataclass
class OpenPool:
    """A pool ready to be recorded: its config as sent, its block request (`token`: what makes it its own), and its
    steward's placement."""

    wire: dict[str, Any]
    token: int
    steward: Prepared | None = None


@dataclass
class Ended:
    """What `end` said: its own words, what it found that the campaign's record keeps (`record`), and whether what it
    was told to end turned out to be something else, left alone (`stale`). `cancelled`: each job a steward's `end()`
    was accepted for -> (the agent, when it answered). `went`: "sent", "maybe" (no answer came back, so it may have
    run) or "none" (it was never sent). `changed`: not sent, since the session's endpoint is not the one the call
    started on: the refusal."""

    said: str
    record: Mapping[str, Any] = field(default_factory=dict)
    stale: bool = False
    cancelled: dict[str, tuple[str, float]] = field(default_factory=dict)
    changed: Exception | None = None
    went: Literal["sent", "maybe", "none"] = "none"


@dataclass
class Listing:
    """What of the pool can still bill, as the slice reads it. `ok`: it was read. `jobs`: its blocks still listed.
    `quiet`: nothing is left that could start another block (never True where nothing here can tell); `unproven`: why
    not, where its jobs are gone. `busy`: what of it is still there beside its jobs (what starts them).
    `said`: why it was not read. `answers`: what was read on the way of chunks still out, by their keys."""

    ok: bool
    jobs: list[str] = field(default_factory=list)
    quiet: bool = False
    unproven: str = ""
    busy: str = ""
    said: str = ""
    answers: dict[str, Answer] = field(default_factory=dict)


# ---- the protocols ---------------------------------------------------------------------------------------------------

class RowBackend(Protocol):
    """A slice that runs rows. One instance per `Queue`, with what this process knows of the slice. A method with a body
    is one that only some slices answer: the others inherit it."""

    name: ClassVar[str]

    # -- admission (sync, under app.lock) --
    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        """What may go out now, of the batch or campaign `rec`: the slice is up, confirmed and not retired, has
        walltime left for a row, and is measured where the rows are sized."""
        ...

    def config_hash(self) -> str:
        """The identity of the block request tasks go out on: what a stop retires, and the reservation checks."""
        ...

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        """Enqueue one task. Raises where it was certainly not sent: its rows go back."""
        ...

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        """A task is no longer out here, however it ended: what was counted for it is given back."""
        ...

    def let_go(self, app: AppCtx, q: Queue) -> None:
        """Another server runs this queue from now on, and collects what is out. A slice that counts its work here goes
        on counting what is still out on it, until it ends."""
        ...

    # -- what came back --
    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        """A task's result. `sent` None: pulled after a restart, so which block it went out on is not known."""
        ...

    def failure(self, exc: BaseException) -> Answer | None:
        """A handle's exception. None: the channel failed here, not the task, which may still run: its rows keep their
        slots and `recover` finds them."""
        ...

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        """What a task's answer says of the slice: its job, its workers, its walltime left. Told again where the ledger
        was busy, so telling it twice changes nothing."""
        ...

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        """Tasks this process holds no handle for. `known`: by the service's ids (id -> key). With none, those the
        record names nowhere: every task of the queue whose id is not `recorded`, in its task `groups` where the slice
        has any, else wherever it keeps them. (`recorded` is asked once they are listed: a call of the user's may
        record one meanwhile.) A slice with groups, and none on the record, has nowhere to look: not `complete`. Only
        reads. None: it had nothing to look with, and asked nothing."""
        ...

    def look(self, app: AppCtx, q: Queue, rec: Record) -> AsyncIterator[Verdict]:
        """The slice's own evidence about what is out, and its housekeeping, at its own pace: what the scheduler says of
        a block that ended, its stewards' mailbox. Each verdict comes as soon as it is known, and the queue settles it
        before it asks for the next: what the slice did just before it (its work kept counted) and the settlement have
        no await between them, so no call of the user's sees one without the other. Never called where the caller's
        time is short."""
        ...

    async def next_block(self, app: AppCtx, q: Queue, rec: Record) -> NextBlock | None:
        """Ask for the block the user already said yes to (`Queue.next_block`), once the one in front can take no more
        rows and nothing of ours runs on it. None: nothing was asked for. The background loop's and a resume's, since it
        may take minutes."""
        return None

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        """The background loop's alone, since it may take minutes, and only while the record admits rows (for a pool:
        and one waits, so that opening a campaign starts nothing): bring the slice to where they can run (check a
        block that is starting, start a server on its nodes). None: go on; `room` says whether it is up yet."""
        ...

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        """Tell a cancelled batch's rows that are out to stop (its CANCELLED marker, in `results_dir`, the batch's own
        directory). None: told; else why not."""
        ...

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        """Every block of the slice that can still bill, until when, and what ends it."""
        ...

    def facts(self) -> SliceFacts:
        """What this process knows of the slice now."""
        return SliceFacts()

    def measure(self, app: AppCtx, rt: ShapeRuntime | None = None) -> BlockMeasure | None:
        """The slice's nodes as measured from inside: what the rows' sizes are worked out against. `rt`: the block to
        measure, where it is not the slice's own (a batch resumed on another). None: the rows take the slice's size,
        never one of their own."""
        return None

    def shares_worker(self, rt: ShapeRuntime | None) -> bool:
        """Whether its tasks run on the one worker that `rt`'s own commands need."""
        return False

    def frees_unknown(self, app: AppCtx) -> str:
        """What frees the slot of a row of unknown fate (its submit failed, and it may still run), as a sentence for
        the batches that share the slice's window with it. "": they share none."""
        return ""

    def passed(self, app: AppCtx, q: Queue) -> None:
        """A pass over the queue is done: what the slice kept only for tasks that were out can go once none is."""
        return

    def close(self) -> None:
        """This process is done with the queue. A task not handed to the service yet is never sent."""
        ...


class PoolBackend(RowBackend, Protocol):
    """A slice of blocks of a campaign's own, from its terms to its end."""

    # whether an empty, quiet listing proves the pool is gone. False (a facility endpoint: nothing there reads the
    # scheduler): the campaign is `draining` until its deadline, never `down`
    proves_end: ClassVar[bool]
    starter: ClassVar[str]   # what starts its blocks, as the answers name it
    # how long after the last send a task may still be on its way to the slice, and start a block there again: an abort
    # is `down` only past it. 0: a task is there once `send` returned
    SEND_GRACE_S: ClassVar[float] = 0.0
    # whether its blocks end when the endpoint it was opened on is torn down. False: they are jobs of their own. Its
    # campaign is then of its facility, not of that endpoint (any endpoint there with a login channel reads and ends
    # them), and a teardown asks whether to end them or let them finish. Recorded with the campaign as it opens
    # (`Ledger.add_campaign`'s `untied`)
    tied_to_endpoint: ClassVar[bool] = True
    # whether each of its blocks is a ledger row the meter reads (`Ledger.reserve_block`): what the campaign spent is
    # then the sum of its blocks' (`governance.campaign_spend`), and its close leaves a block still up to its own row
    # (`governance.close_by_blocks`). False: a campaign is charged its whole worst case when it closes
    meters_blocks: ClassVar[bool] = False

    async def takes_pools(self, app: AppCtx) -> PoolRefusal | None:
        """Whether a pool can run here at all (the endpoint's template was read and carries a pool's keys)."""
        ...

    def why_no_abort(self, app: AppCtx) -> str | None:
        """Why an envelope's `at_deadline: "abort"` cannot be kept for a pool here, or None where it can."""
        ...

    def plan(self, app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
        """The pool's config and terms, its worst case to `deadline`. Runs off the event loop. Raises PoolRefusal."""
        ...

    async def prepare(self, app: AppCtx, plan: PoolPlan, campaign_id: str, taken: frozenset[int]) -> OpenPool:
        """The pool as it will be sent, none of the tokens `taken`. Starts no block. Raises PoolRefusal, or PoolBusy."""
        ...

    def why_no_end(self, app: AppCtx, rec: Record) -> str | None:
        """Why nothing here can end or read this pool now, or None when `end` and `listing` can."""
        ...

    async def end(self, app: AppCtx, rec: Record) -> Ended:
        """End the pool's blocks and whatever would start more, its own only."""
        ...

    async def withdraw(self, app: AppCtx, rec: Record) -> None:
        """The endpoint goes, and the campaign is kept, paused: cancel its blocks that have not started, since nothing
        would run on them. What cannot be cancelled stays on the record. Nothing, for a pool whose blocks end with its
        endpoint."""

    async def listing(self, app: AppCtx, rec: Record) -> Listing:
        """What of the pool can still bill: the evidence a `down` needs."""
        ...

    def spared(self, rec: Record) -> tuple[str | None, int | None]:
        """What the release of the session's own block must leave alone for this pool: the id of what starts its blocks
        and its block request. (None, None): that release cannot reach it."""
        ...

    def over_by_clock(self, app: AppCtx, rec: Record) -> bool:
        """Whether a campaign that admits nothing and holds no row is over once its deadline passes, with no listing:
        nothing here could read its blocks."""
        ...

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        """What a campaign's status says of its pool, each sentence after a space: how its blocks end, the jobs of it
        still `listed`."""
        ...

    def cancel_answer(self, app: AppCtx, rec: Record, mode: str, holding: int, dropped: int,
                      ended: Ended | None) -> CancelResult | None:
        """The answer to a cancel where the slice's own differs from the queue's. `ended`: what `end` did; None where
        nothing here could end the pool when the cancel began (an abort of an open campaign is refused then, and nothing
        was changed). None: the queue's."""
        ...

    def ended_words(self, ended: Ended) -> str:
        """What ending the pool did, for the queue's own answer to an abort."""
        ...

    def stop_answer(self, app: AppCtx, st: EndpointStatus, recs: Sequence[Record],
                    choice: str | None) -> EndpointStatus:
        """A stop's answer `st` with the campaigns `recs` in it that the stop only drained, since nothing here proves
        their end (`proves_end`). `choice`: the user's answer for the campaigns, if the stop had one."""
        ...
