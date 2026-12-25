"""The server's runtime state (split step 1, 2026-09-03): data plus the derived reads on it
(`_supported_shapes`, `_no_facility_bound`, `_idle_release_s`) — and the bound facility read through its typed seams
(`facility_caps`, `facility_meta`, `facility_uep`, `facility_ssh`, `sched_of`: facility.base, sched_adapter).

`AppCtx` is what every tool call works on: a view of the session (`SessionState`) from one of the facilities it is
bound to (`facility_manager.FacilityContext`). A `ShapeRuntime` per resource shape carries that shape's Executor,
warmth/canary state and spend clock; a `TaskHandle` is a dispatched command still running past the sync-wait. The
behaviour that mutates these lives in the modules above this one; `server` re-exports these names, so `from
hpc_bridge.server import AppCtx` keeps working.
"""
from __future__ import annotations

import asyncio
import copy
import secrets
from collections import deque
from collections.abc import Awaitable, Callable, Collection
from concurrent.futures import Future
from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Any, Literal, Protocol

from . import config as _config
from .block_runner import BlockDriver, BlockRunner, Gone
from .catalog.entry import CatalogEntry
from .facility.base import (
    Facility,
    FacilityCapabilities,
    FacilityMeta,
    SshGateway,
    UepContract,
    capabilities_of,
    meta_of,
    ssh_of,
    uep_of,
)
from .facility_manager import FacilityContext, FacilityManager
from .issue_report import RECENT_KEPT, RecentCall
from .login import LoginFlow
from .models import FacilityDetails, ShellOutcome, Submission
from .profile import Profile
from .reconciler import Reconciler
from .runner import CanaryResult, GlobusRunner
from .sched_adapter import SchedulerAdapter, adapter_for
from .session_shell import Guard

DEFAULT_SHAPE = "compute"


@dataclass
class Block:
    """The block a shape's spend clock is on, as hpc-bridge knows it (`ShapeRuntime.block`). A reap, a rejected
    submission or a switch starts a fresh one. The record is the block's identity: evidence gathered on it (a task's
    result, a batch row's, a pilot probe's reading) keeps the record it was gathered on, and is proof of life for that
    block only (`warmth._same_block`)."""

    # When a worker of the block last answered (a check, a task's result): the warm trust a call skips its check on.
    # Voided alone by a failed dispatch or check, which keeps the block's identity (warmth._void_warm).
    warm_confirmed_at: float | None = None
    # When the block started, for its walltime: its job's start as the scheduler reports it where the check that first
    # confirmed it read one (`scheduler_start`), else that check's answer.
    since: float | None = None
    # The block's job's start as the scheduler reports it (warmth._scheduler_start: the end the check that first
    # confirmed the block read from inside it, less its walltime), when that check read one: its age (`since`) and its
    # spend clock count from it. None: both count from that check's answer, so the worker's start-up before it is not
    # in session_spend (the billed sweeps of 2026-12-12: every personal route's meter read under its bill by that).
    scheduler_start: float | None = None
    # The scheduler job id the block's canary reported when it was first confirmed warm (None: unknown).
    job: str | None = None
    # When this block first went 'provisioning' (cleared on warm, at a terminal verdict and at a new block request) —
    # the grace clock for the #32 pilot-rejection hint, so a not-yet-visible pilot during a normal cold start isn't
    # cried as rejected. The block's own: a fresh block never inherits an earlier one's (#19's class).
    cold_since: float | None = None
    # The block's last proof of life when something voided warm_confirmed_at (a failed dispatch or check, a runner
    # rebuild) without finding it gone: the idle clock and the billing bound keep counting from it (warmth._void_warm).
    last_proof_at: float | None = None
    # Where the spend clock stopped while the block kept its identity (not found gone): a terminal verdict, a failed
    # check with no idle window to bound a hold, the manager offline, an orphaned task, a runner rebuild, an error. If
    # that block answers again, its clock resumes from here, so the gap is billed (cost._bank_warm_interval records it;
    # warmth._provision resumes it).
    clock_stopped_at: float | None = None
    # The envelope's reservation made for THIS block (governance.block_admission, bound by bring_up._ensure_up_once once
    # the confirmation's terms are applied): the only one its job is linked to (governance._link_block). A reap, a
    # rejection or a switch starts a fresh Block, so a reservation never stands for a later block (review round 3 of the
    # 2026-12-06 sweep fix: a closed envelope's was moved onto one).
    reservation: str | None = None
    # Its number among the blocks the user's yeses asked for here (cost.start_clock, `AppCtx.blocks_open`). 0: no yes
    number: int = 0
    # Our work out on THIS block: calls still inside their sync-wait (`waiting`, counted with ShapeRuntime.inflight)
    # and batch rows (`rows`, with ShapeRuntime.batch_inflight). Only these vouch for it without a check
    # (warmth._confirm_worker); the runtime's counts beyond them went out on an earlier block
    # (warmth._earlier_block_work).
    waiting: int = 0
    rows: int = 0
    # The last check a worker of THIS block answered: what a first confirmation dates the block by and takes its job
    # from (warmth._provision) — never a check another block answered (the runtime's `last_canary` may be one).
    answer: CanaryResult | None = None
    # The block's request went to a compute user endpoint of its own (warmth._fresh_block): no work of an earlier block
    # waits there, so its check never queues behind any (warmth._billed_behind).
    own_endpoint: bool = False
    # The failed check of THIS block whose submit command may have queued its job — it exited 0, printed a job receipt
    # or timed out (runner.may_have_queued; #212): the confirmation stands for that job and no further check is sent on
    # it (warmth._confirm_worker: another would submit another job); the answers say so (bring_up._cold_verdict). A stop
    # (the shape goes) or a switch (a fresh Block) ends it.
    may_be_queued: CanaryResult | None = None
    # D9's clock (warmth._billed_behind): where it was started, at the confirmation (set once: a clock banked and
    # started again meanwhile is never dated back twice), and — once the earlier work it ran for has ended — the
    # latest the block that work ran on could idle to, where it is banked. `behind_held`: that work as the last call
    # found it out (warmth._earlier_block_work: poll handles, let-go rows, and runtimes whose calls or rows were out),
    # which says how late it can have ended (warmth._work_ended_by). A poll handle in it stays out until its own end,
    # whatever lets go of it meanwhile (a poll that found the endpoint offline).
    behind_from: float | None = None
    behind_until: float | None = None
    behind_held: list[Any] = field(default_factory=list, repr=False, compare=False)
    # What runs this block: None for Parsl's (a pilot job the user endpoint submits), else the driver of the scheduler
    # job hpc-bridge submits for it (block_runner). Decided once, where the block's request is made
    # (warmth._fresh_block), so a block keeps its kind while it lives, and the next yes decides again.
    driver: BlockDriver | None = field(default=None, repr=False, compare=False)

    def over(self) -> Gone | None:
        """Its job has ended, as its own driver knows. None for a Parsl block: only a check tells there."""
        return self.driver.gone() if self.driver is not None else None


def block_now(rt: ShapeRuntime | None) -> tuple[Literal["warm", "cold", "provisioning"], str | None]:
    """The state and the scheduler job an answer gives for a shape's block when it names the block without a check. A
    Parsl block is said warm for as long as its runtime exists; one with a driver is queued until its node answered,
    and gone once its job ended."""
    if rt is None or rt.block.over() is not None:
        return "cold", None
    if rt.block.driver is None or rt.block.job is not None:
        return "warm", rt.block.job
    return "provisioning", rt.block.driver.native


@dataclass
class LetGoRow:
    """A batch row of ours still out on the endpoint when another server took its batch's lease (live_work.let_go): the
    lease holder collects it, and it still runs on the block it went out on — so it is work on that block, an earlier
    block's after a reap (warmth._earlier_block_work), and holds off the block's idle presumption
    (warmth._no_idle_block) until it ends: its own future resolves, or the ledger's row for its attempt is settled
    (warmth._let_go_ended). No time ends it: a row queued behind a relaunched block runs past any bound guessed for it
    (review round 4 of the spend clock, N8)."""

    block: Block = field(repr=False, compare=False)
    future: Any = field(repr=False, compare=False)   # its handle (`pool_backend.Handle`)
    endpoint_id: str | None = None
    batch_id: str = ""
    index: int = 0
    attempt: int = 0


@dataclass
class BlockClock:
    """What the session's evidence has counted for one compute block, by its reservation's id (`AppCtx.block_clocks`):
    the block's own share of the spend clock, which `spend_view.write_clocks` puts on that reservation's ledger row at
    each answer. Everything that adds to the runtime's clock adds here too (`cost.accrue`). A yes that got no row has
    one as well, under an id no row has (`cost.start_clock`): it is written nowhere, and keeps that block's job off the
    rows of the others (`spend_view._no_row`)."""

    nodes: int = 1
    metered: bool = False        # its facility's scheduler can be read (an SSH endpoint): that settles the row
    hours: float = 0.0           # node-hours counted so far, less the interval still running
    seen: bool = False           # its clock has started: it billed, and never reads 0 (cost._MIN_BILLED_S)
    job: str | None = None       # its scheduler job, once a worker said it
    # How this session let go of it (None: it is still the runtime's block): "released" — the scheduler confirmed it
    # gone —, "left" — it may run on: counted to the latest it can —, "gone" — it ended by itself —, or "refused" — the
    # scheduler refused its submission, so no block came of it.
    ended: str | None = None
    until: float | None = None   # when its hours end (monotonic): it idled out before anyone looked, say
    endpoint_id: str | None = None   # the endpoint it was asked for on, once known: whose releases may have ended it
    # The scheduler jobs its own may be among: every one a release there has cancelled since the yes, and the pilot a
    # probe saw there but could not tell for its own (`SeenPilots.exact`). Once its own is known, those its engine may
    # have started in its place (spend_view._add_replacements)
    maybe: tuple[str, ...] = ()
    # The jobs (base ids) the release that cancelled them listed as not started: nothing else says so (cost)
    waiting: frozenset[str] = frozenset()
    # Something shows that a block of it may have run, and nothing names its job: a release there may have gone out and
    # its answer was lost (it may have cancelled one), or our check ran after the block was let go of
    unread: bool = False
    checks: tuple[Any, ...] = ()   # the checks (futures) still queued when it was let go of: one that runs has a block
    gone: bool = False           # a stop, or a teardown's release, saw nothing of it left there
    queued: bool = False         # let go of with our check still queued there: a block may yet start for it
    settled: bool = False        # its row says how it ended: nothing more is written


@dataclass
class LeftBehind:
    """A block D9's clock was running on (warmth._billed_behind) when a re-bind, a switch or a facility endpoint's stop
    or detach let go of it (warmth._leave_block), its earlier work still out. Nothing has answered on it, and that work
    is out where its check went, so it may bill on there: its clock runs on here — from `since`, over `nodes` — until
    that work has ended (`work`: what `Block.behind_held` held, each read by its own evidence), when it is banked into
    the session's spend to `idle` and the release margin after that end, as a block left is banked to its latest end
    (warmth._settle_left_behind; review round 4 of the spend clock, N9: it was banked at the leave). `job`, `scheduler`
    and `no_stop` say how the user can end it themselves where nothing here can."""

    since: float
    nodes: int
    work: list[Any] = field(repr=False, compare=False)
    idle: float | None = None
    endpoint_id: str | None = None
    job: str | None = None       # the block's scheduler job, when known
    scheduler: str = "slurm"
    # no stop of ours ends it: let go of on a facility endpoint (no cancel channel), or its endpoint torn down since
    # with the release not confirmed (stopping._finish_teardown; review round 6)
    no_stop: bool = False
    reservation: str | None = None   # the block's ledger row: its clock runs on there too (`BlockClock`)


@dataclass
class Reap:
    """Why a shape's block is presumed or known gone (`ShapeRuntime.reap`; warmth._mark_reaped). A confirmation clears
    it."""

    # The reason (None: not reaped).
    why: str | None = None
    # The agent has been handed that reason once: the call that detects a reap always answers needs_confirmation, even
    # if it carried confirm_spend=True, so the user is asked AFTER learning of the reap.
    told: bool = False
    # The reap was found by a check (a task), which may already have asked for a new block.
    kicked: bool = False


@dataclass
class Switch:
    """A partition, account, size or walltime switch on a block spend was confirmed for (`ShapeRuntime.switch`;
    warmth._repoint):
    that confirmation covered the old terms' block only, so the switch drops it and the next start asks again. A
    confirmation clears it. (A block the old terms asked for that may still land is not tracked here: the check that
    asked for it is — the old runner's SentCheck, which the endpoint keeps when the switch retires that runner.)"""

    # The (partition, account, size, walltime) the confirmation covered (terms.block_key; the size is terms.size_key's).
    terms: tuple[Any, ...] | None = None
    # On a facility endpoint, the block or check the switch left billing, to name.
    left: LeftBlock | None = None
    # A switch while spend was asked anyway (a reap): the terms the reap was on. The re-ask says the terms changed since
    # while they differ from these — back on them, the block the reap found is that confirmation's again.
    reap_terms: tuple[Any, ...] | None = None
    # The old terms' block had a driver of its own (`Block.driver`): hpc-bridge ends it (`FacilityContext.leaving`),
    # and the call that switched says what became of it.
    ends: bool = False
    # The switches moved the block's size: the re-ask says "partition, account or size" even when the terms are back to
    # the confirmed ones.
    size_moved: bool = False
    # The same for the block's walltime: "…, account or walltime".
    walltime_moved: bool = False
    # On an SSH endpoint: whether the old terms' block had come up (a worker answered on it: then it idle-releases after
    # its last task), and the pilots last seen for it.
    left_up: bool | None = None
    left_pilots: SeenPilots | None = None


@dataclass
class Presumed:
    """An idle presumption can come while the block is still up (an endpoint on a slower scaling pass;
    `ShapeRuntime.presumed`): that block's age, job id, the latest it could have lived, and where the presumption
    stopped its spend clock — so the block that answers next is dated and billed right (warmth._provision)."""

    since: float | None = None
    job: str | None = None
    until: float | None = None
    billed_until: float | None = None


@dataclass(frozen=True)
class Rejection:
    """A shape's block submission that failed (one block; `ShapeRuntime.rejection`, set by warmth._void_rejected). The
    re-ask says why (notices.spend._reask_prefix), and a stop expects no pilot from it (stopping._stop_endpoint)."""

    cause: str
    partition: str | None   # the terms it was on
    account: str | None
    by_scheduler: bool      # the scheduler REJECTED those terms (False: it failed before the scheduler answered)
    size: tuple[Any, ...] | None = None  # what it asked for (terms.size_key): the re-ask tells a changed size
    walltime: str | None = None          # its walltime (an over-long one is refused too; None: not recorded)


@dataclass
class ShapeRuntime:
    """Warm/canary/spend state for ONE resource shape (its own Executor + AMQP sub)."""

    user_endpoint_config: dict
    runner: BlockRunner | None = None
    # The spend clock: when the block's current warm interval began (None: not billing now; cost._bank_warm_interval).
    warm_since: float | None = None
    # Node-hours this shape's blocks were held on the spend clock (banked warm intervals); the charge factor prices
    # them when the session's spend is read (cost._total_session_spend).
    spend_accrued: float = 0.0
    last_canary: CanaryResult | None = None
    # A host sleep was found since this shape's open poll handles last proved anything (warmth.note_wake): until each
    # is looked up by task id (warmth._prove_handles), an open handle is no proof the block is up — its future may be
    # pending on a result stream the sleep ended, for a block that ended during it (review round 2, S3).
    handles_unproven: bool = False
    # Set when user_endpoint_config changed under a live runner (e.g. a new partition): the
    # cached Executor captured the old config at build time, so _runner_for must rebuild it.
    runner_stale: bool = False
    # A recorded NO-ACCOUNT refusal (the MEP could not map our identity). Sticky: later calls return
    # it without re-submitting — a rapid re-submit got a transient RESOURCE_CONFLICT from the web
    # service (live, 2026-09-03) that flipped the verdict back to 'allocating nodes…'. Cleared when the
    # runtime is dropped (re-bind/teardown) or a new login lands (_forget_identity_verdicts).
    no_account: str | None = None
    # Consecutive TRANSIENT dispatch refusals (RESOURCE_CONFLICT). One is a race; three in a row means
    # another session with the same Globus identity holds/starts this endpoint, or the manager is
    # wedged — the 'call again' hint must stop (a model sweep showed Sonnet retrying 7× on it).
    transient_conflicts: int = 0
    # Until when (monotonic) a conflict is not counted: a repair just made the endpoint start its user endpoints again,
    # and the service answers RESOURCE_CONFLICT while that start runs (warmth._repair_broken_env).
    conflict_grace_until: float | None = None
    # Deterministic spend floor: a scheduler compute shape may not start a block until spend is
    # explicitly acknowledged via ensure_endpoint_up(confirm_spend=True). It covers ONE block: it persists
    # while that block lives, is cleared on stop/reset when the shape state is dropped, and is cleared when
    # the block is reaped (idle-release, walltime, or found gone) or its partition or account is switched, so the NEXT
    # block is asked for again.
    spend_confirmed: bool = False
    # Swarm phase 2 (hpc_bridge.agents): WHERE that yes was said — the conversations (`Agent.consent`: `root:<root>`,
    # else the agent's id; "" the implicit agent) whose confirm_spend covers this block, reset by the confirmation that
    # follows a cleared `spend_confirmed`. A yes covers every agent of its conversation, never another conversation's
    # (calls._agent_not_covered, agents.yes_covers). Empty with `spend_confirmed` set: the implicit agent's (a yes set
    # directly, as before agents were told apart).
    confirmed_by: set[str] = field(default_factory=set)
    # The current block: its age, job, last proof of life and stopped spend clock (`Block`).
    block: Block = field(default_factory=Block)
    # Why the block is presumed or known gone, and whether the agent has been told (`Reap`).
    reap: Reap = field(default_factory=Reap)
    # What a partition, account or size switch since the last confirmation left (`Switch`). A confirmation clears it.
    switch: Switch = field(default_factory=Switch)
    # Bumped by a switch: the terms changed since. Read for wording only — a refused command's answer says the terms it
    # names are another block's, a confirmation's receipt names the switch, a yes after one is a new yes. What a task's
    # result vouches for is its `TaskHandle.block`, not this (a reap and a rejection bump no epoch).
    block_epoch: int = 0
    # A block an idle presumption may have left still up (`Presumed`).
    presumed: Presumed = field(default_factory=Presumed)
    # Synchronous dispatches in flight on this shape (run_shell / reset_session inside their sync-wait). They hold
    # no poll handle, yet they ARE the worker's work: a canary queued behind one is not evidence the block is gone.
    inflight: int = 0
    # …of which on blocks with a driver of their own (`Block.driver`): a command there belongs to its block's job, not
    # to this runtime's runner object, so it never holds back a new runner or a new block request (warmth._on_runner).
    driven: int = 0
    # Batch tasks of ours on this shape's block, admitted and not settled (batch phase 1, work_queue): work on the block
    # like a running task — warmth, the idle presumption and the stop's busy refusal count it.
    batch_inflight: int = 0
    # This shape's block submission failed (one block), and on what (`Rejection`). Set with the confirmation it voids
    # (warmth._void_rejected), cleared by the next confirmation.
    rejection: Rejection | None = None
    # Why the confirmation was dropped before anything started (warmth._provision): the block's size read again once the
    # endpoint's template was known differs from what the spend question named, or the block it was to go on with could
    # not be taken over. Cleared by a confirmation.
    unstarted: str | None = None
    # What the block held (resources.Size.key) as the user last saw it — the last spend question's terms, or the terms a
    # confirming call named itself (bring_up._ensure_endpoint_up): the confirmation covers that size and no other.
    question_size: tuple[Any, ...] | None = None
    # A pilot of this shape that ran and died before any worker answered: the pilot probe reported it FINISHED with an
    # exit status of its own (scheduler_ops.PilotProbe.dead; recorded by bring_up._ensure_endpoint_up). Cleared when a
    # worker answers a check (warmth._check_resolved) or the scheduler rejects a submission; a switch hands it to the
    # endpoint's pilot watch (warmth._repoint). NOT cleared by a fresh confirm_spend: a confirmation is the user's
    # assent, not news about the endpoint — the check those pilots were started for is still queued (the runner waits
    # on it again rather than sending another), so the next pilot is for the same check and likely dies the same way.
    dead_pilot: DeadPilot | None = None
    # When spend was last confirmed for this shape (time.monotonic()): a pilot that FINISHED and was submitted before it
    # is an earlier session's, not this block's (scheduler_ops._probe_pilots_over_login's `since_s`).
    confirmed_at: float | None = None
    # The same moment on the wall clock (time.time()): time.monotonic() stops while the machine sleeps (macOS, Linux),
    # so the confirmation's age the probe compares with the scheduler's submit times is the larger of the two.
    confirmed_wall: float | None = None
    # The pilots the last provisioning probe listed live for this endpoint (scheduler_ops.PilotProbe.live; recorded by
    # bring_up._ensure_endpoint_up on the block request it was for): so a switch or a reconnect can say what of it is
    # still queued or HELD — a held pilot never starts on its own, so it runs no task and never idle-releases. The
    # block's own pilot leaves it once a worker answers on it, and again when that block is found gone (a reap).
    pilots: SeenPilots | None = None
    # What the last pilot probe past the cold-start grace added to a still-cold block's answer, as (the block it was
    # about, when — time.monotonic() —, the words; "" when it could not tell, whether they quoted a refusal of these
    # terms — scheduler_ops.PilotProbe.refused — whose look with the stop's evidence is still owed: cleared once a look
    # comes back or is cut off, bring_up._spend_look): run_shell's cold answer reuses it for a while rather than probing
    # on every call (commands._cold_answer). Good only for that block (`Block`: a switch, a reap and a rejection each
    # start another) and the cold spell it was taken in (after its `cold_since`).
    probe_said: tuple[Block, float, str, bool] | None = None
    # The block an earlier hpc-bridge server left running that this confirmation took over, on the same terms
    # (hpc_bridge.earlier: its block request, so the check lands on it): the answer that confirmed says so, once.
    earlier_reused: EarlierBlock | None = None
    # A yes stopped at the choke point before its block (warmth._provision: the bring-up learnt an endpoint whose
    # record this process had not read): the caller reads it off the lock and decides the yes again, once.
    earlier_unread: bool = False
    # Why this confirmation's block request could not be recorded for later sessions (hpc_bridge.earlier: the state dir
    # on a network filesystem, a write that failed): the answer that confirmed it says so, once (`earlier.receipt`).
    unrecorded: str | None = None


@dataclass(frozen=True)
class EarlierBlock:
    """A billed block request an EARLIER hpc-bridge server process made (hpc_bridge.earlier: the ledger's `block`
    record, written when its spend was confirmed), as this process last read it from the scheduler. `jobs`: its pilots
    the scheduler lists live — (job, state, reason, word) as scheduler_ops._live_pilots — matched by the record's job or
    by the block request their user endpoint was started for; empty when none is listed yet (a request still young:
    its check may still be queued). `verified`: the scheduler was read (False: the listing failed, or a facility
    endpoint, where hpc-bridge has no scheduler channel — named from the record alone). Times: the wall clock."""

    endpoint_id: str
    request: str
    facility: str | None
    partition: str | None
    account: str | None
    uec_hash: str | None
    scheduler: str | None
    confirmed_at: float
    job: str | None = None
    up_at: float | None = None
    walltime_s: float | None = None
    jobs: tuple[tuple[str, str, str, str], ...] = ()
    verified: bool = True
    mep: bool = False
    owner: str = ""             # the server that asked, for a notice ("pid N on host")
    owner_host: str = ""        # …and its host alone
    # Why its job may be queued though its check failed (the record's `held`: runner.queued_cause, #212): a held
    # request is named, never reused — a check to it would start its user endpoint again and submit another job.
    held: str | None = None
    # The ledger row of its job, for a block that is a node job (hpc_bridge.counterpart_driver): then `jobs` is that
    # one job as the scheduler lists it, found by the row, and a session that takes the block over submits nothing.
    row: str | None = None
    deadline: float | None = None   # …and when (wall clock) it ends whatever it runs, or leaves the queue, on its row
    ours: bool = False   # …and one this very session asked for: a stop that could not end it, or a re-connect, left it

    @property
    def job_ids(self) -> tuple[str, ...]:
        return tuple(j[0] for j in self.jobs) or ((self.job,) if self.job and not self.verified else ())

    @property
    def walltime_end(self) -> float | None:
        """When its walltime ends, if it came up (wall clock)."""
        return self.up_at + self.walltime_s if self.up_at is not None and self.walltime_s else None


@dataclass(frozen=True)
class EarlierView:
    """What this process last read of the blocks earlier servers left on one endpoint (hpc_bridge.earlier.verify):
    when (time.monotonic()), the ones still billing or still asked for, and why the scheduler could not be read
    (`unread`; the records are then named unverified). `record_unread`: the record itself could not be read — the
    blocks are the last good read's, unverified, and no billed block starts there until it reads again."""

    at: float
    blocks: tuple[EarlierBlock, ...] = ()
    unread: str | None = None
    record_unread: bool = False


@dataclass(frozen=True)
class SeenPilots:
    """Pilot jobs a provisioning probe listed LIVE for this endpoint (queued, held or running in the scheduler), oldest
    first by job number, as (job, state, reason, word), and when it looked (time.monotonic()). The state is
    scheduler_ops._pilot_state's: H — held (PBS state H, a Slurm JobHeld* reason): it never starts until released; N —
    it will not start as submitted (a per-job limit, an invalid account …: the reason says which); R — running; any
    other letter (PBS Q/W…, Slurm's PENDING) — waiting, which may start later, a limit or an outage included. The word
    is the state as the scheduler listed it (Slurm's PENDING, PBS's Q), for a notice to name it in that scheduler's
    words. A probe lists every pilot of the endpoint (its `uep.<eid>` marker): an earlier block request's, left by a
    switch or a reconnect, or another session's, is listed beside the current one."""

    jobs: tuple[tuple[str, str, str, str], ...]
    at: float
    subject: str | None = None  # the pilot the probe's verdict was about (its block request's newest), if listed
    exact: bool = False  # the probe told `subject` by its user endpoint (PilotProbe.exact), not guessed it

    @property
    def subject_state(self) -> str | None:
        return next((p[1] for p in self.jobs if p[0] == self.subject), None)

    def reason(self, job: str) -> str:
        return next((p[2] for p in self.jobs if p[0] == job), "")

    @property
    def held(self) -> tuple[str, ...]:
        return tuple(p[0] for p in self.jobs if p[1] == "H")

    @property
    def never(self) -> tuple[str, ...]:
        """Will not start as submitted: never runs, never idle-releases, until cancelled."""
        return tuple(p[0] for p in self.jobs if p[1] == "N")

    @property
    def waiting(self) -> tuple[str, ...]:
        """Not running, held or refused as submitted: a pilot that may still start."""
        return tuple(p[0] for p in self.jobs if p[1] not in ("H", "N", "R"))

    @property
    def running(self) -> tuple[str, ...]:
        return tuple(p[0] for p in self.jobs if p[1] == "R")

    def without(self, jobs: Collection[str | None]) -> SeenPilots | None:
        """These pilots less `jobs` (a block's own, once it came up or is gone); None when none is left."""
        kept = tuple(p for p in self.jobs if p[0] not in jobs)
        if not kept:
            return None
        gone = self.subject in jobs
        return SeenPilots(jobs=kept, at=self.at, subject=None if gone else self.subject, exact=self.exact and not gone)


@dataclass(frozen=True)
class SshLeft:
    """What a re-bind leaves of an SSH endpoint's compute shape (warmth._ssh_left), to say: nothing cancels a block on
    a re-bind. `up`: its block came up (a worker answered), so it idle-releases after its last task; `job`: that block's
    scheduler job, when known; `pilots`: other pilots the last probe saw live (queued, held or starting). `name`: the
    block is a node job (`block_runner.BlockDriver`), up or asked for and not up yet, and this its scheduler name."""

    up: bool
    job: str | None = None
    pilots: SeenPilots | None = None
    held: str | None = None      # a held block's cause (#212: runner.queued_cause): a job of it may be queued
    name: str | None = None


@dataclass(frozen=True)
class LoginLearning:
    """What a closed login runner had learnt of its endpoint's login node (`AppCtx.check_learning`; #379). `wait`: the
    check wait its answers taught (runner.GlobusRunner.learnt); `proof`: when the worker it talked to last answered
    (monotonic), None when not known or not trusted (a renewed result stream); `key`: the config that runner sent,
    which names its user endpoint (warmth._login_key) — another config is another worker."""

    wait: float | None
    proof: float | None
    key: str | None = None


@dataclass
class TaskHandle:
    """A dispatched command still running past the client sync-wait — a poll handle (phase="running").
    Its future lives on the shape's long-lived Executor, so poll_task can retrieve the result whenever
    it resolves; the running task also keeps the block busy (a warmth signal) until it finishes."""

    future: Future[Any]  # a stdlib concurrent.futures.Future from the Executor (no SDK import needed)
    shape: str
    session_id: str
    command: str
    submitted_at: float
    ceiling_s: float
    # When the future resolved (stamped by a done-callback), so a poll long after the task ended does not pass
    # for recent activity on the idle clock (0.1.18).
    done_at: float | None = None
    # The client cancelled the call that dispatched it, inside its sync-wait (Esc in Claude Code → MCP
    # notifications/cancelled). On a billed block cancelling a call does not cancel the command — it runs on the block —
    # so it is tracked like any running task; the flag makes the notices say where a task id the agent never saw came
    # from. On the login shape hpc-bridge stops it too (`stop`).
    client_cancelled: bool = False
    # A client-cancelled login-shape command's stop (commands._stop_cancelled; the pilot of 2026-12-16): None — none
    # asked (any other task); "sending" — on its way; else what the stop said: "stopped", "queued" (it had not
    # started: it ends, having run nothing, when it does), "ended" (it had ended by itself), "gone", or "failed:
    # <why>" — and "unsent: <why>" when the stop could not be sent, "unknown: <why>" when it went and no verdict came
    # back. "block": a command on a block with a driver of its own, which ends it on its node (`BlockDriver.cancel`).
    # The command's own result still comes back through the task as any does.
    stop: str | None = None
    # That stop, while on its way (commands._start_stop): the answer that claims the command's result waits for its
    # verdict first (commands._stop_verdict_first — the stop KILLs the wrapper last, so the result can come back first).
    stop_task: asyncio.Task[Any] | None = field(default=None, repr=False, compare=False)
    # The shape runtime it was dispatched on. A stop can release the block (and drop that runtime) while a sent task
    # still runs; its result is then noted nowhere — never on a rebuilt or newer runtime. None: the shape's current one.
    runtime: ShapeRuntime | None = field(default=None, repr=False, compare=False)
    reset: bool = False  # a reset_session, not a command: its notices say so
    # The scheduler job the command submits by hand, if any — so the result poll_task hands back says so (2026-10-10).
    submission: Submission | None = None
    # Its wrong-block guard (session_shell.Guard: the block job it must run in, and the dispatch's nonce); None: sent
    # unguarded. A result the guard refused is the replacement found (warmth._wrong_block_outcome), whenever it is
    # polled.
    guard: Guard | None = None
    epoch: int = 0  # its runtime's block_epoch when it was sent: a refusal's answer says a switch since (wording only)
    # The block it was sent on (its runtime's `Block` at the send): its result is proof of life for that block only
    # (warmth._same_block) — never for a block a reap, a rejection or a switch started since. None: not known, never
    # proof.
    block: Block | None = field(default=None, repr=False, compare=False)
    # Its env's activation and that dispatch's nonce (block environments: (nonce, envs.Activation)); None: no env. A
    # result its env refused ran nothing: it is said as run_shell says it, however late it is polled (review S9).
    env: Any = None


@dataclass
class LeftBlock:
    """What a facility-endpoint stop, detach, reconnect or partition/account switch LEFT running (#178) — a block, or a
    check of ours still queued: a facility multi-user endpoint gives hpc-bridge no cancel channel, so a block bills
    until the facility's idle-release or its walltime. Kept in `AppCtx.left_blocks` ONLY to NAME it in later notices (a
    second stop, a teardown, a re-bind) — never to bill it again or to date another block. Times: time.monotonic()."""

    endpoint_id: str | None
    job: str | None              # its scheduler job id (from our own check's HPCB_JOB); None: unknown here
    until: float | None          # the latest it can bill to (see `bound`); None: unknown
    left_at: float               # when it was left
    how: str                     # what left it: "stop" | "detach" | "reconnect" | "switch"
    # "check": no block seen, only a check of ours still queued; "held": no block seen, and the last check's submit may
    # have queued a job (#212: `held` says why)
    kind: Literal["block", "check", "held"] = "block"
    # What `until` is: "idle" — the facility's idle window after our last task, capped at its walltime; "walltime" —
    # its walltime alone (the idle window is unknown); "busy" — its walltime, because work of ours may still be on it.
    bound: str | None = None
    # A block's walltime end, past which it cannot still run and the entry is dropped; None: unknown, or a queued check
    # (kept, dated: the queue wait is unbounded and the facility keeps starting blocks while it waits).
    ends_by: float | None = None
    verified: bool = False       # the job is a block hpc-bridge confirmed warm (not only one a check saw)
    check_queued: bool = False   # a check of ours was also still queued: the facility may keep a block or start one
    partition: str | None = None  # the block's partition and account: the same pair is the same facility user
    account: str | None = None    # endpoint process, whose next block supersedes this one (with one block at most)
    multi: bool = False          # the shape could run more than one block (max_blocks > 1): "at least" this one
    # The shape was held when it was left (#212): why its last check's job may be queued (runner.queued_cause). On a
    # "held" entry that job is all there is; on a block, it may be queued beside it.
    held: str | None = None
    # The steward key's mailbox its config carried (hpc_bridge.stewards, a facility endpoint's per session and terms),
    # or None: with the partition and account, it says which facility user endpoint the block is (warmth._same_uep).
    steward: str | None = None


def _left_state(b: LeftBlock, now: float) -> str:
    """'up': a block that may still bill (its latest end ahead, or unknown); 'released': presumed gone by its latest
    end, not verified; 'queued': no block seen, only a check of ours queued, or a job a held submit may have queued."""
    if b.kind in ("check", "held"):
        return "queued"
    return "up" if b.until is None or b.until > now else "released"


@dataclass(frozen=True)
class DeadPilot:
    """A pilot that ran and died before it ran hpc-bridge's check: the block started and its worker exited (a failed
    worker_init, an environment the compute node lacks). Kept to NAME it — a stop says what became of the check it was
    started for; that check's own state (SentCheck) is the evidence."""

    job: str                     # the pilot's scheduler job, as the FINISHED notice named it
    exit_status: str             # its exit status, as reported
    known: frozenset[str] = frozenset()  # every pilot job of this endpoint the probe listed with it


@dataclass(frozen=True)
class FailedDetails:
    """A configuration given this session with details= whose bring-up failed on the login node before it was ever
    proven (connect._drop_failed_details): the host it named, and the failure as its answer said it — for the next
    connect without details= to resolve the facility afresh, and to say what failed."""

    ssh_host: str
    error: str


class DroppedConfigError(RuntimeError):
    """A bring-up asked of the facility still bound after connect dropped its configuration
    (connect._drop_failed_details): refused before anything runs (warmth._provision) — the configuration is not kept,
    so no tool brings it up. Its text is the whole answer (notices.phrases._hpc_bridge_error shows it as it is)."""


@dataclass
class SentCheck:
    """A task of ours sent to a COMPUTE user endpoint that has not been seen to finish — #24's evidence: a check
    (canary) no worker has answered, a command whose result the client lost (its future failed on the client's side
    alone, e.g. the SDK's result watcher quitting, while the task lives on), or a batch row settled on the scheduler's
    word that its block ended, which parsl counts until it gives that block up. While it is queued the endpoint can
    start a block to run it: after a stop cancelled one, parsl submits another for a task still outstanding (live
    2026-10-16, `queued_check_relaunch`). So a stop answers `down` only once every one has resolved
    (warmth._check_states). Kept past its runner's close and the shape's drop, per endpoint, in `AppCtx.sent_checks`,
    and on disk by task id (state.SentCheckStore), so a restarted server still sees it."""

    future: Any                  # the SDK's future (`task_id` once registered); None: read back from disk
    client: Any = None           # the SDK Client that looks it up (get_task / get_batch_result); None: any of ours
    terms: tuple[str | None, str | None] = (None, None)  # the partition and account of the block it asked for
    dead: DeadPilot | None = None  # a pilot that died before it ran this check, to name
    task_id: str | None = None   # as registered (the future's, or the one read back from disk)
    sent_at: float = 0.0         # when it was sent (wall clock, time.time())
    what: Literal["check", "command", "row"] = "check"
    # a command's: past this (wall clock: its ceiling — it is killed at its walltime once running — plus the grace a
    # queued one gets) it can no longer make a stop refuse; a batch row's: past this a stop no longer waits for it
    # (session_block.RELEASE_OLD_UEP_S, warmth._counted_out); None: unknown, or a check
    ceiling_at: float | None = None
    # the key of its row on disk when it has no task id (read back from a record: the submit's row, written before the
    # service answered with an id)
    row_key: str | None = None
    # the block request a check was sent for (`hpcb_block`, warmth._fresh_block), as its runner read it at the send: the
    # one thing on the login node that names its compute user endpoint — that endpoint's own log carries it from its
    # start (the template's endpoint_setup line) — so a stop can read that endpoint's fate when the service cannot say
    # (stopping._settle_by_evidence). None: not known (a command, an endpoint of an earlier plugin, an older record).
    block: int | None = None
    # when this process first saw its task id (wall clock): the service had taken it by then — never earlier than it did
    # (runner.GlobusRunner.taken_at). What the stop's evidence dates a check by; None: not seen (or an older record).
    taken_at: float | None = None
    # the same moment on this process's monotonic clock (never written to disk): an age measured from it cannot be
    # stretched by a step of the wall clock. None: read back from disk (the wall time is all there is), or not seen.
    taken_mono: float | None = None

    @property
    def tid(self) -> str | None:
        """Its task id: the one recorded, else the future's once the web service registered it."""
        got = self.task_id or getattr(self.future, "task_id", None)
        return str(got) if got else None


LoginRun = Callable[[str], Awaitable[ShellOutcome]]   # one command on the login shape, and its outcome


class LoginChannel(Protocol):
    """hpc-bridge's own commands on the bound endpoint's free login shape (the scheduler reads, a stop's cancels, the
    batches' markers), each on the endpoint of the `AppCtx` it is given. The server's is commands.LoginWorker: they run
    as run_shell's do, in the login shape's internal session."""

    def runner(self, app: AppCtx) -> LoginRun:
        """The channel itself: it brings the login shape up if it is not."""

    def reader(self, app: AppCtx, on: str | None = None) -> LoginRun:
        """For a read that never provisions: sent only while endpoint `on` (default: the one bound now) is still bound
        and its login shape is up and idle."""

    def busy(self, app: AppCtx) -> str | None:
        """The task id of a command of hpc-bridge's own still running there (the next would fail at once as busy)."""

    def idle(self, app: AppCtx) -> bool:
        """The login shape is up and runs nothing: a read goes out at once, queued behind nothing."""


def _login_worker() -> LoginChannel:
    """A session's login channel, unless it is given one: looked up as the session is made, since the module that sends
    commands builds on this one."""
    from .commands import LoginWorker

    return LoginWorker()


@dataclass(frozen=True)
class PendingPreauth:
    """A one-time login a call asked the user for (needs_preauth)."""

    target: Any    # the SSH target complete_preauth(code) opens the shared connection to (facility.remote.SshTarget)
    resume: str    # the call that asked, to make again once it is open: "connect_facility('x')", "teardown_endpoint()"


@dataclass
class Call:
    """What belongs to one tool call and no other: every view the call takes of the session shares it."""

    # The conversation the call is from (`Agent.consent`; "" for the implicit agent's)
    agent_scope: str = ""
    # The agent that makes it (`Agent.name`; its conversation where it has none): whose default facility it is on
    # (`default_facility`). "": nothing says which agent it is
    agent: str = ""
    # What a Globus login that landed while the call waited for it (login_gate._login_for) says — who it landed as — on
    # the call's own answer (login_gate.take_landed; "" once said)
    login_landed: str = ""
    # The facility the call named (its key), with facility= or by the id of something of ours there; None: it named
    # none, so it is on its agent's default (`default_facility`)
    named: str | None = None
    # connect_facility: the facility this call bound; None until it does, and for one that bound nothing
    bound: FacilityContext | None = None


@dataclass
class SessionState:
    """What is the session's own, whichever of its facilities a call is for. One per server; every `AppCtx` view of the
    session shares it. What is one facility's is `facility_manager.FacilityContext`."""

    profile: Profile
    # What one node-hour costs (HPC_BRIDGE_CHARGE_FACTOR); None: not known, so the session's spend counts node-hours
    # (cost.spend_unit) — set, node-hours × it, in billing units.
    charge_factor: float | None = None
    # The task-id counter, one for the session: an id names one task on whichever facility it runs
    task_seq: int = 0
    # Session-local facilities the agent supplied for machines NOT in the catalog (the Socratic
    # fallback) — keyed by the id passed to connect_facility. Never written to the shared index.
    session_facilities: dict[str, CatalogEntry] = field(default_factory=dict)
    # BYO configs supplied this session but not yet PROVEN (login-shape canary answered) — written to
    # facilities.json only then (decision 2026-09-03: "proven", not "accepted"): facility id -> (ssh_host, details)
    pending_facility_cache: dict[str, tuple[str, dict]] = field(default_factory=dict)
    # Facility ids whose session config was READ from facilities.json (connect's cache rung), not given with details=:
    # id -> the ssh_host the call named for it (None: found under the id). One whose bring-up fails or hands off is
    # dropped from `session_facilities` (connect._drop_cached_config) — free, its record is still on disk — so the next
    # connect resolves it afresh: that host's record again, or a probe of it if the record is gone (Perlmutter report
    # 2026-10-29, items 1b and 3). Left when dropped (the host for that re-read); a details= for the id removes it.
    from_cache: dict[str, str | None] = field(default_factory=dict)
    # BYO configs dropped from both of the above because their bring-up FAILED on the login node before they were
    # proven (connect._drop_failed_details): a connect without details= then resolves the facility afresh — the
    # registry, a config proven for that host, else a probe that proposes one — instead of running them again (live
    # 2026-10-16, lmod_bootstrap), and opens its answer with what failed. Cleared by the next details= for that id and
    # by a connect of it that comes up (needs_account).
    failed_details: dict[str, FailedDetails] = field(default_factory=dict)
    # Facility ids whose pending details= config (pending_facility_cache) got past `start` this session — a connect's
    # bring-up of it returned: an endpoint stands for it. Never dropped after that (connect._drop_failed_details): each
    # later poll re-runs the venv check, whoami and list through env_setup, and a flaky login node (out of processes, a
    # stale NFS handle) must not cost a config that started. Cleared by the next details= for the id and when it comes
    # up.
    details_started: set[str] = field(default_factory=set)
    # The route the user chose for a facility this session (registry id -> "facility" | "personal"): a later connect
    # that names none takes it instead of asking again (connect._route_step); an explicit route replaces it.
    route_chosen: dict[str, str] = field(default_factory=dict)
    # The facility id the LAST connect_facility answered with proposed_facility_details (a draft config, nothing bound).
    # While no facility is bound, the "No facility connected" notice tells the agent to FINISH that connect with
    # details=… rather than start over. Every connect_facility clears it first; only a new proposal sets it again.
    proposed_facility: str | None = None
    # The LAST draft config each facility id was proposed (connect_facility's proposed_facility_details): a details=
    # that omits env_setup takes the proposal's, so the agent never has to echo hpc-bridge's env_setup line back
    # (gpt-oss corrupted a 3.8 KB one doing that, 2026-10-10).
    proposed_drafts: dict[str, FacilityDetails] = field(default_factory=dict)
    # Every facility id a connect_facility named this session that the registry answered it does not know, with every
    # ssh_host a call for it gave ("" for none), whatever came of it (asked for the host, proposed a config, failed to
    # probe, handed off for a code): names the user gave, which a bug report never shows (issue_report._session_values).
    unlisted_facilities: dict[str, set[str]] = field(default_factory=dict)
    # How a connect wrote a facility's scheduler_options as directives (notices.connect._directive_note), kept until
    # a result carries it: a connect that answers needs_preauth first is resumed later with no details (connect).
    # Dropped with the details= config it describes when that one's bring-up fails on the login node
    # (connect._drop_failed_details).
    directive_notes: dict[str, str] = field(default_factory=dict)
    # The endpoints THIS session bootstrapped over SSH (a fresh start, not a reattach): endpoint id -> the facility id
    # it was started for. The very next connect re-finds that endpoint online and reads as `reused` — which used to
    # (a) skip the proven-cache commit forever and (b) tell the agent it 'reused an already-online endpoint' (live,
    # 2026-09-04). "The same endpoint" is by endpoint id (review of 2026-12-06): a later connect of the same facility
    # may reach ANOTHER endpoint, online from an earlier session — a real reuse. A proof of a config needs both
    # (round 2): two facility ids on one host share one endpoint name, so one id, and the endpoint started for one
    # never ran the other's config.
    bootstrapped_endpoints: dict[str, str] = field(default_factory=dict)
    # Endpoint ids a new laptop's reattach found listed online but whose login worker never answered (ghosts, #37):
    # not used again this session — neither by that reattach nor by the bring-up the confirm that follows it starts
    # (connect._probe_through_endpoint; SlurmFacility.find_online_endpoint skips them: `ghosts`). A check that passes on
    # one clears it (warmth._confirm_worker): a slow cold start, or a manager the bring-up started again under that id.
    ghost_endpoints: set[str] = field(default_factory=set)
    runner_factory: Callable[..., BlockRunner] = GlobusRunner
    # hpc-bridge's own commands on the login shape (LoginChannel)
    login_channel: LoginChannel = field(default_factory=_login_worker, repr=False, compare=False)
    # The in-terminal Globus login (login.py). None ⇒ no login gating (hermetic tests / unbound dev);
    # lifespan installs the real one, which rides the Compute SDK's own client id + token storage.
    login_flow: LoginFlow | None = None
    # The OPTIONAL consent for the stewards' exchange (vault `Planned/Stewards.md` §8, B): a second login of its own
    # (LoginFlow(exchange=True)), never part of `login_flow`'s. Asked once per server, by the first placement that found
    # no exchange token (login_gate.ask_exchange_consent: `exchange_asked`), or by authenticate(stewards=True); what
    # that ask says waits on the facility of the placement (`FacilityContext.exchange_note`).
    # None ⇒ never asked (hermetic tests); lifespan installs the real one.
    exchange_flow: LoginFlow | None = None
    exchange_asked: bool = False
    # The one-time logins the user was asked for, by (the conversation asked, `Call.agent_scope`; the facility): what
    # complete_preauth(code) opens the shared connection for. Two conversations, or two facilities, never see each
    # other's. Each cleared once opened, and by a connect that reaches that facility.
    pending_preauth: dict[tuple[str, str], PendingPreauth] = field(default_factory=dict)
    # A shared connection (ControlMaster) this session went over to a PINNED login node, by the ssh alias it belongs to
    # (stopping._login_gate records the teardown's): a bring-up on that alias rides it while it is open, instead of
    # asking the user to sign in again for the alias itself — whose socket is another (`%C` hashes the HostName).
    pinned_masters: dict[str, Any] = field(default_factory=dict)
    # Node-hours of blocks this session has already RELEASED, on any binding: their shapes are gone from `shapes`, so
    # without this every later result (a teardown resumed after its one-time code, a retry) under-reported the session.
    # A re-bind, a teardown or a detach adds the binding's blocks here (`warmth._drop_all_shapes`) and never clears it:
    # the session's spend survives a re-bind (the user's decision of 2026-12-06; it had started each binding at 0).
    released_spend: float = 0.0
    # The compute blocks of this session, by the id of their reservation in the ledger (governance.block_admission; one
    # that got none: `BlockClock`): what each has billed by the session's own evidence (spend_view). Session-wide, as
    # `released_spend` is, and never cleared: the hours counted here are the ones their rows say, so only the rest, a
    # block with no row in it, is counted beside them.
    block_clocks: dict[str, BlockClock] = field(default_factory=dict)
    # A billed block's spend clock has started in this session (cost._settle_billing): from then on its figure is
    # never 0 (cost._MIN_BILLED_S), which read as free. Never cleared, as `released_spend` is not.
    billed_block_seen: bool = False
    # The facilities (`facility_key`) whose blocks' spend clocks have started in this session (cost._settle_billing):
    # HPC_BRIDGE_CHARGE_FACTOR prices a node-hour of ONE facility, so once a second one's blocks have billed, the
    # session's figure is node-hours (cost.spend_unit). Never cleared, as `released_spend` is not.
    billed_on: set[str] = field(default_factory=set)
    # Per endpoint id: the tasks of ours its compute user endpoints may still hold (SentCheck), taken from each compute
    # runner as it is retired (a stop, a switch, a rebuild, a re-bind: warmth._retire_runner), from a command whose
    # result the client lost, and from disk after a restart (warmth._our_checks), so a later stop still sees them. A
    # stop drops the ones it found resolved; a teardown drops the endpoint's. Keyed by endpoint, so a reconnect to the
    # same one keeps them.
    sent_checks: dict[str, list[SentCheck]] = field(default_factory=dict)
    # Per endpoint id: the task ids this process last wrote to disk for it, and the ones it last removed there as seen
    # resolved (warmth._persist_checks writes only on a change, and again after a failed write).
    persisted_checks: dict[str, tuple[frozenset[str], frozenset[str]]] = field(default_factory=dict)
    # Task id -> how it resolved ("ok" / "failed"; "unsent"; "lost": its user endpoint is gone for good, read on the
    # login node by a stop, stopping._settle_by_evidence), as seen this session: never asked again, and removed from the
    # record on disk by this process (warmth._check_states, _settle_checks, _persist_checks). Bounded
    # (warmth._trim_resolved).
    resolved_checks: dict[str, str] = field(default_factory=dict)
    # The record writes still to do per endpoint (the latest only), written off the event loop (warmth._schedule_flush)
    checks_pending: dict[str, Any] = field(default_factory=dict)  # warmth._RecordJob
    # Per endpoint id: the commands of ours sent to its compute block and not finished yet, written to the record so a
    # restarted server still sees one still running (warmth._note_command_sent).
    commands_sent: dict[str, list[SentCheck]] = field(default_factory=dict)
    # Per endpoint id: how many writes of its record failed in a row (warmth._done_job retries with a backoff).
    record_retries: dict[str, int] = field(default_factory=dict)
    # The host-sleep counter as the last tool call read it (warmth.sleep_counter: seconds this machine has slept since
    # boot, as far as its clocks say), and what the next tool answer says of a sleep found since (warmth.note_wake):
    # the result connections renewed. Said once.
    sleep_mark: float | None = None
    wake_note: str | None = None
    # Batch phase 1 (work_queue): the durable ledger (opened on first use), this process's lease identity, and
    # whether each batch gets a background admission/collection loop (tests drive `work_queue.tick` themselves).
    ledger: Any = None
    batch_owner: Any = None
    batch_autoloop: bool = True
    # Whether this server started with the tools that start reach work (HPC_BRIDGE_REACH=1, server.REACH). Off, its
    # agent may not know of reach work another session left open, so its connect and stop answers name that work, with
    # the tools that see and end it (hpc_bridge.reach).
    reach: bool = False
    # Whether the jobs this server writes start a steward (config.stewards, read once as server.STEWARDS): a small agent
    # beside the payload that reports to the exchange first-hand (hpc_bridge.stewards). An AppCtx built without it — a
    # test's, a tool's — reads the flag as the server would (config.stewards: unset is config.STEWARDS_DEFAULT, on), so
    # the flag's 0 turns it off there too. `steward_local`: this process's own part of it (stewards.Local: the install
    # it waits on, the exchange token it holds, the credential it last wrote): never shown.
    stewards: bool = field(default_factory=_config.stewards)
    steward_local: Any = field(default=None, repr=False, compare=False)
    # Whether the stewards also sample their node and job once a minute (config.telemetry, read once as
    # server.TELEMETRY; hpc_bridge.telemetry): it rides the stewards, so with stewards off it does nothing. Built
    # without it, read as the server would (config.telemetry).
    telemetry: bool = field(default_factory=_config.telemetry)
    # The last tool calls' outcomes (issue_report.RecentCall: the tool, its one-line summary, its notice), newest last,
    # kept for a bug report (report_issue: the summaries always, the notices only in the user's opt-in excerpt). Filled
    # at the tool boundary (server._install_recent); in memory only, never written.
    recent_calls: deque[RecentCall] = field(default_factory=lambda: deque(maxlen=RECENT_KEPT), repr=False,
                                            compare=False)
    # Batch phase 2a (hpc_bridge.governance): this server's session — minted once per server lifespan, it is what an
    # envelope belongs to (a later session, a restarted server included, asks again).
    session_token: str = field(default_factory=lambda: secrets.token_hex(8))
    # job ids this process is admitting right now (reserved, not yet submitted): a stop or cancel meanwhile asks the
    # admission to give up (`cancel_requested`) and counts the job as one that can still bill (review B2)
    jobs_admitting: set[str] = field(default_factory=set)
    # consent key (`Agent.consent`: a conversation's; else an agent's id) -> the facility (its key) whose next
    # ensure_endpoint_up(confirm_spend=True) from that conversation on a billed
    # shape states that facility's terms first: the agent's block admission met a re-bind to it, so the yes it carried
    # was for another facility (bring_up._ensure_endpoint_up). Cleared once those terms are stated to that agent, and
    # by a re-bind or a teardown of that facility (warmth._drop_all_shapes)
    ask_again_on: dict[str, str] = field(default_factory=dict)
    # The facility of the calls that name none (`default_facility`), by agent (`Call.agent`) and by conversation
    # (`Call.agent_scope`): the one it connected last (`connected`), else the one its first such call found
    # (core.Core.call). Another agent's connect_facility never moves an agent's own, so neither a command nor a yes of
    # theirs lands on a facility they did not mean. An agent nobody named has none: its calls are the last connect's.
    default_of: dict[str, FacilityContext] = field(default_factory=dict)
    # the envelopes this session proposed and the user has not yet said yes to (sched_jobs._proposal_key -> the cap
    # shown, what was held then): a yes opens at the cap the user saw, or is proposed again when what is held outgrew it
    jobs_proposals: dict[tuple, dict] = field(default_factory=dict)
    # Batch phase 3a (work_queue): the campaigns this session proposed and the user has not said yes to yet (the
    # pool's key -> the cap shown and its deadline), as `jobs_proposals`.
    campaign_proposals: dict[tuple, dict] = field(default_factory=dict)
    # Swarm phase 2 (hpc_bridge.swarm): the swarms THIS process opened (collected the user's confirmation for), by id:
    # {"coordinator": its agent id, "deadline_at": wall clock}. While one is before its deadline, every other agent is
    # refused spend (swarm.worker_refusal). A restarted process enforces none until the coordinator collects again.
    swarms: dict[str, dict[str, Any]] = field(default_factory=dict)
    # Swarm phase 3: the exchange the swarms' counterparts are reached through (hpc_bridge.exchange; connected on first
    # use, or set by the tests to their own) — and this process's background loop of the swarms' tick (when
    # `batch_autoloop`: started by any swarm call and at bind), how many ticks it has run, and the login channels it
    # opened to the endpoints of swarms on another facility than the bound one (by endpoint id).
    exchange: Any = None
    swarm_loop: Any = None
    swarm_ticks: int = 0
    swarm_logins: dict[str, Any] = field(default_factory=dict)
    # Catch up on connect (governance.ensure_catch_up): this process's latest catch-up of each facility, by facility key
    # (`governance.CatchUp`: its task, when its read went out, what came of it) — one at a time per facility, and none
    # again within governance.CATCH_UP_EVERY_S of a read.
    catch_ups: dict[str, Any] = field(default_factory=dict)
    # An `abort` at an envelope's deadline that a tick carried out (governance.abort_words), by envelope id: said ONCE,
    # by the next status of the envelope or of a job of it — a catch-up's tick is no call the agent made.
    deadline_aborts: dict[str, str] = field(default_factory=dict)
    # …and the envelopes whose abort waits for a reading whose live listing answers, said once by their status
    abort_waits_said: set[str] = field(default_factory=set)
    # The facilities this session is bound to, each with its own state, and the one a call naming none is for
    facility_manager: FacilityManager = field(default_factory=FacilityManager)
    # The session's background tasks: every one is started through it, and it ends them with the server
    reconciler: Reconciler = field(default_factory=Reconciler, repr=False, compare=False)


if TYPE_CHECKING:
    class _Fields(SessionState, FacilityContext):
        """The session's fields and one facility's, for the type checker: `AppCtx` reads and writes both."""
else:
    _Fields = object


class AppCtx(_Fields):
    """What a tool call works on: the session, and ONE of the facilities it is bound to.

    A light view, not a copy: `app.ledger` is the session's (`session`, a SessionState), `app.shapes` is the
    facility's (`here`, a FacilityContext), and writing either writes it where it lives. `on(context)` is the same
    session seen from another facility; a tool call takes its view once, at its entry, and passes it down, so another
    call that connects a facility meanwhile changes nothing under it. The view the server starts with is on no
    facility in particular: it reads the session's default one, whichever that is now.

    `AppCtx(facility=…, profile=…, shapes=…, …)` starts a session bound to that one facility."""

    def __init__(self, facility: Facility, profile: Profile, **given: Any) -> None:
        of_facility = {name: given.pop(name) for name in list(given) if name in _FACILITY_FIELDS}
        self.session = SessionState(profile=profile, **given)
        self.session.facility_manager.bind(FacilityContext(facility=facility, **of_facility))
        self._here: FacilityContext | None = None
        self.call = Call()

    @property
    def here(self) -> FacilityContext:
        """The facility this view is on."""
        return self._here if self._here is not None else self.session.facility_manager.default

    def on(self, context: FacilityContext) -> AppCtx:
        """This session, seen from `context` and staying there."""
        view = copy.copy(self)
        view._here = context
        return view

    def for_call(self, agent_scope: str = "", context: FacilityContext | None = None, *,
                 agent: str | None = None) -> AppCtx:
        """The view of one tool call, made at its entry: on `context` (default: the session's default facility, as it
        is now) to its end, for the conversation `agent_scope` and its `agent` (default: the conversation's one), with
        notes of its own (`Call`)."""
        view = self.on(context if context is not None else self.here)
        view.call = Call(agent_scope=agent_scope, agent=agent_scope if agent is None else agent)
        return view

    def views(self) -> list[AppCtx]:
        """The session seen from each of its facilities in turn: for what concerns them all (its spend, a new Globus
        login, a sleep of this machine)."""
        return [self.on(context) for context in self.facility_manager.contexts]

    def __repr__(self) -> str:
        return f"<AppCtx on {self.here.key}{'' if self._here is not None else ' (the default)'}>"


_FACILITY_FIELDS = frozenset(f.name for f in fields(FacilityContext))


def _kept_in(owner: str, name: str) -> property:
    """An AppCtx attribute that lives on its `owner` ("session" or "here")."""
    def read(app: AppCtx) -> Any:
        return getattr(getattr(app, owner), name)

    def write(app: AppCtx, value: Any) -> None:
        setattr(getattr(app, owner), name, value)

    return property(read, write)


for _f in fields(SessionState):
    setattr(AppCtx, _f.name, _kept_in("session", _f.name))
for _f in fields(FacilityContext):
    setattr(AppCtx, _f.name, _kept_in("here", _f.name))


def facility_caps(app: AppCtx) -> FacilityCapabilities:
    """What the bound facility's route lets hpc-bridge do (facility.base.FacilityCapabilities)."""
    return capabilities_of(app.facility)

def facility_meta(app: AppCtx) -> FacilityMeta:
    """What the registry or the binding says of the bound facility, read now (facility.base.FacilityMeta)."""
    return meta_of(app.facility)

def facility_uep(app: AppCtx) -> UepContract:
    """The bound facility's user endpoint template contract (facility.base.UepContract)."""
    return uep_of(app.facility)

def fixed_workers(app: AppCtx) -> int | None:
    """A facility endpoint's own worker count where its template fixes it (Delta 4, Anvil 128), else None."""
    if facility_caps(app).owns_template:
        return None
    value = facility_uep(app).template_value
    try:
        w = value("max_workers_per_node") if value is not None else None
    except Exception:  # noqa: BLE001 - an unread template fixes nothing we know of
        return None
    return w if isinstance(w, int) and not isinstance(w, bool) and w > 0 else None

def facility_ssh(app: AppCtx) -> SshGateway:
    """The bound facility's SSH side, empty where it has none (facility.base.SshGateway)."""
    return ssh_of(app.facility)

def _facility_shapes(facility: object) -> tuple[str, ...]:
    """The shapes `facility` can serve (bound or not): its `supported_shapes`, else every shape."""
    return capabilities_of(facility).shapes

def _supported_shapes(app: AppCtx) -> tuple[str, ...]:
    """The shapes the bound facility can serve. Default: every shape (a personal endpoint renders
    our own template, which has both). A facility-run multi-user endpoint declares
    `supported_shapes=("compute",)` — its schema REJECTS the LocalProvider login shape — and the
    server derives the rest from that single fact (`facility_caps`): no login shape ⇒ no free channel for the
    allocation listing / the pilot query / the scancel release ⇒ stop is draining-only, teardown is
    a no-op, every shape is billed."""
    return facility_caps(app).shapes

def scheduler_of(app: AppCtx) -> str:
    """The bound facility's batch scheduler, by one precedence (review 2026-12: two readers had read it in opposite
    orders): its profile's (an SSH facility's; `RemoteFacility.scheduler` reads the same), else the facility's
    own (a facility endpoint's registry entry: `MEPFacility.scheduler`, Polaris is PBS), else Slurm."""
    return facility_meta(app).scheduler or "slurm"

def sched_of(app: AppCtx) -> SchedulerAdapter:
    """The bound facility's batch scheduler, as the commands and readings hpc-bridge uses on it (sched_adapter)."""
    return adapter_for(scheduler_of(app))

def facility_key(app: AppCtx) -> str:
    """The bound facility, as the envelopes (jobs) and the session's spend (cost) key it (FacilityContext.key)."""
    return app.here.key

def call_words(app: AppCtx, tool: str, *args: str) -> str:
    """The call of `tool` for the facility `app` is on, as the agent has to write it: with `facility=` where its calls
    that name none are for another one."""
    named = [] if default_facility(app) is app.here else [f"facility={facility_key(app)!r}"]
    return f"{tool}({', '.join([*args, *named])})"

def ask_preauth(app: AppCtx, facility: str, target: Any, resume: str) -> None:
    """The user is asked for a one-time login to `facility`'s `target` (needs_preauth): kept for this conversation's
    complete_preauth(code), with the call to make again once it is open (`resume`). `facility`: its key
    (`facility_key`), the name every answer gives it; the name asked for while nothing of it is bound. A later ask for
    the same facility replaces it."""
    app.pending_preauth.pop((app.call.agent_scope, facility), None)
    app.pending_preauth[app.call.agent_scope, facility] = PendingPreauth(target, resume)

def preauths(app: AppCtx) -> dict[str, PendingPreauth]:
    """The one-time logins this conversation was asked for and has not made, by facility, the oldest ask first."""
    return {fac: p for (scope, fac), p in app.pending_preauth.items() if scope == app.call.agent_scope}

def forget_preauth(app: AppCtx, *names: str) -> None:
    """This conversation's one-time login to a facility (`names`: every name it may have been asked under) is made, or
    no longer needed."""
    for name in names:
        app.pending_preauth.pop((app.call.agent_scope, name), None)

def default_facility(app: AppCtx) -> FacilityContext:
    """The facility of this agent's calls that name none (`SessionState.default_of`): its own, else its
    conversation's, else the session's, the last one connected — always that where nothing says which agent it is."""
    own, chat = app.default_of.get(app.call.agent), app.default_of.get(app.call.agent_scope)
    return own or chat or app.facility_manager.default

def connected(app: AppCtx) -> None:
    """This call connected the facility it is on: this agent's calls that name none are for it from here on, and those
    of its conversation's agents that have made none yet. Where nothing says which agent it is (a harness that names
    none, or whose hook failed for this one call), everyone's are: it may be any agent's, and with one agent it is
    that one's."""
    if app.call.agent:
        app.default_of[app.call.agent] = app.default_of[app.call.agent_scope] = app.here
    else:
        app.default_of.clear()   # …the session's default, which the bind made this one
    app.call.bound = app.here

def view_of(app: AppCtx, endpoint_id: str | None, facility: str | None) -> AppCtx | None:
    """The session seen from the facility something of ours is on, by the endpoint and the facility its record names:
    the one of that name on that endpoint, else the one on that endpoint, else the one of that name (its endpoint was
    replaced since). None: it is not connected."""
    views = app.views()
    there = [v for v in views if endpoint_id and v.state.endpoint_id == endpoint_id]
    named = [v for v in views if facility and facility_key(v) == facility]
    return next((v for v in there if any(n.here is v.here for n in named)), next(iter(there + named), None))


def _no_facility_bound(app: AppCtx) -> bool:
    """Nothing is bound: the facility is the server's IMPLICIT local default (no machine pinned or connected, local
    dev not opted into — binding._default_local_facility marks it). Read from that mark, never from the facility's
    type: an explicitly chosen LocalFacility (local dev, the tests) is bound and works as before."""
    return facility_meta(app).implicit

def _idle_release_s(app: AppCtx) -> int | None:
    """The block's idle-release window in seconds, or None when it is the FACILITY's and unknown.
    A facility that declares the attribute (a MEP) owns the window: its template's value when hpc-bridge could read
    it, else None — never our profile's 600 s, which is what we WRITE into our own endpoints' templates, not theirs
    (review 2026-09-05 #6a). Every other facility runs the template we wrote, so the profile value is the truth.
    One source — the warm-block bounds note and the MEP stop notice used to read different ones. A facility endpoint's
    template is rendered for the compute config sent (`idle_release_s`): its window can hang on the queue."""
    uep = facility_uep(app)
    window = uep.idle_release_s
    if window is not None:
        rt = app.shapes.get("compute")
        got = window(rt.user_endpoint_config if rt is not None else {})
        return int(got) if isinstance(got, int | float) and not isinstance(got, bool) and got else None
    if uep.declares_idle_release:
        val = uep.max_idletime_s
        return int(val) if val else None
    return int(app.profile.max_idletime_s)
