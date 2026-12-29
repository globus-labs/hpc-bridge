"""The facilities a session is bound to, each with its own state.

What it is: `FacilityContext` holds everything hpc-bridge knows of ONE bound facility — the facility itself, its
endpoint, its shapes and their blocks, the commands out on it, the choices made for it, its lock and its call guard.
`FacilityManager` holds the contexts of a session, by facility key, and which one a call that names no facility is for
(`default`).

How it works: a tool call finds its context once, at its entry, and keeps it to its end (`context.AppCtx.on`), so two
calls on two facilities at once never share a lock, a guard or a block — and nothing ever switches the session's
facility under a call. What is the session's, whatever the facility (the login, the ledger, the batches, the spend
already released), is `context.SessionState`.

This module builds on none of the server's: it holds state, and answers which context is which.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .facility.base import Facility, meta_of
from .lifecycle import EndpointState
from .turns import Turns

if TYPE_CHECKING:
    from .block_runner import BlockDriver
    from .catalog.entry import CatalogEntry
    from .context import (
        EarlierView,
        LeftBehind,
        LeftBlock,
        LetGoRow,
        LoginLearning,
        ShapeRuntime,
        SshLeft,
        TaskHandle,
    )
    from .models import BlockTerms, TermsOrigin


@dataclass(eq=False)
class FacilityContext:
    """One bound facility and all the state that is its own. Compared by identity: two bindings of one machine are
    two."""

    facility: Facility
    # Catalog machine id bound by connect_facility (the agentic path); None when the facility was
    # fixed at startup (HPC_BRIDGE_MACHINE/FACILITY) or is local dev.
    machine: str | None = None
    state: EndpointState = field(default_factory=EndpointState)
    scratch_root: str = "~/.hpc-bridge"
    shapes: dict[str, ShapeRuntime] = field(default_factory=dict)
    # Live long-task handles (phase="running") keyed by task_id. The future lives on the shape's
    # Executor; poll_task resolves it. Drained when the block goes away (swap/stop/connect/teardown).
    tasks: dict[str, TaskHandle] = field(default_factory=dict)
    # The agent sessions (by session id: a session's files are the same for every shape) with a run_shell /
    # reset_session still inside its sync-wait: it holds no poll handle yet, but the session's cwd and env are its own
    # until it returns (commands._ready_session refuses a second agent command there; commands._dispatch_counted hands
    # it back, or commands._uncount when something raised before the dispatch).
    sessions_waiting: set[str] = field(default_factory=set)
    # The facility object a failed connect left BOUND (the bind precedes the bring-up) when it dropped that config, and
    # what a bring-up of it answers instead (DroppedConfigError, raised by warmth._provision): ensure_endpoint_up and
    # run_shell must not bootstrap the dropped config either. A mark, not an unbind (the smaller change). NOT a way to
    # clean up: with no endpoint id known after a failed bring-up, teardown_endpoint and stop_endpoint answer "no
    # endpoint was up" without SSH, so what the bring-up left on the login node (the token store it seeded) stays —
    # a known gap, older than this mark. Matched by identity, so the next bind (a new facility object) ends it; connect
    # also clears it there.
    dropped_binding: tuple[Any, str] | None = None
    # The catalog entry the bound facility was built from (connect's bind); None for a startup pin or nothing bound. A
    # warm login shape proves THIS config only: connect._commit_proven_facility commits a pending details= only while
    # the session's config for the machine is still this one (review round 4: one another connect's details= put in its
    # place, while this binding came up, was cached as PROVEN without ever running).
    # Always ONE route's entry (CatalogEntry.route): a personal route's carries its own id (`<id>-personal`).
    bound_entry: CatalogEntry | None = None
    # The catalog id the startup pin resolved to (`FacilityManager.pin`; HPC_BRIDGE_MACHINE by its id, its subject or an
    # alias): the facility key of a pinned binding (`key`). None: no pin, or one that failed.
    pinned_machine: str | None = None
    # The facility id whose personal route the bound facility endpoint points at (connect's bind, or lifespan's from
    # `Pin.offer`): the bound route is that facility's own multi-user endpoint and the registry offers an
    # endpoint over SSH beside it. The limit a facility endpoint states names it
    # (notices.phrases.personal_route_pointer). None: no such route, or another binding.
    personal_route: str | None = None
    # The session's node job a re-bind left running, or one a stop could not see ended (warmth._ssh_left), by endpoint
    # id: a later re-bind of the same endpoint finds no compute shape to read and names this instead, as does a stop of
    # another facility (elsewhere). Dropped by a confirmation there (which looks at the endpoint's jobs itself), a
    # confirmed stop (it ends them) and a teardown.
    ssh_left: dict[str, SshLeft] = field(default_factory=dict)
    # What the login shape's checks taught about an endpoint's login node, by endpoint id (`LoginLearning`): the wait
    # its runner learnt, when the worker it talked to last answered, and that runner's config (its user endpoint). Kept
    # when the runner is closed (a rebuild, a re-bind: warmth._retire_runner). The next login runner on the same
    # endpoint starts from it (warmth._runner_for), so a connect_facility to a loaded login node does not start
    # learning again (#379). The wait always carries over: it is the node's. The proof of life carries over only to a
    # runner of the same config, and only when it is newer than the endpoint's last start (`worker_since`). Dropped
    # when hpc-bridge starts that endpoint afresh or tears it down. A host sleep voids every proof (warmth.note_wake).
    check_learning: dict[str, LoginLearning] = field(default_factory=dict)
    # When each endpoint's workers last started anew, by endpoint id (monotonic): a fresh start (warmth._provision) or
    # a repair's restart of its manager (warmth._repair_broken_env). A proof of life older than this is about a worker
    # that is gone, and never carries over (`check_learning`; review round 1 of #391, F1).
    worker_since: dict[str, float] = field(default_factory=dict)
    # A broken endpoint environment met by a check (runner.broken_endpoint_env), by endpoint id: what the latest repair
    # said (warmth._repair_broken_env) — rebuilt and restarted, or why not. `env_repair_said`: the note an answer has
    # already carried, per id (a later attempt's new note is said again). `env_repaired`: the ids whose repair the
    # facility verified done; `env_repair_tries`: repairs started per id (warmth._REPAIR_TRIES); `env_repair_tasks`: one
    # still running — its own task, so a cancelled call does not stop it between the manager's stop and its start;
    # `env_repair_causes`: the import failure each is for; `env_repair_deferred`: why one waits (work runs on the
    # endpoint the repair would restart), said on every answer until it runs. `env_repair_settling`: repair tasks a
    # teardown or a re-bind cancelled (warmth._abandon_env_repairs), until they have unwound (_settle_env_repairs).
    env_repairs: dict[str, str] = field(default_factory=dict)
    env_repair_said: dict[str, str] = field(default_factory=dict)
    env_repaired: set[str] = field(default_factory=set)
    env_repair_tries: dict[str, int] = field(default_factory=dict)
    env_repair_tasks: dict[str, asyncio.Future] = field(default_factory=dict)
    env_repair_settling: list[asyncio.Future] = field(default_factory=list)
    env_repair_causes: dict[str, str] = field(default_factory=dict)
    env_repair_deferred: dict[str, str] = field(default_factory=dict)
    # A repair that needs the USER's login first (the facility's host asks for a password / one-time code — c08's key
    # was revoked): by endpoint id, (the command the user runs in their own terminal, what the answer says, the
    # import failure it repairs). Not a
    # repair done: the next check that meets the broken environment tries again, over the connection the user opened.
    env_repair_handoff: dict[str, tuple[str, str, str]] = field(default_factory=dict)   # + the import failure
    # A teardown whose login-node ops (gce stop + delete over SSH) outlived one tool call's wait: the ops run on in
    # this task; the next teardown_endpoint call reports its result (or waits again). See stopping._teardown_endpoint.
    teardown_task: asyncio.Task[Any] | None = None
    # The last read of hpc-bridge's own footprint on the login node (commands._login_footprint): (endpoint id,
    # time.monotonic() of the read, the LoginFootprint — None for a read that failed) — reused for FOOTPRINT_REUSE_S,
    # so a status polled often sends one read a minute at most.
    footprint: tuple[str, float, Any] | None = None
    # A footprint read started for the next answer (commands._footprint_soon: status never waits for one); one at a
    # time.
    footprint_task: asyncio.Task[Any] | None = None
    # The scheduler reads that every wait on this facility shares (a waits._SchedulerReads; None: none has waited yet),
    # with when the last one was, so that waits side by side or one after another send no more than one would.
    wait_reads: Any = None
    # The endpoint `teardown_task` was started for, and whether the scheduler has said its blocks' jobs are gone — a
    # finished result is replayed only for the endpoint it belongs to, and the interim `tearing_down` notice says what
    # is true of the release (review 2026-10-05).
    teardown_eid: str | None = None
    teardown_release: bool = False
    # The finished teardown asked for a one-time code (its gate, or a denial that offered a second factor): never
    # replayed to a later call, since the code may have been entered since (stopping._replayable_teardown).
    teardown_asked_code: bool = False
    # Compute runtimes dropped (a teardown's release step, a re-bind) while a dispatch was still inside its sync-wait on
    # them: the dispatch's command is on the endpoint, so a stop must still see it — while that endpoint is the bound
    # one (warmth._retain_inflight; calls._block_work).
    released_inflight: list[ShapeRuntime] = field(default_factory=list)
    # Rows of batches another server took over, still out (live_work.let_go; pruned once ended: warmth._let_go_out).
    let_go_rows: list[LetGoRow] = field(default_factory=list)
    # Blocks let go of while D9's clock ran on them, still counted (warmth._leave_block, _settle_left_behind): in the
    # session's spend (cost._total_session_spend) until their earlier work ends and their idle bound after it passes.
    left_behind: list[LeftBehind] = field(default_factory=list)
    # Billed blocks a facility-endpoint stop, detach or switch left running (no cancel channel there; #178), so a
    # second stop or a stop after a reconnect still names them. Kept across a detach and a reconnect to the same
    # endpoint, dropped by a bind to another one (connect) and when a block on the same endpoint takes one over
    # (warmth._take_left).
    left_blocks: list[LeftBlock] = field(default_factory=list)
    # Per (endpoint, scheduler job): how far a facility stop's bank has already counted that job (its latest end, which
    # may be ahead of now). A later bank for the same job adds only the time beyond it (warmth._leave_block), so stop /
    # re-confirm cycles of one block never recount a span a tail already counted. Kept with left_blocks.
    billed_to: dict[tuple[str | None, str], float] = field(default_factory=dict)
    # The local account the last check (canary) ran as — on a facility endpoint, the identity mapping's: a stop's
    # `squeue -u` names it. Cleared with left_blocks on a bind elsewhere, and on a new Globus login.
    worker_user: str | None = None
    # The partition, account and size this session chose for the compute shape (ensure_endpoint_up partition= /
    # account= / cores= / memory_gb= / gpus= / nodes= / whole_node=, by their config keys — a size key set to None is
    # one the session cleared; warmth._repoint). A stop drops the compute shape whole; the next one starts with these
    # (warmth._shape_runtime), so the choice persists for the session as the tool says: the spend question after a
    # stop names the partition, and its result carries both. Forgotten with the binding's shapes
    # (warmth._drop_all_shapes: a connect_facility, a teardown or a detach); a new Globus login keeps them, as it keeps
    # a live shape's.
    compute_choice: dict[str, Any] = field(default_factory=dict)
    # Block environments (hpc_bridge.envs): the session's env (an envs.EnvSpec, the user's choice for both shapes' user
    # commands — never hpc-bridge's internal session), a built env asked for that is still being built (`env_pending`:
    # it becomes the session's once ready, the session's own serving meanwhile — review S4) and what became of it, said
    # once (`env_note`), what this server knows of each env by root and key (its state, a build out, when its full check
    # last passed), whether "installing runs build code" was said, and the runner env builds and checks go to — the
    # login node's own user endpoint for them, never the login shape's workers — with the endpoint and config it was
    # made for (`env_runner_key`: another is a new runner). Like the choice above they outlive a stop, and are
    # forgotten with the binding (warmth._drop_all_shapes).
    env_spec: Any = None
    env_seq: int = 0   # each `choose` of an env: one that waited while a later one ran applies nothing (review R2-S6)
    env_pending: Any = None
    env_note: str | None = None
    env_failed: Any = None   # the pending env whose build failed, for the answer that says so (`env_failed`, once)
    env_known: dict[str, Any] = field(default_factory=dict)
    env_said_install: bool = False
    env_runner: Any = None
    env_runner_key: Any = None
    # The facility's billing unit, from its allocation listing (connect_facility: e.g. "SU"); None: not known, and the
    # terms' cost says "billing units" — unless the registry states the allocation's own unit for the block's partition
    # (catalog `Defaults.allocation_units`), which the terms convert to. Forgotten with the binding's shapes
    # (warmth._drop_all_shapes).
    charge_unit: str | None = None
    # connect_facility answered while the login node was still coming up, on a facility whose entry can list the user's
    # allocations, and none has listed them since: ensure_endpoint_up(shape="login") says so once the node is up.
    allocations_unread: bool = False
    # Where the bound facility's DEFAULT partition and account came from (the registry, an env preset, a facility you
    # bring yourself), whether its entry says an account is needed, and its account hint: recorded with the binding
    # (connect_facility, the startup pin), read for every block's terms (terms.block_terms). None: unknown (local
    # dev).
    terms_origin: TermsOrigin | None = None
    # What the one ask for the stewards' optional exchange consent says (login_gate.ask_exchange_consent), when a
    # placement here asked it: said once, by the next answer that says such a note for this facility
    # (login_gate.take_consent_note) — the placing call's own, or, where a background loop placed, the next call's.
    exchange_note: str = ""
    # When each scheduler job on the bound endpoint was first proven up (a check or a command reporting it), keyed
    # (endpoint id, job): never moved later, so a block dated by its job keeps its real age (for its walltime) however
    # often a switch, a stop or a reconnect let go of it and it answered again (warmth._answering_block_since).
    # Bounded; kept for the endpoint a reconnect binds again, like `billed_to`, and dropped by a bind to another one.
    job_seen_since: dict[tuple[str | None, str], float] = field(default_factory=dict)
    # Per shape: the reservation governance.block_admission just made for the block this ensure_endpoint_up confirms,
    # until bring_up._ensure_up_once binds it to that block (`Block.reservation`) in the same call.
    block_reserved: dict[str, str] = field(default_factory=dict)
    # …and every reservation of a call still on its way to its block (governance._admit_block to the end of
    # bring_up._ensure_up_pass): a second yes meanwhile waits for it, and a stop never takes it for a block gone.
    block_confirming: set[str] = field(default_factory=set)
    # …and those no block came of that the ledger could not be written to give back, with why: tried again at the next
    # yes or stop (governance._drop_owed).
    block_drops_owed: dict[str, str] = field(default_factory=dict)
    # How many stops, teardowns and re-binds let go of the compute block here, or found none up: a yes that was waiting
    # while one did is spent (bring_up._Yes, warmth.check_not_let_go).
    compute_stops: int = 0
    # …and that count as each call now on its way with a yes to a compute block began (bring_up._on_its_way): one equal
    # to the count now is a yes nothing has spent, which may still start its block (stopping._beside_a_newer_block).
    block_yeses: list[int] = field(default_factory=list)
    # How many blocks the user's yeses asked for here (`Block.number`), and those that may still have a job, by number,
    # each with the endpoint it was asked for on (None: not known yet): every one but those the scheduler refused, and
    # those a release cleared that began after their yes and was confirmed (cost.all_gone). A stop's `down` needs every
    # one asked for since it began to be cleared (stopping._beside_a_newer_block).
    blocks_asked: int = 0
    blocks_open: dict[int, str | None] = field(default_factory=dict)
    # Guards this facility's state, so concurrent tool calls can't race it: held for moments, never while something
    # outside is waited for. One lock per facility: a call on one never waits for another's.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # Whose turn it is to bring a shape up, stop, tear down or re-bind, which may take minutes (`turns.Turns`).
    turns: Turns = field(init=False)
    # The drivers of the blocks that a switch of terms, or a batch's next block, let go of, whose jobs hpc-bridge ends
    # itself: until the scheduler lists them no more (counterpart_driver.end_switched). `ending`: held by the one that
    # is at it, never under `lock`.
    leaving: list[BlockDriver] = field(default_factory=list)
    ending: asyncio.Lock = field(default_factory=asyncio.Lock)
    # Held by the one transfer_file that is under way here (transfer._there), never under `lock`.
    transferring: asyncio.Lock = field(default_factory=asyncio.Lock)
    # every block derived from a batch's rows whose terms an answer of THIS process quoted (`block_terms.quote_key`:
    # the client told, the facility, endpoint, partition, account and size): a yes starts a derived block only when it
    # is one of them — a new sized batch's (review round 2) and a resumed one's (round 1): one call had started a block
    # no answer had shown.
    # Cleared by a re-bind or a teardown (`warmth._drop_all_shapes`) and by any switch of the terms (`warmth._repoint`):
    # a quote is for the terms it showed (round 3); a stop keeps them, as it keeps `compute_choice`
    batch_quoted: set[Any] = field(default_factory=set)
    # The terms of a block of this facility that an answer last stated to each conversation (`Agent.consent`), whichever
    # tool's (calls.note_stated): a yes to a bigger block than those starts nothing and is asked again
    # (bring_up._checked_args). None stated: the yes and the terms it names may come in one call. Cleared by a re-bind
    # or a teardown (`warmth._drop_all_shapes`); a stop keeps them, as it keeps `compute_choice`. A client's own entry
    # here, and in `batch_quoted` and `earlier_told`, goes when it leaves (`core.Core.release_client`).
    stated_terms: dict[str, BlockTerms] = field(default_factory=dict)
    # Batch phase 1 (work_queue): this process's live part of each batch it admits for on this facility's block,
    # by id. Batch phase 3a (work_queue): the same of each campaign here — its pool's runner and the chunks it has
    # out; the batches and campaigns themselves are the ledger's.
    batches: dict[str, Any] = field(default_factory=dict)
    campaigns: dict[str, Any] = field(default_factory=dict)
    # When the Jobs-mode meter last read this facility's accounting (hpc_bridge.governance)
    jobs_meter_at: float = 0.0
    # The re-bind guard (sched_channel.rebind_guard): every bound tool call in flight and the re-bind under way
    # (sched_channel.InFlight, by an entry's own key) — connect_facility and teardown_endpoint answer busy while one
    # runs, and a bound call that starts during a re-bind does too. Shared by every agent of this server: they share the
    # session's binding.
    calls_in_flight: dict[object, Any] = field(default_factory=dict)
    # A re-bind refused for a call in flight (sched_channel.InFlight, `waiting`): new counted calls are held off for
    # sched_channel.REBIND_WAIT_S after its last try, so overlapping calls cannot keep it out for ever. None: no re-bind
    # waits.
    rebind_waiting: Any = None
    # Billed blocks EARLIER server processes of this hpc-bridge left (hpc_bridge.earlier): what this process last read
    # of them per endpoint, from the ledger's `block` records checked against the scheduler — to name them (connect, the
    # spend question), reuse one on the same terms, and never add a second block unasked. `earlier_told`: the blocks a
    # spend question of this process named, as (the client told, the endpoint, job or "req:<request>"): a yes after that
    # is given knowing.
    earlier: dict[str, EarlierView] = field(default_factory=dict)
    earlier_told: set[tuple[str, str, str]] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.turns = Turns(self.lock)

    @property
    def key(self) -> str:
        """This facility, as the envelopes (jobs), the session's spend (cost) and `FacilityManager.facilities` key it:
        the catalog id of the entry connect_facility bound (`bound_entry`), else the catalog id the startup pin resolved
        to (`pinned_machine`), else the facility's own name, else its endpoint id. A pin and a connect to one machine
        are one facility, however either spelled it — its id, its subject or an alias (review rounds 2 to 4, N3, N6 and
        the connect's own case). Records an older version keyed by another spelling (a facility endpoint's name, a
        connect's typed alias) are not read, and nothing rewrites them (review round 5: a rewrite stranded a live older
        server's records). An SSH pin's key is the one it always had: its facility's name is that id."""
        connected = self.bound_entry.id if self.bound_entry is not None else self.machine
        return str(connected or self.pinned_machine or meta_of(self.facility).name or self.state.endpoint_id
                   or "local")

    @property
    def names(self) -> set[str]:
        """Every name this facility answers to: its key, the name connect_facility was given, its catalog entry's id and
        subject, and — one route of a facility with two — the facility's own."""
        entry = self.bound_entry
        given = {self.key, self.machine, self.pinned_machine}
        if entry is not None:
            given |= {entry.id, entry.subject, *entry.facility_names()}
        return {name for name in given if name}

    @property
    def implicit(self) -> bool:
        """Nothing chose this facility: the server's local default, before any connect_facility
        (binding._default_local_facility marks it)."""
        return meta_of(self.facility).implicit


@dataclass(frozen=True)
class Pin:
    """What HPC_BRIDGE_MACHINE resolved to when the server started (binding.make_facility). The variable may name a
    facility by its id, its subject or an alias, so the env presets follow what it resolved to (binding._names_machine),
    not how it was spelled."""

    machine: str           # the variable's value
    entry: CatalogEntry    # the entry the facility was built from: one route's (CatalogEntry.route), never two
    origin: TermsOrigin | None = None      # where its default terms came from
    offer: str | None = None               # the facility id whose personal route it points at (binding.offer_of)
    choice: tuple[str, str] | None = None  # (registry id, route), of a facility with two: every client's first choice


class UnknownFacility(ValueError):
    """A call named a facility the session is not connected to. Nothing ran."""

    def __init__(self, name: str, connected: list[str]) -> None:
        self.name, self.connected = name, connected
        have = f"Connected: {', '.join(connected)}." if connected else "No facility is connected."
        super().__init__(f"facility={name!r} is not connected, so nothing ran. {have} Call connect_facility({name!r}) "
                         "first, or leave facility= out for the facility you connected last.")


class OtherFacility(ValueError):
    """A call named one facility, and by its id something that is on another. Nothing ran."""

    def __init__(self, ident: str, home: str, named: str) -> None:
        super().__init__(f"{ident} is on {home}, not on {named}, so nothing ran. Make the call again with "
                         f"facility={home!r}, or without facility=: an id says which facility it is on.")


class FacilityManager:
    """The facilities one session is bound to, in the order they were bound. Its clients share them."""

    def __init__(self) -> None:
        self.pin: Pin | None = None   # the startup pin, once its facility was built; None: no pin, or one that failed
        self._bound: list[FacilityContext] = []
        self._default: FacilityContext | None = None
        # The local default the server started on and its scratch root, where nothing chose a facility (`start`). Kept,
        # for the first connect takes the context they were in.
        self._unchosen: tuple[Facility, str] | None = None

    @property
    def contexts(self) -> tuple[FacilityContext, ...]:
        """Every facility of the session, in the order they were bound."""
        return tuple(self._bound)

    @property
    def facilities(self) -> dict[str, FacilityContext]:
        """Every facility of the session by its key. Read afresh: a key follows what the facility is bound to."""
        return {c.key: c for c in self._bound}

    @property
    def default(self) -> FacilityContext:
        """The facility of a call that names none, of the client the server started with: the last one it connected,
        else the startup's. (Another client's: `context.AppCtx.last`.)"""
        if self._default is None:
            raise RuntimeError("no facility context: the session was not started")
        return self._default

    @property
    def pinned_route(self) -> dict[str, str]:
        """The route the startup pin settled for a facility with two, by its registry id: each client's choice for it
        to start with (`ClientCtx.route_chosen`)."""
        return dict([self.pin.choice]) if self.pin is not None and self.pin.choice is not None else {}

    def bind(self, context: FacilityContext, *, default: bool = True) -> FacilityContext:
        """Add `context` to the session's facilities (once), and make it the default unless told not to."""
        if not self._bound and context.implicit:
            self._unchosen = context.facility, context.scratch_root
        if not any(c is context for c in self._bound):
            self._bound.append(context)
        if default or self._default is None:
            self._default = context
        return context

    def start(self) -> FacilityContext:
        """Where another client starts, whatever the first one has connected since: the facility the server started on,
        or, where nothing chose one, a local default of its own, which its first connect takes."""
        if self._unchosen is None:
            return self._bound[0]
        facility, scratch_root = self._unchosen
        return self.bind(FacilityContext(facility=facility, scratch_root=scratch_root), default=False)

    def leave(self, context: FacilityContext) -> None:
        """A client is on `context` no more: a local default nothing chose, with nothing running on it, goes with it."""
        if context.implicit and not (context.batches or context.campaigns or context.calls_in_flight):
            self.drop(context)

    def find(self, name: str) -> FacilityContext:
        """The bound facility a call names: by its key, else by any other name it answers to when only one does (a
        facility's own name, with one of its two routes bound). Raises UnknownFacility."""
        connected = {key: c for key, c in self.facilities.items() if not c.implicit}
        if name in connected:
            return connected[name]
        named = [c for c in connected.values() if name in c.names]
        if len(named) != 1:
            raise UnknownFacility(name, list(connected))
        return named[0]

    def drop(self, context: FacilityContext) -> None:
        """Take `context` out of the session (never the default: something is always bound). The caller has let go of
        what it held."""
        if context is not self._default:
            self._bound = [c for c in self._bound if c is not context]
