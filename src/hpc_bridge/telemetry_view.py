"""What an agent reads of its nodes: the `node_telemetry` tool (vault `Modules/telemetry.md`).

The same rows as the user's page (hpc_bridge.dashboard): `telemetry.by_holder` joins the samples with the ledger and
says what is billed, what nobody sampled and which rules hold. Here they are cut to what fits an agent's context: a
line per job, block or campaign, and a page of its nodes, those that look wrong first. This module decides only:

- WHAT the call may see (`_Look.scope`). With no id, what this session's facilities hold. A swarm's nodes are its
  coordinator's to see, and a worker of a swarm sees the nodes it holds now and nothing else: any other id, another
  agent's or none at all, gets one and the same answer, so no answer tells a worker that something exists.
- how much is sent: the bounds below.
- how recent it is: the mailboxes of what was asked for are read first (`telemetry.refresh`: a few seconds at most,
  never under app.lock). The answer is always the ledger's, and says how old its newest sample is.

It starts, changes and bills nothing."""
from __future__ import annotations

import asyncio
import sqlite3
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from typing import Any, NoReturn

from . import config, ledger_session, services, swarm, telemetry
from .agents import Agent
from .context import AppCtx, facility_key
from .facility_manager import FacilityContext, UnknownFacility
from .ledger import JOB_LIVE, Ledger, LedgerError
from .models import TelemetryHolder, TelemetryNode, TelemetrySeries, TelemetryView
from .telemetry import Holding, Point

HOURS_MAX = telemetry.KEEP_S / 3600.0   # no sample is kept longer
HOURS_MIN = 0.1          # the flags read a node's last IDLE_N samples, one a minute
LIMIT_MAX = 50           # nodes in one answer, at most
HOLDERS_MAX = 20         # records in one answer: those its nodes are of, and more up to this many
SERIES_NODES = 4         # nodes in one answer with their series
SERIES_POINTS = 20       # points a node's series has
CUSTOM_WHOLE_NODES = 4   # an answer of at most this many nodes has all of each one's own numbers (24 at most)…
CUSTOM_EACH = 6          # …a longer one this many a node: 50 nodes' 24 each would be most of the answer
_ID_SHOWN = 80           # of a name we do not know, said back

_BLOCK_AT = "block at "  # the id of a compute block at a facility other than the current one

# when a swarm's node counts as its worker's (Ledger.bind_handle)
_BINDS = "A node given to you is yours from your first command on it."

_Key = tuple[str, str]   # a record: its kind and its ref (as steward_box and telemetry.by_holder key them)

# The one thread the answers are read in. With 200 nodes a read takes tens of ms, most of it Python over their samples,
# and the event loop serves every other client meanwhile. One thread, not one a call: they share the interpreter with
# the loop, so more of them would answer no sooner and keep the loop waiting its turn behind them all.
_READER = ThreadPoolExecutor(max_workers=1, thread_name_prefix="node-telemetry")

# what each flag (telemetry.flags_of) means, and what an agent can do about it
_IDLE_FOR = f"in each of its last {telemetry.IDLE_N} samples"
_NOT_IDLE = "no sign that it is idle or that it ended"
MEANINGS = {
    "oom_kill": "critical: the job's memory limit killed a process on this node. Its result may be missing or partial: "
                "use less memory, or ask for more, before it runs again.",
    "mem_near_limit": f"warning: the job uses {100 * telemetry.MEM_NEAR:.0f} % or more of its memory limit here. Past "
                      "the limit its processes are killed: use less, or ask for more memory next time.",
    "gpu_idle_billed": f"serious: every GPU of the job here was under {telemetry.GPU_IDLE_PCT:.0f} % {_IDLE_FOR}, "
                       "while the job bills GPUs. Check that its program still runs and uses them; end what has no "
                       "work left.",
    "cpu_idle_billed": f"warning: the job used under {telemetry.CPU_IDLE_PCT:.0f} % of its CPUs here {_IDLE_FOR}, "
                       "while it bills. Check that its program still runs; end what has no work left.",
    "unread": f"unknown: its samples could not be read lately, so what it does now is not known: {_NOT_IDLE}.",
    "no_sample": f"unknown: no sample came from it yet: {_NOT_IDLE}.",
    "silent": f"unknown: its samples stopped coming: {_NOT_IDLE}. status(id) says whether its job still runs.",
}


class _Refused(Exception):
    """The call is refused: `reason`, and what to say."""

    def __init__(self, reason: str, notice: str) -> None:
        super().__init__(notice)
        self.reason, self.notice = reason, notice


@dataclass(frozen=True)
class _Ask:
    """The call's arguments, bounded: `clamped` says which were."""

    id: str | None
    facility: str | None
    hours: float
    series: bool
    offset: int
    limit: int
    clamped: tuple[str, ...] = ()


@dataclass(frozen=True)
class _Scope:
    """What the call may see, and which mailboxes bring it.

    `only`: these records, each shown whatever its state. None: all that `facilities` hold, less the swarms in `hidden`.
    `nodes`: of a swarm's job, by its ref, only the nodes with these indices, and nothing of the whole job's bill.
    `slices`: of those nodes ((ref, index)), only what is these slices' own (a whole node is its slice 0).
    `given`: the caller is a worker, and each of its nodes ((ref, index)) was given to it then: nothing older is shown.
    `used`: … and it sent its first command to each of its slices ((ref, index, slice)) then, which cleared the slice:
    services said before are its last holder's, and one it sent nothing to has none of its own.
    `boxes`: the mailboxes to read first (None: every one this process may read). `empty`: what to say when there is
    nothing to show."""

    only: frozenset[_Key] | None = None
    facilities: frozenset[str] = frozenset()
    hidden: frozenset[str] = frozenset()
    nodes: Mapping[str, frozenset[int]] = field(default_factory=dict)
    slices: Mapping[tuple[str, int], frozenset[int]] = field(default_factory=dict)
    given: Mapping[tuple[str, int], float] | None = None
    used: Mapping[tuple[str, int, int], float] | None = None
    boxes: frozenset[_Key] | None = None
    notes: tuple[str, ...] = ()
    empty: str = ""


async def answer(app: AppCtx, agent: Agent, *, id: str | None = None, facility: str | None = None,  # noqa: A002
                 hours: float = 1.0, detail: str = "summary", offset: int = 0, limit: int = 16) -> TelemetryView:
    """node_telemetry's answer. Never raises for what an agent sent, nor for a ledger that cannot be read."""
    try:
        ask = _asked(id, facility, hours, detail, offset, limit)
        led = ledger_session.ledger_if_any(app)
        if led is None:
            return TelemetryView(phase="empty", hours=ask.hours, notice=_said(
                *ask.clamped, "Nothing is recorded on this machine yet: no job, block or campaign was started here."))
        look = _Look(app, led, agent, ask)
        scope = look.scope()
        unread = await _refreshed(app, led, scope)
        while True:
            view = await asyncio.get_running_loop().run_in_executor(
                _READER, _read, look, scope, unread, telemetry.on(app))
            # what may be seen is decided again now: while it waited, a worker's node may have gone to another worker
            if (now_seen := look.scope()) == scope:
                return view
            scope = now_seen
    except _Refused as exc:
        return TelemetryView(phase="refused", reason=exc.reason, notice=exc.notice)
    except (LedgerError, sqlite3.Error) as exc:
        return TelemetryView(phase="refused", reason="ledger_unreadable", notice=(
            f"hpc-bridge's ledger, which keeps the samples, could not be read ({type(exc).__name__}: "
            f"{str(exc).rstrip('.')[:200]}). Call again; if it still cannot be read, tell the user."))


def _read(look: _Look, scope: _Scope, unread: str, sampled: bool) -> TelemetryView:
    """The answer, read in `_READER`'s thread. (Of the app, `named` reads only which facilities are bound.)"""
    with look.led.snapshot() as led:
        return _view(led, look.ask, scope, unread, telemetry._now(), replace(look, led=led).named, sampled=sampled)


def _said(*parts: str) -> str:
    return " ".join(p for p in parts if p)


def _echo(name: str) -> str:
    return repr(name if len(name) <= _ID_SHOWN else name[:_ID_SHOWN] + "…")


def _back(hours: float) -> str:
    return "hour" if hours == 1 else f"{hours:g} hours"


def _asked(ident: str | None, facility: str | None, hours: float, detail: str, offset: int, limit: int) -> _Ask:
    if detail not in ("summary", "series"):
        raise _Refused("bad_detail", f"detail is \"summary\" or \"series\", not {_echo(str(detail))}.")
    if not telemetry._real(hours) or hours <= 0:
        raise _Refused("bad_hours", f"hours is how far back to look: a number above 0, {HOURS_MAX:.0f} at most.")
    clamped = []
    if hours < HOURS_MIN:
        hours = HOURS_MIN
        clamped.append(f"hours was raised to {HOURS_MIN:g}: a node is sampled once a minute, and its flags read the "
                       f"last {telemetry.IDLE_N}.")
    if hours > HOURS_MAX:
        hours = HOURS_MAX
        clamped.append(f"hours was cut to {HOURS_MAX:.0f}: samples are kept that long.")
    if not 1 <= limit <= LIMIT_MAX:
        limit = max(1, min(limit, LIMIT_MAX))
        clamped.append(f"limit was set to {limit}: it is 1 to {LIMIT_MAX}.")
    if offset < 0:
        offset = 0
        clamped.append("offset was set to 0.")
    series = detail == "series"
    return _Ask(id=(ident or "").strip() or None, facility=(facility or "").strip() or None, hours=float(hours),
                series=series, offset=offset, limit=min(limit, SERIES_NODES) if series else limit,
                clamped=tuple(clamped))


async def _refreshed(app: AppCtx, led: Ledger, scope: _Scope) -> str:
    """Newer samples of what was asked for, where they come in time; what to say where they do not."""
    if not telemetry.on(app):
        return config.TELEMETRY_IS_OFF_WORDS
    if scope.only is not None and not scope.only:
        return ""
    try:
        late = await telemetry.refresh(app, led, scope.boxes)
    except Exception as exc:  # noqa: BLE001 — a read that fails never costs the answer: the ledger has the samples kept
        return f"No newer sample could be read now ({type(exc).__name__}): these are the ones already kept."
    if not late:
        return ""
    return (f"{late} mailbox{'es' if late > 1 else ''} the samples come through could not be read now: these are the "
            "ones already kept.")


# ---- what the call may see -------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class _Look:
    """Who asks, and for what: `scope` says what of it is shown, or refuses."""

    app: AppCtx
    led: Ledger
    agent: Agent
    ask: _Ask

    def scope(self) -> _Scope:
        if (leads := self.leads()) is not None:
            return self._leads_scope(leads)
        held = self._held()
        if held is not None:
            return self._workers(held)
        if self.ask.id is not None:
            return self._of_id(self.ask.id)
        hidden = frozenset(str(s["id"]) for s in self.led.swarms() if not self._mine(s))
        if (name := self.ask.facility) is not None:
            ctx = self._bound(name)
            keys = [ctx.key if ctx is not None else name]
            notes = () if ctx is not None else (
                f"{_echo(name)} is not connected here: this is what this machine's records hold of it.",)
        else:
            keys = sorted({facility_key(v) for v in self.app.views() if not v.here.implicit})
            notes = ()
            if not keys:
                return _Scope(only=frozenset(), empty=(
                    "No facility is connected, so this session holds nothing to show. connect_facility binds one; an "
                    "id, or facility=, shows what this machine's records hold."))
        at = ", ".join(k if len(k) <= _ID_SHOWN else k[:_ID_SHOWN] + "…" for k in keys)
        return _Scope(facilities=frozenset(keys), hidden=hidden, notes=notes, empty=(
            f"No job, block or campaign at {at} runs now or was sampled in the last {_back(self.ask.hours)}."))

    def _mine(self, sw: Mapping[str, Any]) -> bool:
        """This agent coordinates the swarm, or leads it (as swarm_nodes.status decides it)."""
        return swarm.manages(self.agent, dict(sw))

    def _bound(self, name: str) -> FacilityContext | None:
        try:
            return self.app.facility_manager.find(name)
        except UnknownFacility:
            return None

    def _names(self, name: str) -> set[str]:
        """Every name of the facility the call named."""
        ctx = self._bound(name)
        return {name} if ctx is None else {name, ctx.key, *ctx.names}

    # -- the lead of a swarm
    def leads(self) -> str | None:
        """The swarm this agent manages for its coordinator, where it does."""
        role = swarm._role(self.app, self.agent)
        return role[1] if role is not None and role[0] == "swarm_lead" else None

    def _leads_scope(self, sid: str) -> _Scope:
        """A lead's: the swarm it manages, one of its jobs or one of its nodes, and nothing else."""
        ident, sw = self.ask.id or sid, self.led.swarm(sid)
        if ident == sid:
            return self._swarm(ident, sw)
        handle = self.led.swarm_handle(ident.partition(".")[0])
        if handle is not None and handle["swarm_id"] == sid:
            return self._swarm(ident, sw, handle)
        if (self.led.swarm_of_job(ident) or {}).get("id") == sid:
            return self._swarm(ident, sw, job=ident)
        raise _Refused("unknown_id", f"No {_echo(ident)} that is yours. A lead sees the swarm it manages and nothing "
                       f"else: leave id out, or give {sid}, or the id of one of its jobs or nodes.")

    # -- a worker of an open swarm
    def _held(self) -> list[dict[str, Any]] | None:
        """The nodes a worker of an open swarm holds now: their `swarm_handle` rows, each with its swarm's row (`sw`).
        None: the agent is no worker — it coordinates an open swarm, or no swarm is open that it works for."""
        role = swarm._role(self.app, self.agent)
        if role is not None and role[0] == "swarm_open":
            return None
        ever = [{**h, "sw": s} for s in self.led.swarms(states=("open", "closing")) if not self._mine(s)
                for h in self.led.swarm_handles(str(s["id"]))
                if self.agent.name and h.get("agent_id") == self.agent.name]
        if not ever and (role is None or role[0] != "swarm_worker"):
            return None
        return [h for h in ever if h.get("released_at") is None]

    def _workers(self, held: Sequence[dict[str, Any]]) -> _Scope:
        """A worker's: the nodes it holds — all of them, those of one swarm, or one — and nothing else."""
        ident, name = self.ask.id, self.ask.facility
        if ident is not None:
            handle = ident.partition(".")[0]   # (a command's id on a node, hnd-….n, is its node's)
            mine = [h for h in held if h["handle"] == handle or h["sw"]["id"] == ident]
            if not mine:
                was = self.led.swarm_handle(handle)
                if was is not None and self.agent.name and was.get("agent_id") == self.agent.name:
                    raise _Refused("released", f"{handle} is given back: its node is not yours any more.")
                raise _Refused("unknown_id", f"No {_echo(ident)} that is yours. While its swarm is open, a worker sees "
                               "the nodes it holds and nothing else: leave id out, or give the hnd- handle of one. "
                               f"{_BINDS}")
            held = mine
        if name is not None:
            names = self._names(name)
            held = [h for h in held if h["sw"].get("facility") in names]
        nodes, slices = _nodes_of(held)
        given: dict[tuple[str, int], float] = {}
        for h in held:   # (of a node it holds more than one slice of: since the last was given)
            at = str(h["job_id"]), int(h["node_idx"])
            given[at] = max(float(h["assigned_at"]), given.get(at, 0.0))
        return _Scope(only=frozenset(("job", ref) for ref in nodes),
                      boxes=frozenset(("swarm", str(h["sw"]["id"])) for h in held), nodes=nodes, slices=slices,
                      given=given, used=_used_since(self.led, held),
                      empty=f"You hold no node{'' if name is None else f' at {_echo(name)}'} now. {_BINDS}")

    # -- any other agent: what an id names
    def _unknown(self, ident: str) -> NoReturn:
        """The one answer for an id nobody has, and for that of a swarm another agent coordinates."""
        raise _Refused("unknown_id", f"No {_echo(ident)} in this machine's records that you may see (a swarm's nodes "
                       "are shown to its coordinator, and to a worker its own). status() lists what there is.")

    def _of_id(self, ident: str) -> _Scope:
        kind = ident.partition("-")[0]
        if ident == "block":
            return self._this_block(self.ask.facility)
        if ident.startswith(_BLOCK_AT):   # as an answer names one that is not just "block" (`_names_of`)
            at, one, which = ident.removeprefix(_BLOCK_AT).partition(" (")
            self._at(ident, at)
            if one:
                return self._block_of(ident, at, which.removesuffix(")"))
            return self._block_at(at)
        if kind == "job":
            return self._job(ident)
        if kind == "swm":
            return self._swarm(ident, self.led.swarm(ident))
        if kind == "hnd":
            handle = self.led.swarm_handle(ident.partition(".")[0])
            if handle is None:
                self._unknown(ident)
            return self._swarm(ident, self.led.swarm(str(handle["swarm_id"])), handle)
        if kind == "camp":
            return self._campaign(ident, self.led.campaign(ident))
        if kind == "batch":
            return self._batch(ident)
        raise _Refused("bad_id", "id takes a job-, batch-, camp-, swm- or hnd- id, or \"block\" for the compute "
                       f"block; not {_echo(ident)}. Without one: all that this session's facilities hold.")

    def _at(self, ident: str, home: Any) -> None:
        """The facility the call named, where it did, is the one the id is at."""
        if self.ask.facility is not None and home and str(home) not in self._names(self.ask.facility):
            raise _Refused("other_facility", f"{ident} is at {home}, not at {_echo(self.ask.facility)}: leave facility "
                           "out.")

    def _job(self, ident: str) -> _Scope:
        job = self.led.job(ident)
        if job is None:
            self._unknown(ident)
        if (sw := self.led.swarm_of_job(ident)) is not None:
            return self._swarm(ident, sw, job=ident)
        camp = self.led.campaign_of_block(job) or next(
            (m for m in self.led.campaigns() if m.get("job_id") == ident), None)
        if camp is not None:
            return self._campaign(ident, camp, f"{ident} is a job of {camp['id']}: all that campaign's nodes are "
                                  "shown.")
        env = self.led.envelope(str(job["envelope_id"])) if job.get("envelope_id") else None
        self._at(ident, (env or {}).get("facility"))
        if job.get("source") == "pool_block":   # (its block record stands for it on the page)
            blocks = [b for b in self.led.open_blocks(since=0.0) if b.get("row") == ident]
            if blocks:
                return self._blocks(blocks[-1:])
        return _Scope(only=frozenset({("job", ident)}), boxes=frozenset({("job", ident)}))

    def _swarm(self, ident: str, sw: Mapping[str, Any] | None, handle: Mapping[str, Any] | None = None,
               job: str | None = None) -> _Scope:
        """A swarm's jobs, the one of them that `job` names, or the one node that `handle` is for."""
        if sw is None or not self._mine(sw):
            self._unknown(ident)
        self._at(ident, sw.get("facility"))
        if sw.get("job_id") in (None, "", "submitting"):
            return _Scope(only=frozenset(), empty=f"{sw['id']} has no job yet, so it holds no node.")
        nodes, slices = _nodes_of([] if handle is None else [handle])
        refs = nodes or ([job] if job is not None else [str(j["id"]) for j in self.led.swarm_jobs(str(sw["id"]))])
        back = handle is not None and handle.get("released_at") is not None
        return _Scope(only=frozenset(("job", ref) for ref in refs), boxes=frozenset({("swarm", str(sw["id"]))}),
                      nodes=nodes, slices=slices,
                      notes=(f"{ident} is given back: this is its node as it is now, for whoever holds it.",)
                      if back else ())

    def _campaign(self, ident: str, camp: Mapping[str, Any] | None, note: str = "") -> _Scope:
        if camp is None:
            self._unknown(ident)
        self._at(ident, camp.get("facility"))
        key = ("campaign", str(camp["id"]))
        # (a block of it that is a node job has a mailbox of its own)
        blocks = self.led.campaign_blocks(str(camp["id"]), states=JOB_LIVE)
        return _Scope(only=frozenset({key}), boxes=frozenset({key, *(("job", str(j["id"])) for j in blocks)}),
                      notes=(note,))

    def _batch(self, ident: str) -> _Scope:
        """The nodes a batch runs on: its campaign's, or its facility's compute block's."""
        if not self.led.has_batch(ident):
            self._unknown(ident)
        batch = self.led.batch(ident)
        self._at(ident, batch.get("facility"))
        if batch.get("campaign_id"):
            camp = str(batch["campaign_id"])
            return self._campaign(ident, self.led.campaign(camp), f"{ident} runs on {camp}: all that campaign's nodes "
                                  "are shown.")
        scope = self._compute_block(batch.get("endpoint_id"), str(batch.get("facility")))
        return replace(scope, notes=(f"{ident} runs on the compute block: all of the block is shown.",)) \
            if scope.only else scope

    def _this_block(self, name: str | None) -> _Scope:
        """The compute block of the facility named, else of the agent's current one."""
        ctx = self.app.here if name is None else self._bound(name)
        if ctx is not None and ctx.implicit:
            raise _Refused("no_facility", "No facility is connected, so there is no compute block to show: "
                           "connect_facility binds one, or name one with facility=.")
        here = self._compute_block(None, ctx.key if ctx is not None else str(name))
        mine = self._compute_block(ctx.state.endpoint_id, ctx.key) if ctx is not None else here
        return mine if mine.only else here   # (none on its endpoint: one that an earlier endpoint of it left up)

    def _keys(self, name: str) -> tuple[str, ...]:
        """The facility's names in the records: `name` as given, and the key of the bound facility that answers to it.
        A facility with two routes has two, and a block keeps the name of the route it came up by."""
        ctx = self._bound(name)
        return (name,) if ctx is None or ctx.key == name else (name, ctx.key)

    def _block_at(self, name: str) -> _Scope:
        """The compute block of the facility `name`: of the first of its names in the records that has one."""
        found = [self._compute_block(None, key) for key in self._keys(name)]
        return next((scope for scope in found if scope.only), found[-1])

    def _block_of(self, ident: str, facility: str, which: str) -> _Scope:
        """The one block of the facility whose scheduler's id, or whose request, is `which`: up or not, and whenever."""
        keys = self._keys(facility)
        blocks = [b for b in self.led.open_blocks(since=0.0)
                  if b.get("facility") in keys and which and which in (b.get("job"), b["request"])]
        if not blocks:
            self._unknown(ident)
        return self._blocks(blocks[-1:])

    def named(self, name: str) -> frozenset[_Key]:
        """The records that `name`, a block's in an answer, stands for when it is given as an id."""
        try:
            scope = self._this_block(None) if name == "block" else self._block_at(name.removeprefix(_BLOCK_AT))
        except _Refused:   # no facility is the current one
            return frozenset()
        return scope.only or frozenset()

    def _compute_block(self, endpoint_id: Any, facility: str) -> _Scope:
        """The compute block up on an endpoint (one not known: at the facility); none up, the last one there was."""
        since = telemetry._now() - self.ask.hours * 3600.0
        blocks = [b for b in self.led.open_blocks(since=since)
                  if (b["endpoint_id"] == endpoint_id if endpoint_id else b.get("facility") == facility)]
        up = set(self.led.live_records())
        return self._blocks([b for b in blocks if _block_key(b) in up] or blocks[-1:], empty=(
            f"No compute block at {_echo(facility)} is up, or was in the last {_back(self.ask.hours)}."))

    def _blocks(self, blocks: Sequence[Mapping[str, Any]], *, empty: str = "") -> _Scope:
        """Block records, each with its own mailbox and, where it is a node job, that job's."""
        return _Scope(only=frozenset(_block_key(b) for b in blocks), empty=empty, boxes=frozenset(
            [_block_key(b) for b in blocks] + [("job", str(b["row"])) for b in blocks if b.get("row")]))


def _nodes_of(handles: Iterable[Mapping[str, Any]]) -> tuple[dict[str, frozenset[int]],
                                                             dict[tuple[str, int], frozenset[int]]]:
    """The nodes these handles are for, by their swarm's job, and the slices of each (`_Scope.nodes`, `.slices`)."""
    nodes: dict[str, set[int]] = {}
    slices: dict[tuple[str, int], set[int]] = {}
    for h in handles:
        ref, idx = str(h["job_id"]), int(h["node_idx"])
        nodes.setdefault(ref, set()).add(idx)
        slices.setdefault((ref, idx), set()).add(int(h["slice_idx"]))
    return {ref: frozenset(i) for ref, i in nodes.items()}, {at: frozenset(i) for at, i in slices.items()}


def _used_since(led: Ledger, handles: Iterable[Mapping[str, Any]]) -> dict[tuple[str, int, int], float]:
    """When the first command was sent with each of these handles, by its slice (`_Scope.used`)."""
    return {(str(h["job_id"]), int(h["node_idx"]), int(h["slice_idx"])): at for h in handles
            if (at := led.first_sent(str(h["handle"]))) is not None}


def _block_key(b: Mapping[str, Any]) -> _Key:
    return "block", f"{b['endpoint_id']}/{b['request']}"


# ---- the answer ------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class _Row:
    """A node of the answer: its holder (its place in the list of them) and what was heard of it."""

    holder: int
    h: Holding


def _view(led: Ledger, ask: _Ask, scope: _Scope, unread: str, now: float,
          named: Callable[[str], frozenset[_Key]], *, sampled: bool = True) -> TelemetryView:
    start = now - ask.hours * 3600.0
    notes = [*ask.clamped, *scope.notes, unread]
    holders: list[dict[str, Any]] = []
    if scope.only is None or scope.only:
        # each node's newest samples are all that its row and its flags read
        holders = telemetry.by_holder(led, now, hours=ask.hours, start=start, only=scope.only,
                                      samples=led.newest_samples(start, telemetry.IDLE_N))
    if scope.only is None:
        there = [hd for hd in holders if hd["fac"] in scope.facilities and not _over_unsampled(hd)]
        holders = [hd for hd in there if (hd["swarm"] or {}).get("id") not in scope.hidden]
        if len(there) > len(holders):
            notes.append("A swarm that another agent coordinates is left out: its nodes are shown to that agent and "
                         "its workers.")
    if not holders:
        return TelemetryView(phase="empty", hours=ask.hours, notice=_said(*notes, scope.empty))
    rows = [_Row(i, h) for i, hd in enumerate(holders) for h in _seen(led, scope, hd["holdings"], now)]
    if ask.series and ask.id is None and len(rows) > SERIES_NODES:
        raise _Refused("needs_id", f"detail=\"series\" shows {SERIES_NODES} nodes at most, and {len(rows)} are in "
                       "view: give an id.")
    rows.sort(key=lambda r: (r.h.worst, not r.h.live, r.holder, _place(r.h)))
    page = rows[ask.offset:ask.offset + ask.limit]
    left = len(rows) - len(page)
    after = ask.offset + len(page)
    shown = _holders_shown(holders, rows, page)
    names = _names_of(holders, shown, scope, named)
    whole = len(page) <= CUSTOM_WHOLE_NODES
    nodes = [_node(r.h, now, scope, holder=names[r.holder] if len(shown) > 1 else None,
                   most=None if whole else CUSTOM_EACH,
                   series=_full(led, scope, r.h, start, now) if ask.series else None) for r in page]
    said = services.known(led, now, [(holders[i]["kind"], holders[i]["ref"]) for i in shown], sampled=sampled)
    summaries = [_holder(holders[i], names[i], [r.h for r in rows if r.holder == i], scope, now, said) for i in shown]
    cut = {}
    for s in summaries:
        s.services, words = services.cut(s.services, s.id)
        if words:
            cut[s.id] = words
    if cut:   # (one sentence, whatever the number of records)
        first, *others = cut
        notes.append(cut[first] + (f" The same goes for {services.few(others)}." if others else ""))
    if ask.offset and not page:
        notes.append(f"offset {ask.offset} is past the last of the {len(rows)} nodes.")
    if ask.series and left:
        notes.append(f"A series answer has {SERIES_NODES} nodes at most: offset= shows the others.")
    if any(n.custom_omitted for n in nodes):
        notes.append(f"Of each node's own numbers (custom) the first {CUSTOM_EACH} by name are here: limit="
                     f"{CUSTOM_WHOLE_NODES} or less shows them all.")
    if hosts := [r.h.host or "a node" for r in page if _killed_around(led, scope, r.h)]:
        notes.append(f"On {', '.join(hosts)} a process was killed for memory around the time the node was given to "
                     "you: it may have been the last holder's.")
    if not rows and not any(hd["live"] or hd["phase"] == "queued" for hd in holders):
        notes.append(f"No sample of it in the last {_back(ask.hours)}: hours= looks further back.")
    if len(shown) < len(holders):
        notes.append("status() lists what is left out here.")
    flags = {f for n in nodes for f in n.flags} | {f for s in summaries for f in s.flag_counts}
    ages = [now - _taken(r.h.points[-1]) for r in rows if r.h.points]
    return TelemetryView(
        phase="shown", hours=ask.hours, nodes_shown=len(nodes), nodes_omitted=left or None,
        next_offset=after if after < len(rows) and page else None,
        newest_sample_age_s=max(0, round(min(ages))) if ages else None, holders=summaries,
        holders_omitted=len(holders) - len(shown) or None, nodes=nodes,
        flag_meanings={k: words for k, words in MEANINGS.items() if k in flags}, notice=_said(*notes))


def _over_unsampled(hd: Mapping[str, Any]) -> bool:
    """The ledger ended it and no node of it was sampled in the window. Of these `by_holder` has only the jobs ended
    unconfirmed (governance.end_ran_out), for the page, which adds up what their budgets still hold for them: for good,
    where the accounting never lists the job. One the ledger says runs is not over, past its walltime or never read."""
    return bool(hd["outcome"]) and not hd["live"] and not hd["holdings"]


def _taken(p: Point) -> float:
    """When a sample was taken: by its node's clock, and never after we read it."""
    return p.at if p.t is None else min(p.at, p.t)


def _place(h: Holding) -> tuple[int, str, str]:
    return int((h.node or {}).get("idx") or 0), h.host or "", h.agent or ""


def _seen(led: Ledger, scope: _Scope, holdings: Iterable[Holding], now: float) -> list[Holding]:
    """A record's nodes of its current run, as far as the call may see them: each that was sampled, and each that runs
    and said it started, its first sample not here yet."""
    out = []
    for h in holdings:
        if not h.current or not (h.points or h.live):
            continue
        if (part := scope.nodes.get(h.ref)) is not None:
            idx = (h.node or {}).get("idx")
            if idx not in part:
                continue
            if scope.given is not None:
                mine = _since(led, h, scope.given[h.ref, int(idx)], now)
                if mine is None:
                    continue
                h = mine
        out.append(h)
    return out


def _kills(sample: Mapping[str, Any] | None) -> float:
    count = ((sample or {}).get("body") or {}).get("job_oom_kills")
    return count if telemetry._real(count) else 0


def _killed_around(led: Ledger, scope: _Scope, h: Holding) -> bool:
    """A worker's node that another handle had before: the kills counted rose between the last sample before it was
    given and the first one after, so whose process it was cannot be told."""
    idx = int((h.node or {}).get("idx") or 0)
    at = (scope.given or {}).get((h.ref, idx))
    if at is None or (sw := led.swarm_of_job(h.ref)) is None or not any(
            (x["job_id"], x["node_idx"]) == (h.ref, idx) and x["assigned_at"] < at
            for x in led.swarm_handles(str(sw["id"]))):
        return False
    return _kills(led.sample_from(str(h.agent), at)) > _kills(led.sample_before(str(h.agent), at))


def _since(led: Ledger, h: Holding, given: float, now: float) -> Holding | None:
    """A worker's node, with nothing of whoever held it before: only the samples taken since it was `given`, the OOM
    kills counted since, and no numbers a program wrote before. None: not sampled since."""
    kills = _kills(led.sample_before(str(h.agent), given))
    points = []
    for p in h.points:
        if _taken(p) < given:
            continue
        raw = dict(p.raw)
        if telemetry._real(count := raw.get("job_oom_kills")):
            raw["job_oom_kills"] = max(0, count - kills)
        age = raw.get("custom_age_s")
        if not telemetry._real(age) or _taken(p) - age < given:
            raw.pop("custom", None)
            raw.pop("custom_age_s", None)
        if isinstance(rows := raw.get("custom_slices"), list):
            raw["custom_slices"] = [r for r in rows if _taken(p) - r["custom_age_s"] >= given]
        points.append(replace(p, raw=raw))
    if not points:
        return None
    mine = replace(h, points=points)
    mine.flags = telemetry.flags_of(mine, now)
    return mine


def _full(led: Ledger, scope: _Scope, h: Holding, start: float, now: float) -> Holding:
    """The holding with all of its samples since `start`, for its series."""
    points = [telemetry.point(float(s["at"]), s.get("t"), s.get("body") or {})
              for s in led.samples_of(str(h.agent), start)]
    whole = replace(h, points=points or h.points)
    if scope.given is None:
        return whole
    return _since(led, whole, scope.given[h.ref, int((h.node or {})["idx"])], now) or h


def _holders_shown(holders: Sequence[Mapping[str, Any]], rows: Sequence[_Row], page: Sequence[_Row]) -> list[int]:
    """The records the answer has a line for: those of its nodes, in their order, then the others up to HOLDERS_MAX,
    the ones that look worst first, and what runs before what ended."""
    shown = list(dict.fromkeys(r.holder for r in page))
    worst: dict[int, int] = {}
    for r in rows:
        worst[r.holder] = min(worst.get(r.holder, len(telemetry.LEVELS)), r.h.worst)
    rest = sorted((i for i in range(len(holders)) if i not in shown),
                  key=lambda i: (worst.get(i, len(telemetry.LEVELS)), not holders[i]["live"], i))
    return shown + rest[:max(0, HOLDERS_MAX - len(shown))]


def _names_of(holders: Sequence[Mapping[str, Any]], shown: Sequence[int], scope: _Scope,
              named: Callable[[str], frozenset[_Key]]) -> dict[int, str]:
    """Each record's id in the answer. A compute block has none of its own: "block" where it is the only one here; else
    with its facility; and with its scheduler's id where that facility has two. The first of these that, given as an id,
    shows this block and no other (`named`)."""
    out: dict[int, str] = {}
    where = Counter(hd["fac"] for hd in holders if hd["kind"] == "block")
    for i in shown:
        hd = holders[i]
        if hd["kind"] != "block":
            out[i] = str(hd["swarm"]["id"]) if scope.given is not None and hd["swarm"] else str(hd["ref"])
        else:
            at = f"{_BLOCK_AT}{hd['fac']}"
            short = [n for n, alone in (("block", where.total() == 1), (at, where[hd["fac"]] == 1)) if alone]
            out[i] = next((n for n in short if named(n) == {("block", hd["ref"])}),
                          f"{at} ({hd['native'] or hd['ref'].split('/', 1)[-1]})")
    return out


def _holds_none(hd: Mapping[str, Any]) -> bool:
    """It is still queued, or it ended with no sign that it ever ran."""
    if hd["phase"] != "ended" or hd["holdings"]:
        return bool(hd["phase"] == "queued")
    if hd["kind"] == "block":
        return bool(hd["sinceWhat"] == "submitted")   # (it never came up)
    return hd["outcome"] in ("cancelled", "refused") and not hd["billed"] and not hd["ran"]


def _known(v: Any) -> str | None:
    """A word of the page's, None for its dash."""
    return None if v in (None, "", "–") else str(v)


def _pct1(v: float | None) -> float | None:
    return None if v is None else round(float(v), 1)


def _whole(v: float | None) -> int | None:
    return None if v is None else round(v)


def _now_of(h: Holding) -> tuple[float | None, float | None, bool, bool]:
    """A node's newest CPU and memory, in percent, and whether each is its job's own (`telemetry.sources`) or, where
    that was not read, the whole node's."""
    last, src = h.points[-1], telemetry.sources(h.points)
    cpu, mem = telemetry.used(last, src)
    own_cpu, own_mem = src[0] == "job" and cpu is not None, src[1] != "node" and mem is not None
    return (cpu if own_cpu else last.node_cpu_pct), (mem if own_mem else last.node_mem_pct), own_cpu, own_mem


def _holder(hd: Mapping[str, Any], name: str, nodes: Sequence[Holding], scope: _Scope, now: float,
            said: Sequence[services.Node] = ()) -> TelemetryHolder:
    part = scope.nodes.get(str(hd["ref"]))
    live, none_yet = bool(hd["live"]), _holds_none(hd)
    reporting = [h for h in nodes if telemetry.reports(h, now)]
    held = len(part) if part is not None else hd["nodesHeld"]
    missing = (len(part) - len(nodes) if live else 0) if part is not None else int(hd["notSampled"])
    why = hd["notSampledWhy"] or hd["why"]
    if part is not None:   # (the page's words are of the whole job)
        why = "no sample since it was given to you" if scope.given is not None else "no sample from its node yet"
    figures = [_now_of(h) for h in reporting]
    cpu = [c for c, *_ in figures if c is not None]
    mem = [m for _, m, *_ in figures if m is not None]
    gpu = [p.gpu_mean for h in reporting if (p := h.points[-1]).gpu_mean is not None]
    worker = scope.given is not None
    out = TelemetryHolder(
        id=name, kind="swarm" if worker else hd["kind"], facility=_known(hd["fac"]), partition=_known(hd["part"]),
        phase=hd["phase"] or None, outcome=hd["outcome"] or None,
        nodes_held=held if isinstance(held, int) and not none_yet else None,
        nodes_requested=held if isinstance(held, int) and none_yet else None,
        nodes_reporting=len(reporting) if live else None,
        not_sampled=missing or None, not_sampled_why=why if missing else None,
        flag_counts=dict(Counter(f.key for h in nodes for f in h.flags)),
        cpu_pct_mean=_pct1(sum(cpu) / len(cpu)) if cpu else None, mem_pct_max=_pct1(max(mem, default=None)),
        gpu_pct_mean=_pct1(sum(gpu) / len(gpu)) if gpu else None,
        gpus=sum(h.points[-1].gpus for h in reporting) or None, walltime_left_s=_walltime_left(hd, now),
        services=services.of_record(services.within(said, scope), (hd["kind"], hd["ref"])))
    if part is not None:   # nothing of the whole job's: neither its bill nor, to a worker, which job it is
        if not worker:
            out.swarm, out.scheduler_id = hd["swarm"]["id"], _known(hd["native"])
        return out
    out.scheduler_id, out.swarm = _known(hd["native"]), (hd["swarm"] or {}).get("id")
    if live and hd["rate"] is not None:
        out.rate_per_hour, out.unit = round(float(hd["rate"]), 6), hd["unit"]
    if hd["billed"] is not None:
        out.billed, out.billed_basis, out.unit = round(float(hd["billed"]), 6), hd["billedBasis"], hd["unit"]
    else:
        out.billing = hd["billing"]
    return out


def _walltime_left(hd: Mapping[str, Any], now: float) -> int | None:
    """What is left of its walltime: known only where it runs and a node of it said when it started. (An array's tasks
    each have their own, and a campaign's blocks too.)"""
    if not (hd["live"] and hd["phase"] == "running" and hd["sinceWhat"] == "started" and hd["kind"] != "campaign"
            and hd["tasks"] == 1 and telemetry._real(hd["walltime"]) and hd["walltime"] > 0):
        return None
    return max(0, round(float(hd["walltime"]) - (now - float(hd["since"]))))


def _node(h: Holding, now: float, scope: _Scope, *, holder: str | None, most: int | None,
          series: Holding | None) -> TelemetryNode:
    """A node's row: its newest sample (with `series`, its samples over the window too); of one that sent none yet, only
    which node it is and the flag that says so. Of a node cut into slices, where the call may see some of them only:
    their worker, state and own numbers, never another's; what is measured is the whole node's."""
    node = h.node or {}
    part = scope.slices.get((h.ref, int(node.get("idx") or 0)))
    if part is not None and node.get("slices"):
        its = [s for s in node["slices"] if s["idx"] in part]
        node = {**node, **telemetry.held_as(its), "number": min((s["number"] for s in its), default=None)}
    row = TelemetryNode(
        holder=holder, host=h.host, node=node.get("number"), worker=node.get("worker"), state=node.get("state"),
        flags=[f.key for f in sorted(h.flags, key=lambda f: telemetry.LEVELS.index(f.level))],
        ended=None if h.live else True)
    if not h.points:
        return row
    full = series or h   # (one of them says whose CPU and memory both speak of)
    last = full.points[-1]
    cpu, mem, own_cpu, own_mem = _now_of(full)
    gpus = [g for g in last.raw.get("gpus") or [] if isinstance(g, dict)]
    kills = last.raw.get("job_oom_kills")
    used = last.raw.get("job_mem_mb")
    said, age = telemetry.own_numbers(last.raw, part)
    custom = {k: v for k, v in sorted(said.items()) if telemetry._real(v)}
    kept = dict(list(custom.items())[:most])
    unread = last.raw.get("unknown")
    row.age_s = max(0, round(now - _taken(last)))
    row.cpu_pct, row.node_cpu_pct = (_pct1(cpu), None) if own_cpu else (None, _pct1(cpu))
    row.mem_pct, row.node_mem_pct = (_pct1(mem), None) if own_mem else (None, _pct1(mem))
    row.mem_mb = round(used) if telemetry._real(used) else None
    row.gpu_pct = [_whole(g["util"]) if telemetry._real(g.get("util")) else None for g in gpus]
    row.gpu_mem_pct = [_whole(telemetry._pct(g.get("mem"), g.get("total"))) for g in gpus]
    row.oom_kills = int(kills) if telemetry._real(kills) and kills > 0 else None
    row.unread = [str(u) for u in unread] if isinstance(unread, list) else []
    row.custom, row.custom_omitted = kept, len(custom) - len(kept) or None
    row.custom_age_s = age if kept else None
    row.series = _series(full, now) if series is not None else None
    return row


def _series(h: Holding, now: float) -> TelemetrySeries:
    """A node's samples as SERIES_POINTS points at most: more samples than that go into stretches of the same length, a
    point each, and a stretch without one has no point."""
    src = telemetry.sources(h.points)
    points = sorted(h.points, key=_taken)
    each = [[p] for p in points]
    if len(points) > SERIES_POINTS:
        first, stretch = _taken(points[0]), (_taken(points[-1]) - _taken(points[0])) / SERIES_POINTS or 1.0
        groups: dict[int, list[Point]] = {}
        for p in points:
            groups.setdefault(min(int((_taken(p) - first) / stretch), SERIES_POINTS - 1), []).append(p)
        each = list(groups.values())

    def column(values: Iterable[list[float | None]], of: Any) -> list[int | None]:
        got = [round(of(known)) if (known := [v for v in vs if v is not None]) else None for vs in values]
        return got if any(v is not None for v in got) else []

    def mean(vs: list[float]) -> float:
        return sum(vs) / len(vs)

    return TelemetrySeries(age_s=[max(0, round(now - _taken(g[-1]))) for g in each],
                           cpu_pct=column(([telemetry.used(p, src)[0] for p in g] for g in each), mean),
                           mem_pct=column(([telemetry.used(p, src)[1] for p in g] for g in each), max),
                           gpu_pct=column(([p.gpu_mean for p in g] for g in each), mean))
