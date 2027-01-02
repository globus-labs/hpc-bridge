"""One wait for everything that takes time: `wait_for`, and `status(wait_s)`.

A wait only looks. What this process and its ledger hold is read (free: `_Watch.look`) at once when this process changed
any of it (`changes.Changes`), and every POLL_S for the clock and for what another process did. What must be asked
elsewhere — a facility's scheduler, a queue's pass, a swarm's mailbox or node — is asked beside it by a reader, one for
each, so that a slow or failed one never holds up the news of another. A facility's scheduler has one for all the waits
of the session (`_SchedulerReads`). The wait ends as soon as one id has news:

- it changed, against what it was when the call began: its state, one more error, a swarm's node ready, a node that
  answers no more (that one is back is no news). A row or an
  array task that ends cleanly is counted and never ends a wait (the demo of 2026-11-03 spent one status call, and one
  agent turn, per row of a 20-row batch), nor does an error taken back;
- nothing more happens to it: it is over, waits for the user, or is run by no hpc-bridge server any more;
- it cannot be waited on: no such id, or its facility's endpoint is not the one the wait began on.

A wait holds nothing while it rests: no app.lock, no call in flight for the re-bind guard (`sched_channel.bound_call`),
so a connect_facility or a teardown_endpoint goes through at once, and ends it. And it takes nothing: a command's output
stays for poll_task, and a batch or a campaign whose hpc-bridge server is gone is left for its status to take over
(`_Queued`), which a wait_for only says."""
from __future__ import annotations

import asyncio
import contextlib
import json
import math
import sqlite3
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any

from . import (
    bring_up,
    governance,
    ledger_session,
    live_work,
    meter,
    sched_channel,
    sched_jobs,
    swarm,
    swarm_nodes,
    warmth,
    work_queue,
)
from .agents import Agent
from .context import AppCtx, TaskHandle, facility_caps, facility_key
from .facility_manager import FacilityContext
from .governance import tick
from .ledger import JOB_ENDED, JOB_LIVE, Ledger, LedgerError
from .models import WaitItem, WaitKind, WaitResult
from .sched_channel import CallEndpoint
from .warmth import _past_ceiling

MAX_IDS = 20
POLL_S = 3.0         # how often a wait looks at what this process and its ledger hold, when nothing here changed it
SCHEDULER_S = 8.0    # how often one facility's scheduler is asked: one read for all that any wait looks at there
JOIN_S = 5.0         # …and how soon after a read, for a wait that began since and that it did not cover
NODE_S = 10.0        # how long one question about a swarm node's command waits on that node
NODE_REST_S = 1.0    # …and how long until the next one
SERVER_S = 5.0       # how often it is looked whether another server that runs a queue is still there (a `ps` on macOS)
GRACE_S = 3.0        # with news in hand: how long the first reads still out are waited for
FIRST_S = 10.0       # with none: how long they are, where `wait_s` is shorter

_Home = Callable[[AppCtx, str], "FacilityContext | None"]   # the facility an id is on (core._home_of)

_READ = "read of a wait"   # the readers' kind among the server's background work (reconciler)


# ---- the ids ---------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class _Look:
    """One look at an id. `key`: what a wait watches to change. `errors`: counts of what went wrong, news only as one
    grows. `over`: nothing more happens to it without the user."""

    key: tuple[Any, ...]
    errors: tuple[int, ...] = ()
    over: bool = False


@dataclass(frozen=True)
class _Said:
    """What an answer says of an id: the word its own status uses, whether it is over for good, and one line."""

    state: str
    done: bool = False
    note: str = ""


class _Watch:
    """One id of a wait. `on`: the session on its facility, None where that is not connected: then the ledger alone is
    read. `error`: why it cannot be waited on, with `why` in words. `unread`: why the last read for it got nothing."""

    kind: WaitKind | None = None
    left = False   # (`_Queued`)

    def __init__(self, ident: str, app: AppCtx, on: AppCtx | None, facility: str | None = None) -> None:
        self.ident = ident
        self.on = on
        self.app = on or app
        self.facility = facility or (facility_key(on) if on is not None else None)
        self.error: str | None = None
        self.why = ""
        self.unread: str | None = None
        self.before = self.now = _Look(())
        # the endpoint the wait began on; a facility with none up has none to lose
        self._was = (CallEndpoint(on.facility, on.state.endpoint_id, facility_key(on), facility_caps(on).personal_route)
                     if on is not None and on.state.endpoint_id is not None else None)

    @property
    def led(self) -> Ledger:
        return governance._ledger(self.app)

    def look(self) -> _Look:
        raise NotImplementedError

    def said(self) -> _Said:
        raise NotImplementedError

    @property
    def silent(self) -> bool:
        """Whether a node it is about does not answer: that nothing changed is then not known."""
        return False

    def refresh(self) -> None:
        self.now = self.look()
        if self.error is None and (moved := self._moved()) is not None:
            self.error, self.why = "endpoint_changed", moved

    def _moved(self) -> str | None:
        """What became of the endpoint the wait began on, when it is not this facility's any more."""
        if self._was is None or self.on is None:
            return None
        if all(v.here is not self.on.here for v in self.on.views()):
            return f"endpoint_changed: {self._was.name} is not connected any more — it is waited on no longer"
        if not sched_channel._rebound(self.on, self._was.facility, self._was.endpoint):
            return None
        return sched_channel.endpoint_changed_words(self.on, self._was, done="it is waited on no longer")

    @property
    def changed(self) -> bool:
        return (self.now.key != self.before.key
                or any(n > b for n, b in zip(self.now.errors, self.before.errors, strict=True)))

    @property
    def news(self) -> bool:
        return self.changed or self.now.over or self.error is not None

    def item(self) -> WaitItem:
        said = self.said()
        notes = [self.why or said.note]
        if not said.done and (unread := self._not_read()) is not None:
            notes.append(unread)
        return WaitItem(id=_echo(self.ident), kind=self.kind, state=said.state, done=said.done, changed=self.changed,
                        facility=self.facility, error=self.error, note=". ".join(n for n in notes if n) or None)

    def _not_read(self) -> str | None:
        """Why what is said of the id may be behind, or None."""
        if self.unread and self.error is None:
            return f"not read just now ({self.unread}): this is the last view of it"
        # (a command on a swarm's node is asked for over the exchange, which needs no facility connected)
        if self.on is None and self.kind not in (None, "command"):
            return (f"{self.facility} is not connected, so this is the ledger's last view: "
                    "connect_facility to it for a fresh one")
        return None


class _Unknown(_Watch):
    """An id that names nothing the caller may ask about."""

    def __init__(self, ident: str, app: AppCtx, why: str, error: str = "unknown_id") -> None:
        super().__init__(ident, app, None)
        self.error, self.why = error, why

    def look(self) -> _Look:
        return _Look((), over=True)

    def said(self) -> _Said:
        return _Said("unknown")


_ROW_ERRORS = ("failed", "lost", "presumed_lost", "submit_unknown")   # rows that need the agent


def _row_errors(c: dict[str, int]) -> tuple[int, ...]:
    return tuple(c.get(k, 0) for k in _ROW_ERRORS)


def _rows_said(c: dict[str, int]) -> str:
    errors = [f"{c[k]} {k.replace('_', ' ')}" for k in _ROW_ERRORS[1:] if c.get(k)]
    return ", ".join([f"{c.get('done', 0)} of {sum(c.values())} rows done", f"{c.get('failed', 0)} failed", *errors,
                      f"{c.get('in_flight', 0)} in flight"])


class _Queued(_Watch):
    """What the passes of a queue run (`queue`: its id): a batch, or a campaign. `ours`: this process makes them;
    another live server's are only read, its ledger being the same. `left`: no server makes them any more, so nothing
    happens to it until its status takes it over (`adopt`: for a status this wait does, first; a wait_for never)."""

    def __init__(self, ident: str, app: AppCtx, on: AppCtx | None, facility: str | None, queue: str,
                 adopt: bool) -> None:
        super().__init__(ident, app, on, facility)
        self.queue = queue
        self.ours = on is not None and (adopt or work_queue.runs_here(on, queue))
        self._looked_at = -math.inf

    def _left(self) -> bool:
        if not self.ours and time.monotonic() >= self._looked_at + SERVER_S:
            self.left, self._looked_at = work_queue.left_behind(self.app, self.queue), time.monotonic()
        return self.left

    def _not_read(self) -> str | None:
        if self.left:
            return ("no hpc-bridge server runs it now, so this is the ledger's last view: "
                    f"status('{self.ident}') takes it over")
        return super()._not_read()


class _Batch(_Queued):
    kind = "batch"

    def __init__(self, ident: str, app: AppCtx, on: AppCtx | None, facility: str | None, adopt: bool) -> None:
        led = governance._ledger(app)
        b = led.batch(ident)
        queue = str(b.get("campaign_id") or ident)
        if adopt and queue == ident:
            at = on or app   # (nothing is connected: what came back of it is collected here all the same)
            adopt = work_queue.runs_here(at, ident) or work_queue._adopt(at, ident) is not None
            on = at if adopt else on
        super().__init__(ident, app, on, facility, queue, adopt)
        now = led.batch(ident)   # whether taking it over, just now, paused it (or added the yes to a size it waits for)
        self.paused = (now["state"], now.get("needs_yes")) != (b["state"], b.get("needs_yes"))
        if not self.ours and on is not None:
            self.unread = live_work.runs_elsewhere(on, ident)

    def look(self) -> _Look:
        b, c = self.led.batch(self.ident), self.led.counts(self.ident)
        camp = self.led.campaign(self.queue) if self.queue != self.ident else None   # (its pause is the batch's too)
        return _Look((b["state"], (camp or {}).get("state")), _row_errors(c), over=self._left() or self._settled(b, c))

    def _settled(self, b: dict[str, Any], c: dict[str, int]) -> bool:
        """Nothing more can happen to the batch without the user: nothing of it is out, and nothing of it is admitted —
        it is done, cancelled, paused or drained, or its campaign is (a drained or aborted batch's last rows settle
        `done` or `cancelled`, which its key does not watch)."""
        q = work_queue._queue(self.app, self.queue)
        if work_queue._out_now(c) or (q is not None and any(r.batch_id == self.ident
                                                           for x in q.sent.values() for r in x.rows)):
            return False
        if b["state"] != "admitting":
            return True
        return self.queue != self.ident and (self.led.campaign(self.queue) or {}).get("state") != "open"

    def said(self) -> _Said:
        st, c = work_queue._status_of(self.app, self.ident), self.led.counts(self.ident)
        settled = self._settled(self.led.batch(self.ident), c)
        done = settled and st.phase in ("done", "cancelled")
        waits = f"; it waits for the user: status('{self.ident}') says what for" if settled and not done else ""
        return _Said(st.phase, done, _rows_said(c) + waits)


class _Campaign(_Queued):
    kind = "campaign"

    def __init__(self, ident: str, app: AppCtx, on: AppCtx | None, facility: str | None, adopt: bool) -> None:
        super().__init__(ident, app, on, facility, ident, adopt)

    def look(self) -> _Look:
        camp, c = self.led.campaign(self.ident) or {}, self.led.campaign_counts(self.ident)
        return _Look((camp["state"],), _row_errors(c), over=self._left() or _campaign_over(camp, c))

    def said(self) -> _Said:
        camp, c = self.led.campaign(self.ident) or {}, self.led.campaign_counts(self.ident)
        state = str(camp["state"])
        idle = ("; none is left to run: run_batch adds more"
                if state == "open" and not self.left and _campaign_over(camp, c) else "")
        waits = f"; it waits for the user: status('{self.ident}') says what for" if state == "paused" else ""
        return _Said(work_queue._CAMPAIGN_PHASE[state], state == "closed", _rows_said(c) + idle + waits)


def _campaign_over(camp: dict[str, Any], c: dict[str, int]) -> bool:
    """A campaign that is closed, or one with nothing out that starts nothing more: paused, or open with no row left."""
    if camp["state"] in ("closed", "aborting"):
        return bool(camp["state"] == "closed")
    return not work_queue._out_now(c) and (camp["state"] != "open" or not c.get("backlog"))


def _array_counts(row: dict[str, Any]) -> dict[str, int]:
    """An array job's tasks by state, as the scheduler was last read."""
    try:
        return {str(state): int(n) for state, n in json.loads(row.get("array_counts") or "{}").items()}
    except ValueError:
        return {}


def _array_errors(row: dict[str, Any]) -> int:
    """The tasks of an array job that ended badly."""
    return sum(n for state, n in _array_counts(row).items() if state in meter._FAILED or state.startswith("CANCELLED"))


class _Job(_Watch):
    kind = "job"

    def _row(self) -> dict[str, Any]:
        row = self.led.job(self.ident) or {}
        if self.on is None:   # nothing here reads it: past its time limit it is over all the same (as status says)
            governance.end_ran_out(self.led, [row], sched_channel._now())
            row = self.led.job(self.ident) or row
        return row

    def look(self) -> _Look:
        row = self._row()
        return _Look((_begun_phase(row),), (int(row["state"] == "submit_unknown"), _array_errors(row)),
                     over=row["state"] in JOB_ENDED)

    def said(self) -> _Said:
        info = governance.job_info(self._row(), self.app)
        parts = [info.state]
        if info.exit_code is not None:
            parts.append(f"exit code {info.exit_code}")
        if info.array_counts:
            parts.append("tasks: " + ", ".join(f"{n} {state}" for state, n in sorted(info.array_counts.items())))
        if info.reason:
            parts.append(info.reason)
        return _Said(_job_phase(self._row()), self.now.over, ", ".join(parts))


def _job_phase(row: dict[str, Any]) -> str:
    return str(sched_jobs._PHASE.get(str(row["state"]), "queued"))


def _begun_phase(row: dict[str, Any]) -> str:
    """The phase a wait watches: an array that has begun is `running` between two of its tasks too, where the scheduler
    says PENDING (one that runs a few at a time goes back and forth). A single job that does was requeued: news."""
    phase = _job_phase(row)
    if phase == "queued" and int(row.get("tasks") or 1) > 1 and any(
            n for state, n in _array_counts(row).items() if state != "PENDING"):
        return "running"
    return phase


class _Envelope(_Watch):
    """An envelope's jobs, and its campaigns by what is left of them. What it holds back for a campaign's pool or a
    compute block is live to the end of those, and no job."""

    kind = "env"

    def _jobs(self) -> list[dict[str, Any]]:
        rows = self.led.jobs(envelope_id=self.ident)
        if self.on is None:
            governance.end_ran_out(self.led, rows, sched_channel._now())
            rows = self.led.jobs(envelope_id=self.ident)
        return [j for j in rows if j.get("source") not in governance.RESERVATIONS]

    def look(self) -> _Look:
        jobs, led = self._jobs(), self.led
        live = any(j["state"] in JOB_LIVE for j in jobs) or any(
            not _campaign_over(c, led.campaign_counts(str(c["id"])))
            for c in led.campaigns(envelope_id=self.ident, states=("open", "paused", "aborting")))
        return _Look(((led.envelope(self.ident) or {})["state"], live),
                     (_count(jobs, "failed"), _count(jobs, "submit_unknown"), sum(map(_array_errors, jobs))),
                     over=not live)

    def said(self) -> _Said:
        jobs = self._jobs()
        state = governance.envelope_info(self.app, self.led.envelope(self.ident) or {}).state
        live = sum(j["state"] in JOB_LIVE for j in jobs)
        return _Said("open" if state == "proposed" else state, state == "closed" and not live,
                     f"{live} of its {len(jobs)} jobs queued or running, {_count(jobs, 'failed')} failed")


def _count(rows: list[dict[str, Any]], state: str) -> int:
    return sum(r["state"] == state for r in rows)


class _Swarm(_Watch):
    """A swarm as its coordinator or its lead sees it; any other agent sees the nodes given to it (as status does)."""

    kind = "swarm"

    def __init__(self, ident: str, app: AppCtx, on: AppCtx | None, facility: str | None, agent: Agent) -> None:
        super().__init__(ident, app, on, facility)
        self.agent = agent
        # a coordinator that waits is there (the dead-man's switch)
        swarm_nodes.touch(app, agent, self.led.swarm(ident) or {})
        swarm_nodes.ensure_loop(app)

    @property
    def holder(self) -> str | None:
        """Whose nodes it counts: None, all of them, for who manages it now (a lead's role can be taken back)."""
        return None if swarm.manages(self.agent, self.led.swarm(self.ident) or {}) else self.agent.name

    async def hear(self) -> None:
        """Its nodes that are starting, listened for: the ledger then says which are ready. Quiet once all are known,
        and where another process looks after the swarm."""
        await swarm_nodes.hear_starting(self.app, self.ident)

    def _nodes(self) -> tuple[int, int, int, int]:
        """(what it has to give out: its nodes, or their slices; the ready ones; those of them that do not answer; the
        lost ones)"""
        of = self.ident, self.holder, self.agent.grant.handles if self.agent.grant is not None else ()
        n = self.led.swarm_slice_states(*of)
        return (sum(n.values()), sum(n.get(s, 0) for s in ("free", "assigned", "draining")),
                self.led.swarm_slices_silent(*of), n.get("lost", 0) + n.get("refused", 0))

    @property
    def silent(self) -> bool:
        return self._nodes()[2] > 0

    def look(self) -> _Look:
        state = str((self.led.swarm(self.ident) or {})["state"])
        _n, ready, silent, lost = self._nodes()
        return _Look((state, ready), (silent, lost), over=state == "closed")

    def said(self) -> _Said:
        state = str((self.led.swarm(self.ident) or {})["state"])
        n, ready, silent, lost = self._nodes()
        whose = "nodes" if self.holder is None else "of your nodes"
        return _Said(swarm_nodes.PHASES[state], state == "closed",
                     f"{ready} of {n} {whose} ready" + (f", {silent} of them not answering" if silent else "")
                     + (f", {lost} lost" if lost else ""))


class _Task(_Watch):
    """A command poll_task answers for, in its words: `complete` for one that ran, whatever its exit code, and `failed`
    for one no result came back of. Its future is only looked at: its result stays for poll_task."""

    kind = "task"

    def _handle(self) -> TaskHandle | None:
        return self.app.tasks.get(self.ident)

    def look(self) -> _Look:
        h = self._handle()
        if h is None or h.future.done():   # (none: another call read its result meanwhile)
            return _Look(("ended",), over=True)
        return _Look(("late" if _past_ceiling(h) else "running",))

    def said(self) -> _Said:
        h, read = self._handle(), f"poll_task('{self.ident}')"
        if h is None:
            return _Said("failed", True, "nothing of it is held here any more: its result was read by another call, or "
                                         "its block ended. How it ended is not known here")
        if not h.future.done():
            return _Said("running", False, f"past its time limit: {read} looks further for its result"
                         if _past_ceiling(h) else "")
        if h.future.cancelled():
            return _Said("failed", True, "it was cancelled when its block was torn down")
        out = warmth._finished_outcome(h)
        if warmth._refused_on_its_node(h, out):   # (what is to be done about it, only poll_task's own work finds)
            return _Said("failed", True, f"it did not run: {read} says why, and what to do")
        if out.phase != "complete":
            return _Said(out.phase, True, f"no result came back: {read} says why")
        return _Said("complete", True, f"exit code {out.exit_code}: {read} reads its output")


class _Command(_Watch):
    """A command on a swarm's node (`hnd-….n`). The node is asked for its state; its output stays there."""

    kind = "command"

    def __init__(self, ident: str, app: AppCtx, on: AppCtx | None, facility: str | None, agent: Agent) -> None:
        super().__init__(ident, app, on, facility)
        self.handle, _, self.ticket = ident.partition(".")
        self.agent = agent
        self.got: dict[str, Any] = {}
        self.asked = False
        swarm_nodes.heard(self.app, agent, self.handle)

    def _node(self) -> dict[str, Any]:
        h = self.led.swarm_handle(self.handle) or {}
        return self.led.swarm_slice(str(h.get("swarm_id")), int(h.get("idx") or 0)) or {}

    def _now(self) -> _Said:
        """How it is, by the node's word and the ledger's. A lost node may be heard of again: its command may go on. No
        more is said of another agent's command to a lead whose role was taken back."""
        if not _may_hear(self.led, self.agent, self.ident):
            return _Said("unknown", True, "it is another agent's, and this one no longer manages its swarm")
        if swarm_nodes._ended_with_its_job(self.led, self.handle, self.ticket, self.ident) is not None:
            return _Said("failed", True, "its swarm's job ended before its outcome was read")
        read = f"poll_task('{self.ident}')"
        if self.got.get("state") == "exited":
            return _Said("complete", True, f"exit code {self.got.get('rc')}: {read} reads its output")
        if self.got.get("state") == "killed":
            return _Said("complete", True, f"it was killed: {read} reads what it wrote")
        if (self.led.swarm_handle(self.handle) or {}).get("released_at") is not None:
            return _Said("refused", True, "its node was given back")
        if (state := (node := self._node()).get("state")) in ("lost", "refused", "ended"):
            return _Said("no_answer", state != "lost", f"its node is {state}: {read} says what is known")
        if (s := swarm_nodes.silent_s(node)) is not None:
            return _Said("no_answer", False, f"its node has not answered for {s:.0f} s, and the command may still run "
                                             f"there: {read} says what is known")
        return _Said("running")

    @property
    def silent(self) -> bool:
        return self.unread is not None or self._now().state == "no_answer"

    def _not_read(self) -> str | None:   # (a node that does not answer is said already)
        return None if self._now().state == "no_answer" else super()._not_read()

    async def ask(self) -> str | None:
        node = self._node()
        if not node.get("counterpart"):
            return "its node is not up"
        wait, self.asked = NODE_S if self.asked else 0.0, True   # (the first question is how it is now)
        got = await swarm_nodes.look_at(self.app, node, self.ticket, wait)
        if "refused" in got:
            self.error, self.why = "unknown_id", f"its node does not know it: {got['refused']}"
        else:
            self.got = got
        return None

    def look(self) -> _Look:
        """A node that goes silent is one more error, and no change of state: that it answers again ends no wait."""
        now, node = self._now(), self._node()
        silent = not now.done and node.get("state") != "lost" and swarm_nodes.silent_s(node) is not None
        return _Look(("running" if silent else now.state,), (int(silent),), over=now.done)

    def said(self) -> _Said:
        return self._now()


# ---- who may ask about what ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class _Own:
    """A swarm's worker, or its lead, and all it may ask about: its swarm, the commands on its nodes (a lead's: every
    node of the swarm it manages) and its own sessions' commands on the login node. Anything else is answered as an id
    that does not exist."""

    agent: Agent
    swarms: frozenset[str]

    def has(self, app: AppCtx, led: Ledger, ident: str) -> bool:
        if ident in self.swarms:
            return True
        if swarm_nodes.TASK.match(ident):
            return _may_hear(led, self.agent, ident)
        return _sent(app, self.agent, ident)


def _sent(app: AppCtx, agent: Agent, ident: str, led: Ledger | None = None) -> bool:
    """Whether `agent` itself sent the command that `ident` names, by its poll handle or its Globus task id: by the
    session it ran in, which is the agent's own (`Agent.session`); one that an earlier server sent, by its session in
    the ledger (`led`). An agent with no id has no session of its own, for that one could be anyone's: it goes by the
    name of who made the call."""
    whose, name = agent.session(""), "" if agent.id else app.call.agent
    for view in app.views():
        for task_id, h in view.tasks.items():
            if ident in (task_id, getattr(h.future, "task_id", None)):
                return bool((name and h.by == name) or (whose and h.session_id.startswith(whose)))
    rec = led.itask(ident) if led is not None and whose else None
    return rec is not None and str(rec["session_id"]).startswith(whose)


def poll_refusal(app: AppCtx, agent: Agent, task_id: str) -> tuple[str, str] | None:
    """Why `agent` may not poll `task_id`, a command on no swarm's node, as (reason, notice): a poll takes the result
    from whoever asks next, and may bring in a batch's rows or look for the result on the login node. A swarm's lead
    polls none, its worker those it sent itself. None for any other agent. While the ledger, which says who is which,
    cannot be read, an agent polls what it sent itself; one that no call names, in a session that opened no swarm, is
    nobody's worker."""
    try:
        if (own := _own(app, agent)) is None:
            return None
        reason, who = swarm.refused_as(app, agent, own.swarms)
        if reason == "swarm_worker" and _sent(app, agent, task_id, ledger_session.ledger_if_any(app)):
            return None
    except (LedgerError, sqlite3.Error) as exc:
        if _sent(app, agent, task_id) or not (app.swarms or app.call.agent):
            return None
        return "ledger_unreadable", (
            f"Refused, nothing was read: hpc-bridge's ledger could not be read ({type(exc).__name__}: "
            f"{str(exc).rstrip('.')}). It says whether this agent works for a swarm, and until it can be read an agent "
            "polls only the commands it sent itself. Call again; if it still cannot be read, tell the user.")
    if reason == "swarm_lead":
        return reason, (f"Refused, nothing was read: {who} polls no command but those on a node it holds "
                        f"(hnd-….n). {swarm._lead_may(next(iter(own.swarms)))}")
    return reason, (f"Refused, nothing was read: {who} polls the commands it sent itself, and {_echo(task_id)!r} is "
                    "none of them, or its result was read already. Ask the coordinator about the rest. "
                    f"{swarm.how_they_end(own.swarms)}")


def _may_hear(led: Ledger, agent: Agent, command: str) -> bool:
    """Whether a command on a swarm's node is the agent's to wait for: its holder's, and the swarm's lead's."""
    if (h := led.swarm_handle(command.partition(".")[0])) is None:
        return False
    row = led.swarm(str(h["swarm_id"])) or {}
    return agent.holds(h) or (row.get("lead_id") == agent.name and swarm.manages(agent, row))


def _own(app: AppCtx, agent: Agent) -> _Own | None:
    """What a swarm's worker, or its lead, may ask about; None for any other agent."""
    held = swarm.worker_in(app, agent)
    return _Own(agent, held) if held else None


def outside(app: AppCtx, agent: Agent, ident: str) -> bool:
    """Whether `ident` is none of what a swarm's worker or lead may ask about, so that its status is refused before
    anything of it is read or taken over (`core._status`). Never so for any other agent."""
    own = _own(app, agent)
    led = ledger_session.ledger_if_any(app)
    return own is not None and (led is None or not own.has(app, led, ident))


_ID_SHOWN = 80


def _echo(ident: str) -> str:
    return ident if len(ident) <= _ID_SHOWN else ident[:_ID_SHOWN] + "…"


def _asked(ids: Any) -> list[str] | str:
    """The ids to wait for, each once; else why the call is refused."""
    if not isinstance(ids, list | tuple) or not all(isinstance(i, str) for i in ids):
        return "ids must be a list of ids, each a string"
    each = list(dict.fromkeys(ids))
    if not each:
        return "ids is empty: name what to wait for"
    if len(each) > MAX_IDS:
        return (f"ids names {len(each)} things, and one call waits for at most {MAX_IDS}: the id of a batch, an array "
                "job, an envelope or a campaign stands for all of its tasks")
    return each


_NO_SUCH = ("nothing here has this id: batch-, job-, env-, camp- and swm- ids are waited for, and the task_id of a "
            "command that still runs")


def _watch(app: AppCtx, agent: Agent, ident: str, home: _Home, adopt: bool) -> _Watch:
    """What a wait looks at for `ident`. `adopt`: a batch or a campaign that no server runs any more is taken over."""
    for view in app.views():
        if ident in view.tasks:
            return _Task(ident, app, view)
    led = ledger_session.ledger_if_any(app)
    unknown = _Unknown(ident, app, _NO_SUCH)
    if led is None:
        return unknown
    where = home(app, ident)
    on = app.on(where) if where is not None else None
    if work_queue.BATCH_ID.match(ident) and led.has_batch(ident):
        return _Batch(ident, app, on, led.batch(ident).get("facility"), adopt)
    if work_queue.CAMP_ID.match(ident) and (camp := led.campaign(ident)) is not None:
        return _Campaign(ident, app, on, camp.get("facility"), adopt)
    if sched_channel.JOB_ID.match(ident) and (row := led.job(ident)) is not None:
        if row.get("source") == "campaign_block":
            cid = (led.campaign_of_block(row) or {}).get("id") or "camp-…"
            return _Unknown(ident, app, f"it is a block of campaign {cid}'s pool, and no job: wait for '{cid}'",
                            "no_job")
        return _Job(ident, app, on, (led.envelope(row["envelope_id"]) or {}).get("facility"))
    if sched_channel.ENV_ID.match(ident) and (env := led.envelope(ident)) is not None:
        return _Envelope(ident, app, on, env.get("facility"))
    if swarm.SWARM_ID.match(ident) and (row := led.swarm(ident)) is not None:
        return _Swarm(ident, app, on, row.get("facility"), agent)
    if (m := swarm_nodes.TASK.match(ident)) and _may_hear(led, agent, ident) \
            and led.request_by_ticket(m.group(1), m.group(2)) is not None:
        sid = str((led.swarm_handle(m.group(1)) or {}).get("swarm_id"))
        return _Command(ident, app, on, (led.swarm(sid) or {}).get("facility"), agent)
    return unknown


def _watch_for(app: AppCtx, agent: Agent, ident: str, home: _Home, own: _Own | None, *,
               adopt: bool = False) -> _Watch:
    """`_watch`, for an id that `agent` may ask about."""
    led = ledger_session.ledger_if_any(app)
    if own is not None and (led is None or not own.has(app, led, ident)):
        return _Unknown(ident, app, "nothing of yours has this id. While its swarm is open, a worker waits for its "
                                    "swarm, for the commands on its nodes and for its own login-node commands")
    if own is None and led is not None and (row := led.swarm(ident)) is not None and not swarm.manages(agent, row):
        return _Unknown(ident, app, _NO_SUCH)
    return _watch(app, agent, ident, home, adopt)


# ---- the reads beside a wait -----------------------------------------------------------------------------------------

# A read under way when its wait ends is left to finish (what it writes to the ledger is good for the next call), so it
# may outlive the call that began it, and runs as background work does: no call in flight, and never over the user's own
# SSH connection, as no answer would say so (`sched_channel.detached_context`).

class _Asked:
    """One thing asked elsewhere, again and again, for the ids `of` of one wait. `first`: its first read came back — or
    none will, as the server is closing."""

    def __init__(self, of: Iterable[_Watch], news: asyncio.Event) -> None:
        self.of, self._news = list(of), news
        self.first = False

    def told(self, why: str | None) -> None:
        """A read came back; `why`: what kept it from reading."""
        for w in self.of:
            w.unread = why
        self.first = True
        self._news.set()

    def stop(self) -> None:
        raise NotImplementedError


def _failed(exc: Exception) -> str:
    return f"{type(exc).__name__}: {str(exc)[:200]}".rstrip(": ")


class _Reader(_Asked):
    """What one wait asks by itself: a queue's pass, a swarm's node. `read` answers why it got nothing, or None. `cut`:
    a question that itself waits, and so ends with the wait."""

    def __init__(self, of: Iterable[_Watch], read: Callable[[], Awaitable[str | None]], every_s: Callable[[], float],
                 news: asyncio.Event, *, cut: bool = False) -> None:
        super().__init__(of, news)
        self._read, self._every_s, self._cut = read, every_s, cut
        self._reading = self._stopped = False
        self._task = self.of[0].app.reconciler.start_or_none(_READ, self._run(), key=self.of[0].ident,
                                                             context=sched_channel.detached_context())
        self.first = self._task is None

    async def _run(self) -> None:
        while not self._stopped:
            self._reading = True
            try:
                why = await self._read()
            except Exception as exc:  # noqa: BLE001 - said on its ids; the next read may work, and the others go on
                why = _failed(exc)
            self._reading = False
            self.told(why)
            if not self._stopped:
                await asyncio.sleep(self._every_s())

    def stop(self) -> None:
        self._stopped = True
        if self._task is not None and (self._cut or not self._reading):
            self._task.cancel()


class _SchedulerReads:
    """The reads of one facility's scheduler for every wait of the session, kept with the facility
    (`FacilityContext.wait_reads`): one at a time and SCHEDULER_S apart, each of the envelopes that any wait looks at
    then. Sub-agents that wait side by side so send no more than one that waits for all their jobs — a read each would
    fill the login node's two workers. A wait gets the last read if it was just now and covered its own envelopes,
    else one within JOIN_S of it. They stop once nobody waits, never in the middle of one: another wait may have
    joined."""

    def __init__(self, on: AppCtx) -> None:
        self._on = on
        self._waits: list[_SchedulerWait] = []
        self._covered: frozenset[str] = frozenset()   # the envelopes of the last read…
        self._endpoint: str | None = None             # …the endpoint it was made on…
        self._why: str | None = None                  # …why it got nothing…
        self._read_at = self._tried_at = -math.inf    # …when it ended, and when one was last due (time.monotonic)
        self._joined = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def join(self, wait: _SchedulerWait) -> None:
        self._waits.append(wait)
        if (time.monotonic() < self._read_at + SCHEDULER_S and wait.envelopes <= self._covered
                and self._on.state.endpoint_id == self._endpoint):
            wait.told(self._why)
        self._joined.set()
        if self._task is None or self._task.done():
            self._task = self._on.reconciler.start_or_none(_READ, self._run(), key=self._on.here.key,
                                                           context=sched_channel.detached_context())
        if self._task is None:
            wait.first = True

    def leave(self, wait: _SchedulerWait) -> None:
        self._waits.remove(wait)   # (the loop sees at its next turn that nobody waits)

    async def _run(self) -> None:
        while self._waits:
            due = self._tried_at + SCHEDULER_S
            if not all(w.first for w in self._waits):
                due = min(due, self._read_at + JOIN_S)
            if (rest := due - time.monotonic()) > 0:
                self._joined.clear()
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(rest):
                        await self._joined.wait()
            else:
                await self._read()

    async def _read(self) -> None:
        """One read — or none, while a command holds the facility's login channel — told to every wait it covers."""
        envelopes, why, cut = frozenset[str]().union(*(w.envelopes for w in self._waits)), None, False
        endpoint = self._on.state.endpoint_id
        if self._on.login_channel.busy(self._on) is not None:
            why = "a command holds hpc-bridge's login channel"
        else:
            try:
                t = await tick(self._on, envelope_ids=sorted(envelopes))
                why, cut = None if t.ok else t.error or "the scheduler gave no answer", t.rebound
            except Exception as exc:  # noqa: BLE001 - said on its ids; the next read may work
                why = _failed(exc)
            # (one cut off as the endpoint changed read nothing: the waits it was for end by that)
            self._covered, self._endpoint, self._why = frozenset() if cut else envelopes, endpoint, why
            self._read_at = time.monotonic()
        self._tried_at = time.monotonic()
        for w in self._waits:
            if not cut and w.envelopes <= envelopes:
                w.told(why)


class _SchedulerWait(_Asked):
    """One wait's part in its facility's reads (`_SchedulerReads`): the envelopes of its ids there."""

    def __init__(self, of: Iterable[_Watch], news: asyncio.Event) -> None:
        super().__init__(of, news)
        on, led = self.of[0].app, self.of[0].led
        self.envelopes = frozenset(str((led.job(w.ident) or {}).get("envelope_id")) if isinstance(w, _Job) else w.ident
                                   for w in self.of)
        if on.wait_reads is None:
            on.wait_reads = _SchedulerReads(on)
        self._reads: _SchedulerReads = on.wait_reads
        self._reads.join(self)

    def stop(self) -> None:
        self._reads.leave(self)


def _readers(watches: list[_Watch], news: asyncio.Event) -> Iterator[_Asked]:
    """What must be asked elsewhere for these ids: each facility's scheduler, each queue, each swarm's mailbox while
    nodes of it are starting, and each swarm's node with a command among them. One at a time, each asking from then on:
    its caller stops those it has, also where the next could not be made."""
    jobs: dict[int, list[_Watch]] = {}
    queues: dict[str, list[_Watch]] = {}
    for w in watches:
        if isinstance(w, _Command):   # (over the exchange: a worker in a process of its own connects no facility)
            yield _Reader([w], w.ask, lambda: NODE_REST_S, news, cut=True)
        elif isinstance(w, _Swarm):   # (over the exchange too)
            yield _Reader([w], w.hear, lambda: swarm_nodes.START_HEAR_S, news)
        elif w.on is None:
            continue   # nothing here can ask for it
        elif isinstance(w, _Job | _Envelope):
            jobs.setdefault(id(w.on.here), []).append(w)
        elif isinstance(w, _Queued) and w.ours:
            queues.setdefault(w.queue, []).append(w)
    for of in jobs.values():
        yield _SchedulerWait(of, news)
    for qid, of in queues.items():
        yield _Reader(of, _queue_pass(of[0].app, qid), lambda: work_queue.TICK_S, news)


BUSY = "another pass of its queue is running"


def _queue_pass(on: AppCtx, qid: str) -> Callable[[], Awaitable[str | None]]:
    """One pass of a queue, then its own loop's: only a queue without one is passed over again, as the loop would. While
    a pass runs, the loop's too, the ledger may be behind it."""
    passed = False

    async def read() -> str | None:
        nonlocal passed
        q = work_queue._queue(on, qid)
        if passed and q is not None and q.loop is not None and not q.loop.done():
            return BUSY if q.passing.locked() else None
        busy = await work_queue._call_pass(on, qid)
        passed = True
        work_queue._start_loop(on, work_queue._queue(on, qid))   # the steps a tool call leaves are the loop's
        return BUSY if busy else None
    return read


# ---- the wait --------------------------------------------------------------------------------------------------------

async def _rest(news: asyncio.Event, s: float) -> None:
    """`s` seconds, or until a read came back or something changed. (By name: a test acts once a wait rests.)"""
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(s):
            await news.wait()
    news.clear()


async def _until_news(watches: list[_Watch], wait: float) -> tuple[list[_Asked], float]:
    """Until one of `watches` has news, `wait` seconds at most, after one read of each: the readers, stopped, and how
    long it took. News in hand waits GRACE_S for the first reads still out, so one call says what they bring too;
    a changed endpoint waits for nothing."""
    began = time.monotonic()
    for w in watches:
        w.before = w.now = w.look()
    news = asyncio.Event()
    readers: list[_Asked] = []
    with watches[0].app.changes.heard_by(news):
        try:
            for r in _readers([w for w in watches if not w.news], news):
                readers.append(r)
            while True:
                for w in watches:
                    w.refresh()
                waited = time.monotonic() - began
                first = all(r.first for r in readers)
                if any(w.error == "endpoint_changed" for w in watches):
                    break
                if any(w.news for w in watches):
                    limit = 0.0 if first else GRACE_S
                else:
                    limit = wait if first else max(wait, FIRST_S)
                if waited >= limit:
                    break
                await _rest(news, min(POLL_S, limit - waited))
        finally:
            for r in readers:
                r.stop()
    return readers, waited


async def wait_for(app: AppCtx, agent: Agent, ids: Any, wait_s: Any, *, home: _Home) -> WaitResult:
    """wait_for's answer. Never raises for what an agent sent, nor for a ledger that cannot be read. A swarm's worker is
    told nothing of the session beyond its own."""
    asked = _asked(ids)
    try:
        own = _own(app, agent)
        if isinstance(asked, str):
            return WaitResult(phase="refused", reason="bad_ids", notice=f"Refused, nothing was waited for: {asked}.")
        return await _waited_for(app, agent, asked, wait_s, home, own)
    except (LedgerError, sqlite3.Error) as exc:
        return WaitResult(phase="refused", reason="ledger_unreadable", notice=(
            f"hpc-bridge's ledger, which keeps what is waited for, could not be read ({type(exc).__name__}: "
            f"{str(exc).rstrip('.')[:200]}). Call again; if it still cannot be read, tell the user."))


async def _waited_for(app: AppCtx, agent: Agent, asked: list[str], wait_s: Any, home: _Home,
                      own: _Own | None) -> WaitResult:
    watches = [_watch_for(app, agent, i, home, own) for i in asked]
    readers, waited = await _until_news(watches, bring_up._wait_limit(wait_s))
    for w in (w for r in readers if not r.first for w in r.of):
        w.unread = "no answer yet"
    woke = [w for w in watches if w.news]
    items = [w.item() for w in watches]
    left = [w for w in watches if not w.news]
    if not woke and (silent := [_echo(w.ident) for w in watches if w.silent]):
        notice = (f"No news in {waited:.0f} s, which says little of {', '.join(silent)}: a node does not answer "
                  "(`note` says more). It may answer again, or be gone: wait again, or give it back with "
                  "cancel(\"hnd-…\").")
    elif not woke:
        notice = f"Nothing changed in {waited:.0f} s. Wait again, or do other work first."
    elif left and all((w.now.over and not w.left) or w.error for w in woke):
        notice = "Leave the ids in `woke` out of the next wait: nothing more happens to them."
    else:
        notice = None
    return WaitResult(phase="changed" if woke else "timed_out", timed_out=not woke, waited_s=round(waited, 1),
                      woke=[_echo(w.ident) for w in woke], items=items, notice=notice)


@dataclass(frozen=True)
class Ended:
    """How status's wait for one id ended. `busy`: a batch's or a campaign's passes were made here (None: they were
    not, so its status makes its own), and the last found another one running. `moved`: its facility's endpoint is not
    the one the wait began on, in words."""

    busy: bool | None = None
    moved: str | None = None


_STATUS_IDS = ("batch-", "job-", "env-", "camp-", "swm-")


async def for_status(app: AppCtx, agent: Agent, ident: str, wait_s: Any, *, home: _Home) -> Ended:
    """status(id, wait_s): the wait before its answer. None at all for an id that names nothing `agent` may wait for, or
    that nothing here reads: its status says which. (A swarm is waited for with no facility connected too, as wait_for
    does: its nodes are heard over the exchange, and on the ledger.) Nor for a batch that this call took over from a
    server that is gone, and so paused: that is what its status has to say."""
    wait = bring_up._wait_limit(wait_s)
    if wait <= 0 or not isinstance(ident, str) or not ident.startswith(_STATUS_IDS):
        return Ended()
    w = _watch_for(app, agent, ident, home, _own(app, agent), adopt=True)
    if ((w.on is None and not isinstance(w, _Swarm)) or w.error is not None
            or (isinstance(w, _Queued) and not w.ours) or (isinstance(w, _Batch) and w.paused)):
        return Ended()
    readers, _waited = await _until_news([w], wait)
    # (a pass that failed is made again by its status, which says how)
    passed = isinstance(w, _Queued) and bool(readers) and w.unread in (None, BUSY)
    return Ended(busy=(not readers[0].first or w.unread == BUSY) if passed else None,
                 moved=w.why if w.error == "endpoint_changed" else None)
