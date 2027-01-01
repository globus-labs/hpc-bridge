"""What a run used on the cluster, over the run's time.

It is read from hpc-bridge's own answers, call by call: a block is queued from the call that asked for it, running from the
first answer that says it is up, and stopped only once an answer says so. What no answer settled stays open: `draining`
(a stop that was not confirmed) or still up when the run ended. An answer comes some seconds after the fact, so where the
cluster's own log has the moment, the block's bar begins and ends there (`settle`); the log never settles whether a block
was stopped. No facility, cluster or scenario is named here.

Every kind of resource is a `Life`, a list of stretches in one of these states:

    queued     asked for, not up yet (in the scheduler's queue, or starting)
    running    up
    idle       a swarm's node that no worker holds: it bills, and does nothing
    draining   a stop was asked for and not confirmed, or it takes no new work: it may still bill
    lost       a swarm's node that went silent, or never started its program
"""
from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

from agentic.harness.checks.invariants import ToolCall

# how JobInfo.state (hpc-bridge's word, or the scheduler's) and a job's `phase` read as one of the states above
_JOB_QUEUED = frozenset({"RESERVED", "SUBMITTED", "PENDING", "QUEUED", "HELD", "CONFIGURING", "Q", "H", "PD"})
_JOB_RUNNING = frozenset({"RUNNING", "COMPLETING", "R", "E", "CG"})
_NODE = {"starting": "queued", "free": "idle", "assigned": "running", "draining": "draining", "lost": "lost", "refused": "lost"}
REPLACED = "replaced"   # how a block ended that nothing says the end of: by the time another was there
_OWN_TRACK = frozenset({"pool_block", "campaign", "swarm"})   # a job of these sources is drawn with what it belongs to


Step = int | str   # a call, as the page finds it: the run's own by its number, one of an agent that was started by its step ("a0c5")


def number(x: Any) -> float | None:
    """`x` as a number; None for anything else, NaN and infinity among them."""
    try:
        return float(x) if isinstance(x, int | float) and not isinstance(x, bool) and math.isfinite(x) else None
    except OverflowError:   # a whole number too large for a float
        return None


def shape(call: ToolCall) -> str:
    """The server's own default: a call that names no shape is on compute."""
    return str(call.input.get("shape") or "compute")


@dataclass
class Life:
    kind: str
    ident: str
    facility: str
    facts: dict[str, Any] = field(default_factory=dict)
    stretches: list[dict[str, Any]] = field(default_factory=list)
    end: str | None = None         # how it ended; None: nothing said that it did
    nodes: dict[int, Life] = field(default_factory=dict)       # a swarm's
    rows: dict[int, dict[str, Any]] = field(default_factory=dict)   # a batch's

    @property
    def state(self) -> str | None:
        return self.stretches[-1]["state"] if self.stretches else None

    def enter(self, state: str, t: float | None, call: Step, words: str = "") -> None:
        """From `t` on it is in `state`. The same state again only takes the newer words, but for a node: there they name
        the worker that holds it, and another worker is another stretch."""
        self.end = None
        last = self.stretches[-1] if self.stretches else None
        if last and last["t1"] is None and last["state"] == state and (self.kind != "node" or last["words"] == words):
            last["words"] = words or last["words"]
            return
        if last and last["t1"] is None:
            last["t1"] = t
        self.stretches.append({"state": state, "t0": t, "t1": None, "words": words, "call": call})

    def finish(self, t: float | None, how: str) -> None:
        if self.stretches and self.end is None:
            self.stretches[-1]["t1"] = t
            self.end = how

    def was_up(self, t: float) -> None:
        """It was up at `t`, though the answers said so later, or never: it waited until then and no longer. Only that wait
        changes: a stop that was asked for is kept, whatever it came to."""
        k = next((k for k, s in enumerate(self.stretches) if s["t1"] is None or s["t1"] > t), None)   # the stretch `t` is in, or the first after it
        if k is None or any(s["state"] == "running" and (s["t0"] or 0.0) <= t for s in self.stretches):
            return
        s, after = self.stretches[k], self.stretches[k + 1:]
        if s["state"] == "running":
            s["t0"] = t
        if s["state"] != "queued":
            return
        up = after.pop(0) if after and after[0]["state"] == "running" else {**s, "state": "running"}
        up["t0"] = t
        waited = [{**s, "t1": t}] if (s["t0"] or 0.0) < t else []
        self.stretches[k:] = [*waited, up, *after]

    def learn(self, **facts: Any) -> None:
        self.facts.update({k: v for k, v in facts.items() if v not in (None, "", [], {})})

    def payload(self, wall: float | None) -> dict[str, Any]:
        """As the page reads it. A stretch nothing ended runs to the end of the run, and says so (`open`)."""
        out = []
        for s in self.stretches:
            if s["t0"] is None:
                continue
            still = self.end is None and s is self.stretches[-1]
            t1 = wall if still else s["t1"]
            out.append({**s, "t1": max(s["t0"], s["t0"] if t1 is None else t1), "open": still})
        return {"kind": self.kind, "id": self.ident, "facility": self.facility, "facts": self.facts, "end": self.end,
                "stretches": out, "rows": [self.rows[k] for k in sorted(self.rows)],
                "nodes": [self.nodes[k].payload(wall) for k in sorted(self.nodes)]}


class Used:
    """The run's resources, filled by `read` with each call in order. `clock` turns an epoch into the run's seconds."""

    def __init__(self, clock: Callable[[Any], float | None]) -> None:
        self.clock = clock
        self.lives: list[Life] = []
        self._now: dict[tuple[str, str], Life] = {}   # (kind, facility or id): the one that is current
        self._facility = ""                           # what a call that names none is about: the last connected, or the first named
        self._terms: dict[str, dict[str, Any]] = {}   # the block's terms as last stated, per facility
        self._pooled: set[str] = set()                # the batches of campaigns
        self._nodes: dict[str, str] = {}              # a swarm's node by its handle, and by the task of a command there

    # ---- reading -----------------------------------------------------------------------------------------------------

    def read(self, i: Step, c: ToolCall) -> None:
        r = c.result or {}
        named = c.input.get("facility")
        if named and (c.name == "connect_facility" or not self._facility):
            self._facility = str(named)
        facility = str(named or self._facility)
        if isinstance(r.get("block"), dict):
            self._terms[facility] = r["block"]
        if c.name == "connect_facility" or (shape(c) == "login" and c.name in ("ensure_endpoint_up", "run_shell")):
            self._login(i, c, r, facility)
        elif c.name in ("stop_endpoint", "teardown_endpoint"):
            self._stop(i, c, r, facility)
        elif c.name in ("ensure_endpoint_up", "run_shell", "poll_task"):
            on = self._nodes.get(str(c.input.get("node") or c.input.get("task_id")), "")
            if not on and not c.input.get("node"):   # a command on a swarm's node says nothing of the session's own block
                self._block(i, c, r, facility)
            self._command(i, c, r, facility, on)
        elif c.name == "cancel":
            self._cancel(i, c, r)
        if r.get("batch_id"):
            self._batch(i, c, r, facility)
        for job in self._jobs_of(r):
            self._job(i, c, job, facility, r.get("phase"))
        if isinstance(r.get("campaign"), dict):
            self._campaign(i, c, r["campaign"], facility)
        if isinstance(r.get("node"), dict) and r["node"].get("handle"):   # assign_node's answer
            self._nodes[str(r["node"]["handle"])] = f"node {r['node'].get('node')}"
        if isinstance(r.get("swarm"), dict):
            self._swarm(i, c, r["swarm"], r.get("job"), facility)

    def _get(self, kind: str, key: str, facility: str, ident: str = "") -> Life:
        life = self._now.get((kind, key))
        if life is None:
            life = self._now[kind, key] = Life(kind, ident or key, facility)
            self.lives.append(life)
        return life

    def _login(self, i: Step, c: ToolCall, r: dict[str, Any], facility: str) -> None:
        """The endpoint's login node: free, and there on a route over ssh only (`compute_only` is a facility's own)."""
        if (r.get("block") or {}).get("compute_only"):
            return
        phase = r.get("phase") or r.get("status")
        up = bool(r.get("login_footprint")) or phase == "up" or (c.name == "run_shell" and phase == "complete") or (
            c.name == "connect_facility" and phase == "needs_account" and bool(r.get("block")))
        if up:
            self._get("login", facility, facility).enter("running", c.t_result, i)
        elif phase == "provisioning":
            life = self._get("login", facility, facility)
            if life.state != "running" or life.end:
                life.enter("queued", c.t_call, i)
        if r.get("login_footprint"):
            self._get("login", facility, facility).learn(node=r["login_footprint"].get("node"))

    def _block(self, i: Step, c: ToolCall, r: dict[str, Any], facility: str) -> None:
        said, job = r.get("block_state"), r.get("block_job_id")
        life = self._now.get(("block", facility))
        if said == "cold":
            if life is not None and life.end is None and life.state != "draining":
                life.finish(c.t_result, "down" if r.get("status") == "down" else "found gone")
            return
        if said not in ("provisioning", "warm"):
            return
        other = life is not None and job and life.facts.get("job") not in (None, job)
        if life is not None and (life.end or other or (life.state == "draining" and said == "provisioning")):
            if not life.end and life.state != "draining":
                life.finish(c.t_call, REPLACED)
            del self._now["block", facility]
        fresh = ("block", facility) not in self._now
        life = self._get("block", facility, facility, f"block {sum(x.kind == 'block' for x in self.lives) + 1}")
        terms = self._terms.get(facility, {})
        life.learn(job=job, queue=r.get("partition") or terms.get("queue"), account=r.get("account") or terms.get("account"),
                   nodes=terms.get("nodes"), cores=terms.get("cores_per_node"), gpus=terms.get("gpus_per_node"),
                   walltime=terms.get("walltime"))
        if said == "provisioning" or (fresh and c.name == "ensure_endpoint_up"):
            life.enter("queued", c.t_call, i)
        if said == "warm":   # a command's answer: the block was up while it ran
            life.enter("running", c.t_result if c.name == "ensure_endpoint_up" else c.t_call, i)

    def _stop(self, i: Step, c: ToolCall, r: dict[str, Any], facility: str) -> None:
        status = r.get("status")
        for (kind, key), life in self._now.items():
            if key != facility or life.end or kind not in ("block", "login") or (kind == "login" and c.name == "stop_endpoint"):
                continue
            if status == "down":
                life.finish(c.t_result, "stopped" if kind == "block" else "removed")
            elif status in ("draining", "tearing_down"):
                life.enter("draining", c.t_call, i, str(r.get("notice") or ""))

    def _command(self, i: Step, c: ToolCall, r: dict[str, Any], facility: str, on: str) -> None:
        """A command on the block (or `on` a swarm's node), from the call that sent it to the answer that says it is over: `run_shell` alone, or
        with the `poll_task` calls that followed it."""
        phase, task = r.get("phase"), r.get("task_id") or c.input.get("task_id")
        if c.name == "run_shell" and phase in ("complete", "running"):
            life = Life("command", str(task or f"call {i}"), facility)
            life.learn(command=c.input.get("command"), on=on)
            life.enter("running", c.t_call, i)
            if on and task:
                self._nodes[str(task)] = on
            self.lives.append(life)
            if phase == "running" and task:
                self._now["command", str(task)] = life
        elif c.name == "poll_task" and ("command", str(task)) in self._now:
            life = self._now["command", str(task)]
        else:
            return
        life.facts.setdefault("calls", []).append(i)
        life.facts["seen"] = c.t_result
        if phase in ("complete", "failed"):
            life.learn(exit_code=r.get("exit_code"))
            life.finish(c.t_result, "failed" if phase == "failed" else "done")

    def _batch(self, i: Step, c: ToolCall, r: dict[str, Any], facility: str) -> None:
        phase = r.get("phase")
        if phase not in ("admitting", "waiting", "done", "cancelled"):
            return
        life = self._get("batch", str(r["batch_id"]), facility)
        if not life.stretches:
            life.enter("queued" if phase == "waiting" else "running", c.t_call, i)
        elif life.end is None and phase == "admitting":
            life.enter("running", c.t_result, i)
        life.learn(tasks=r.get("tasks"), at_once=r.get("capacity"), counts=r.get("counts"), command=c.input.get("command"))
        if not isinstance(r.get("campaign"), dict) and str(r["batch_id"]) not in self._pooled:
            for job in r.get("blocks_seen") or []:
                self._block_of_batch(i, c, str(job), facility)
        else:
            self._pooled.add(str(r["batch_id"]))   # its campaign's blocks: drawn as the campaign
        for row in r.get("results") or []:
            if isinstance(row, dict) and isinstance(row.get("index"), int):
                t0, wall = self.clock(row.get("started_at")), number(row.get("wall_s"))
                known = {k: row[k] for k in ("index", "state", "host", "job_id", "exit_code", "wall_s", "peak_rss_mb") if row.get(k) is not None}
                life.rows[row["index"]] = {**known, "t0": t0, "t1": None if t0 is None or wall is None else round(t0 + wall, 3)}
        if phase in ("done", "cancelled"):
            life.finish(c.t_result, phase)

    def _block_of_batch(self, i: Step, c: ToolCall, job: str, facility: str) -> None:
        """A block that a batch says it ran on: the session's, which it may have asked for itself, or the one that took the
        place of a block whose walltime ran out."""
        if any(x.kind == "block" and x.facts.get("job") == job for x in self.lives):
            return
        life = self._now.get(("block", facility))
        if life is None or life.end or life.facts.get("job"):
            if life is not None:
                life.finish(c.t_result, REPLACED)
                del self._now["block", facility]
            life = self._get("block", facility, facility, f"block {sum(x.kind == 'block' for x in self.lives) + 1}")
            terms = self._terms.get(facility, {})
            life.learn(queue=terms.get("queue"), account=terms.get("account"), nodes=terms.get("nodes"), cores=terms.get("cores_per_node"),
                       gpus=terms.get("gpus_per_node"), walltime=terms.get("walltime"))
        life.learn(job=job)
        life.enter("running", c.t_result, i)

    @staticmethod
    def _jobs_of(r: dict[str, Any]) -> Iterator[dict[str, Any]]:
        for job in [r.get("job"), *(r.get("jobs") or [])]:
            if isinstance(job, dict) and job.get("job_id") and job.get("source") not in _OWN_TRACK:
                yield job

    def _job(self, i: Step, c: ToolCall, job: dict[str, Any], facility: str, phase: Any) -> None:
        said = str(job.get("state") or "").upper()
        if phase in ("needs_confirmation", "needs_account", "refused", "busy") or said == "UNKNOWN":
            return
        life = self._get("job", str(job["job_id"]), facility)
        life.learn(job=job.get("native_id"), queue=job.get("partition"), account=job.get("account"), walltime=job.get("walltime"),
                   tasks=job.get("tasks"), exit_code=job.get("exit_code"))
        if said in _JOB_QUEUED:
            life.enter("queued", c.t_result if life.stretches else c.t_call, i)
        elif said in _JOB_RUNNING:
            if life.state != "draining":
                life.enter("running", c.t_result, i)
        elif life.end is None:
            if not life.stretches:   # first seen when it was over: when it ran, nothing says
                life.enter("queued", c.t_result, i)
            life.finish(c.t_result, said.lower() or "over")

    def _campaign(self, i: Step, c: ToolCall, camp: dict[str, Any], facility: str) -> None:
        life = self._get("campaign", str(camp.get("campaign_id")), facility)
        state, blocks = camp.get("state"), camp.get("blocks_seen") or []
        life.learn(blocks=len(blocks), counts=camp.get("counts"), batches=[str(b) for b in camp.get("batch_ids") or []])
        t = c.t_result if life.stretches else c.t_call
        if state == "closed":
            life.finish(c.t_result, "closed")
        elif state in ("paused", "aborting"):
            life.enter("draining", t, i, str(state))
        else:
            life.enter("running" if blocks else "queued", t, i)

    def _swarm(self, i: Step, c: ToolCall, swarm: dict[str, Any], job: Any, facility: str) -> None:
        state, nodes = swarm.get("state"), [n for n in swarm.get("nodes") or [] if isinstance(n, dict)]
        if state == "requested":
            return   # the user has not confirmed it: there is no job
        life = self._get("swarm", str(swarm.get("swarm_id")), facility)
        job = swarm.get("job") or job
        up = any(n.get("state") not in ("starting", "ended") for n in nodes) or (
            isinstance(job, dict) and str(job.get("state")).upper() in _JOB_RUNNING)
        if isinstance(job, dict):
            life.learn(job=job.get("native_id"), queue=job.get("partition"), account=job.get("account"), walltime=job.get("walltime"))
        for n in nodes:
            if not isinstance(n.get("node"), int):
                continue
            node = life.nodes.setdefault(n["node"], Life("node", str(n["node"]), facility))
            if n.get("handle"):
                self._nodes[str(n["handle"])] = f"node {n['node']}"
            node.learn(host=n.get("host"), worker=n.get("worker"), reason=n.get("reason"), last=n.get("state"))
            if n.get("state") == "ended":
                node.finish(c.t_result, "ended")
            else:
                node.enter(_NODE.get(str(n.get("state")), "queued"), c.t_result, i, str(n.get("worker") or n.get("state") or ""))
        if state == "closed":
            life.finish(c.t_result, "closed")
            for node in life.nodes.values():
                node.finish(c.t_result, "ended")
        elif state == "closing":
            life.enter("draining", c.t_result, i)
        else:
            life.enter("running" if up else "queued", c.t_result if life.stretches else c.t_call, i)

    def _cancel(self, i: Step, c: ToolCall, r: dict[str, Any]) -> None:
        ident, status = str(r.get("id") or c.input.get("id") or ""), r.get("status")
        for (kind, key), life in self._now.items():
            if key != ident or kind not in ("batch", "job", "campaign", "swarm") or r.get("node") is not None:
                continue
            if status == "down":
                for x in (life, *life.nodes.values()):
                    x.finish(c.t_result, "cancelled")
            elif status == "draining" and life.end is None:
                life.enter("draining", c.t_call, i, str(r.get("notice") or ""))

    def settle(self, began: list[float], ended: dict[str, float]) -> None:
        """What only the whole run tells, once every call is read: a batch, its campaign and the block it ran on were up by
        the start of its first task, and a block that is over ran between the times the cluster's own log gives: `began`,
        when a node's program started (it names no job, so it counts where one block alone was asked for by then), and
        `ended`, when a job was cancelled."""
        for batch in [x for x in self.lives if x.kind == "batch"]:
            for row in (row for row in batch.rows.values() if row["t0"] is not None):
                for x in self.lives:
                    if x is batch or (x.kind == "block" and x.facts.get("job") == row.get("job_id")) or (
                            x.kind == "campaign" and batch.ident in x.facts.get("batches", ())):
                        x.was_up(row["t0"])
        bills = [x for x in self.lives if x.kind in ("block", "job", "campaign", "swarm") and x.stretches]
        for t in began:
            there = [x for x in bills if (x.stretches[0]["t0"] or 0.0) <= t and (x.end is None or t <= (x.stretches[-1]["t1"] or 0.0))]
            if len(there) == 1 and there[0].kind == "block":
                there[0].was_up(t)
        for x in bills:
            at = ended.get(str(x.facts.get("job"))) if x.kind == "block" and x.end else None
            last = x.stretches[-1]
            if at is not None and at >= (last["t0"] or 0.0) and (x.end == REPLACED or at < (last["t1"] or 0.0)):
                last["t1"] = at
                x.end = "ended" if x.end == REPLACED else x.end

    # ---- what it comes to ----------------------------------------------------------------------------------------------

    def compute(self, checked: bool | None) -> dict[str, Any]:
        """What the run used that bills, in a few words, and how that was left. `checked`: whether the harness looked
        after the run and found nothing left (None: it did not look)."""
        billed = [x for x in self.lives if x.kind in ("block", "job", "campaign", "swarm")]
        if not billed:
            return {"state": "none", "label": "No compute", "lost": 0}
        counts = []
        for kind, many in (("block", "blocks"), ("job", "jobs"), ("campaign", "campaigns"), ("swarm", "swarms")):
            if n := sum(x.kind == kind for x in billed):
                counts.append(f"{n} {kind if n == 1 else many}")
        nodes = [node for x in billed for node in x.nodes.values()]
        if nodes:
            counts[-1] += f" of {len(nodes)} {'node' if len(nodes) == 1 else 'nodes'}"
        up = [x for x in billed if x.end is None and x.state != "draining"]
        unsure = [x for x in billed if x.end is None and x.state == "draining"]
        of_them = [f"{len(up)} left up"] * bool(up) + [f"{len(unsure)} {'stop' if len(unsure) == 1 else 'stops'} not confirmed"] * bool(unsure)
        some = ", ".join(of_them) if len(billed) > 1 else ""   # of several, how many: "2 blocks, left up" is not one of them
        if up:
            state = "gone" if checked else "left"
            how = "ended after the run" if checked else some or "left up"
        elif unsure:
            state = "gone" if checked else "draining"
            how = "gone after the run" if checked else some or "stop not confirmed"
        else:
            state, how = "stopped", "stopped" if all(x.end == "stopped" for x in billed) else "ended"
        if lost := sum(any(s["state"] == "lost" for s in node.stretches) for node in nodes):
            how += f", {lost} {'node' if lost == 1 else 'nodes'} lost"
        return {"state": state, "label": f"{', '.join(counts)} · {how}", "lost": lost}
