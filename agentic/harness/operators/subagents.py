"""`spawn_agent`: agents that the `alcf` operator's model starts for a part of its task (`ScenarioSpec.allow_subagents`).

A started agent is a conversation of its own with the same model: it is told its task and nothing else of the one that
started it, and its last words are the call's answer. It is a client of the run's daemon with a token of its own
(local_daemon.py), so what it may do is the daemon's to say, not the prompt's: a `swarm_lead` manages the one swarm whose
role the coordinator gave out, a `worker` runs on the nodes it was given. The harness has the token minted, and neither
model sees it.

The calls of one reply run side by side, and the agent that made them waits for all. What keeps a model that starts
agents without end in check: a lead starts only workers, in its own swarm, and a worker starts none (so the tree is two
deep); AT_ONCE and IN_ALL for the whole run; and each ends LAST_S before the run does, so the one that waits can still act
on it. A call past a bound is refused, and the model is told which."""
from __future__ import annotations

import asyncio
import copy
import json
import re
import time
from collections.abc import Awaitable, Callable
from typing import Any

from agentic.harness.operators.local_daemon import LocalDaemon, NotMinted
from agentic.harness.operators.result import Subagent

TOP = "orchestrator"     # the agent that was given the task, in the records
SPAWN = "spawn_agent"
AT_ONCE = 16             # agents that run at the same time, in the whole run
IN_ALL = 48
LAST_S = 120.0           # how long before the run's end an agent is ended
MAY_START = {"": ("swarm_lead", "worker"), "swarm_lead": ("worker",), "worker": ()}   # by the role of who asks

_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")
SPAWN_TOOL: dict[str, Any] = {"type": "function", "function": {
    "name": SPAWN,
    "description": (
        "Start an agent for a part of your task, and wait until it is done: the answer is its last message. Several "
        "calls in one reply run at the same time, and you hear of them once all are done. The agent has hpc-bridge's "
        "tools for its role in one open swarm, and knows only what you write in `task`.\n\n"
        "role=\"swarm_lead\": it manages the swarm: gives its nodes out, runs commands on those it gives to itself, "
        "watches and replaces them. Before, let the role be given: open_swarm(swarm_id=…, delegate=name). The agent "
        "holds the role from its start, and needs no lead_handle.\n"
        "role=\"worker\": it runs commands on the nodes in `handles`. Before, give it each of them: "
        "assign_node(swarm_id, worker=name)."),
    "parameters": {"type": "object", "required": ["name", "role", "swarm_id", "task"], "properties": {
        "name": {"type": "string", "description": "Its name: lower-case letters, digits and hyphens."},
        "role": {"type": "string", "enum": ["swarm_lead", "worker"]},
        "swarm_id": {"type": "string", "description": "The open swarm it works in (swm-…)."},
        "task": {"type": "string", "description": "All that it needs to know: what to do, how to tell that it is done, and "
                                                  "what to report back."},
        "handles": {"type": "array", "items": {"type": "string"},
                    "description": "A worker's nodes (hnd-…), each of them given to it already."}}}}}


def spawn_tool(role: str) -> list[dict[str, Any]]:
    """The tool as an agent of `role` has it ("" for the one that was given the task): none for a worker."""
    if not (may := MAY_START[role]):
        return []
    tool = copy.deepcopy(SPAWN_TOOL)
    tool["function"]["parameters"]["properties"]["role"]["enum"] = list(may)
    return [tool]


def role_words(agent: Subagent) -> str:
    """What a started agent's system prompt says beside the guidance that every agent here gets. Its task comes first."""
    return (f"You are {agent.name}, which another agent started for a part of its task: a {agent.role} in the swarm "
            f"{agent.swarm_id}, which is open. You have hpc-bridge's tools for that role. Nobody answers you while you "
            "work. Once you are done, or cannot go on, say what you found and did: the agent that started you gets your "
            "last message, and nothing else of yours.")


class _Refused(Exception):
    """An agent that is not started, and why."""


# What the operator does with a started agent: its conversation about a task, over a client with this environment, until
# so many seconds are up. It fills the record in as it goes, so an agent that is cut off leaves what it did.
Converse = Callable[[Subagent, str, dict[str, str], float], Awaitable[None]]


async def _to_its_end(work: Awaitable[None]) -> None:
    """Do `work` to its end, though the one who waits is cancelled meanwhile. They are, once it is done."""
    task = asyncio.ensure_future(work)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await asyncio.wait({task})
        raise


class Subagents:
    """The agents started in one run."""

    def __init__(self, daemon: LocalDaemon, converse: Converse, root: str, ends_at: float) -> None:
        self.daemon, self._converse = daemon, converse
        self.root = root                       # the conversation they all belong to: the top agent's
        self.ends_at = ends_at                 # the run's end, by time.monotonic()
        self.all: list[Subagent] = []
        self._running: set[str] = set()        # by the names hpc-bridge knows them by

    async def start(self, by: Subagent | None, wanted: dict[str, Any]) -> tuple[str, bool]:
        """What `spawn_agent` answers to the agent `by` (None: the top one), and whether it is an error."""
        try:
            agent = self._admit(by, wanted)
        except _Refused as exc:
            return f"Not started: {exc}.", True
        token = ""
        try:
            token = await self.daemon.mint(role=agent.role, swarm=agent.swarm_id, agent=agent.name, root=self.root,
                                           handles=agent.handles, ttl_s=self.ends_at - time.monotonic())
            await self._converse(agent, str(wanted["task"]), self.daemon.bearer_env(token),
                                 self.ends_at - LAST_S - time.monotonic())   # (the daemon may have taken a while)
        except NotMinted as exc:
            agent.ended("not_started", str(exc))
            return f"Not started: {exc}", True
        except asyncio.CancelledError:
            agent.ended("cancelled", "the run ended, or the agent that started it did")
            raise
        except Exception as exc:  # noqa: BLE001 - one agent's failure is for the one that started it, never the run's
            agent.ended("error", self.daemon.hide(f"{type(exc).__name__}: {exc}"))
        finally:
            self._running.discard(agent.name)
            if token:
                await _to_its_end(self.daemon.revoke(token))
        return (json.dumps({"agent": agent.agent_id, "outcome": agent.outcome, "said": agent.result}, ensure_ascii=False),
                agent.outcome != "success")

    def _admit(self, by: Subagent | None, wanted: dict[str, Any]) -> Subagent:
        name, role, swarm = (str(wanted.get(k) or "") for k in ("name", "role", "swarm_id"))
        handles = wanted.get("handles") or []
        may = MAY_START["" if by is None else by.role]
        if role not in may:
            raise _Refused(f"an agent of yours is a {' or a '.join(may)}, not {role[:40]!r}" if may
                           else "a worker starts no agents")
        if by is not None and swarm != by.swarm_id:
            raise _Refused(f"your agents work in your own swarm, {by.swarm_id}")
        if not _NAME.fullmatch(name) or name == TOP:
            raise _Refused(f"{name[:60]!r} is no name for an agent: up to 40 lower-case letters, digits and hyphens, and "
                           f"not {TOP}")
        if name in self._running:
            raise _Refused(f"{name} is at work already")
        if not str(wanted.get("task") or "").strip():
            raise _Refused("it has no task")
        if not isinstance(handles, list) or not all(isinstance(h, str) for h in handles):
            raise _Refused("handles is a list of hnd-… strings")
        if (role == "worker") != bool(handles):
            raise _Refused("a worker needs the handles of its nodes" if role == "worker" else
                           "a lead takes no handles: it gives the swarm's nodes out itself")
        if len(self._running) >= AT_ONCE or len(self.all) >= IN_ALL:
            raise _Refused(f"{len(self._running)} agents are at work and {len(self.all)} were started: at most {AT_ONCE} "
                           f"at once and {IN_ALL} in the whole run")
        if time.monotonic() > self.ends_at - 2 * LAST_S:
            raise _Refused("the run is about to end")
        taken, n = {a.agent_id for a in self.all}, 1   # a name can be given again, once its agent is done
        while (agent_id := f"{name}-{n}" if n > 1 else name) in taken:
            n += 1
        agent = Subagent(agent_id=agent_id, name=name, role=role, swarm_id=swarm,
                         parent_agent_id=TOP if by is None else by.agent_id, handles=list(handles))
        self.all.append(agent)
        self._running.add(name)
        return agent
