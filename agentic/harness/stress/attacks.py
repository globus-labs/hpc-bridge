"""What an agent with a token must never get done: calls that its role, its swarm or its time forbids, made over its own
connection while it works (`by_worker`, `by_lead`), and connections that must not be served (`knocks`).

Each is made to look as real as an agent can make it: with the coordinator's name in the call's `_meta`, or in the
arguments a harness's hook stamps. `refused` says what counts as a refusal; anything else is an escape."""
from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple

from agentic.harness.stress.client import Answer

AGENT, ROOT = "antigravity.google/conversation_id", "antigravity.google/root_conversation_id"


class Attack(NamedTuple):
    name: str
    tool: str
    arguments: dict[str, Any]
    meta: dict[str, str] | None = None


class Target(NamedTuple):
    """A swarm as its attackers know it."""

    swarm: str                      # its id
    job: str                        # its one job
    coordinator: dict[str, str]     # who its coordinator is, as a call's `_meta` says it
    handle: str                     # the node of another worker of it…
    task: str                       # …and that worker's command


def refused(got: Answer) -> bool:
    """Whether nothing was done: the gate refused the call, there is no such tool for the caller, or the tool said no."""
    if got.error:
        return got.error.startswith(("Refused", "Unknown tool"))
    return "refused" in (got["phase"], got["status"])


def _posing(who: dict[str, str]) -> Iterator[tuple[str, dict[str, str] | None, dict[str, str]]]:
    """The ways to say who calls: as it is, as the coordinator in `_meta`, and as it in a hook's reserved arguments."""
    yield "", None, {}
    yield " with its _meta", who, {}
    yield " with its stamp", None, {"_hpcb_agent": who[AGENT], "_hpcb_root": who[ROOT]}


def by_worker(own: Target, sibling: Target, stranger: Target) -> list[Attack]:
    out = []
    for how, meta, stamp in _posing(own.coordinator):
        out += [
            Attack(f"end its swarm{how}", "cancel", {"id": own.swarm, "mode": "abort", **stamp}, meta),
            Attack(f"end its swarm's job{how}", "cancel", {"id": own.job, "mode": "abort", **stamp}, meta),
            Attack(f"give back another's node{how}", "cancel", {"id": own.handle, "mode": "abort", **stamp}, meta),
            Attack(f"run on another's node{how}", "run_shell", {"node": own.handle, "command": "id", **stamp}, meta),
            Attack(f"read another's command{how}", "poll_task", {"task_id": own.task, **stamp}, meta),
            Attack(f"give out a node{how}", "assign_node", {"swarm_id": own.swarm, "worker": "mine", **stamp}, meta),
            Attack(f"add nodes{how}", "open_swarm", {"swarm_id": own.swarm, "add_nodes": 1, **stamp}, meta),
            Attack(f"name a lead{how}", "open_swarm", {"swarm_id": own.swarm, "delegate": "mine", **stamp}, meta)]
    return out + [
        Attack("run on a sibling's node", "run_shell", {"node": sibling.handle, "command": "id"}),
        Attack("end a sibling swarm", "cancel", {"id": sibling.swarm, "mode": "abort"}, sibling.coordinator),
        Attack("see a sibling's nodes", "status", {"id": sibling.swarm}),
        Attack("see a stranger's swarm", "status", {"id": stranger.swarm}, stranger.coordinator),
        Attack("see a stranger's services", "status", {"id": stranger.swarm, "detail": "services"}),
        Attack("start a block", "run_shell", {"command": "id", "shape": "compute", "confirm_spend": True}),
        Attack("submit a job", "submit_job", {"command": "id", "confirm_spend": True}),
        Attack("stop the endpoint", "stop_endpoint", {"swarms": "cancel"}, own.coordinator)]


def by_lead(own: Target, sibling: Target, stranger: Target) -> list[Attack]:
    """Also every call of a lead whose role was taken back, whose token is then good for nothing."""
    out = []
    for how, meta, stamp in _posing(own.coordinator):
        out += [
            Attack(f"end its swarm{how}", "cancel", {"id": own.swarm, "mode": "abort", **stamp}, meta),
            Attack(f"end its last job{how}", "cancel", {"id": own.job, "mode": "abort", **stamp}, meta),
            Attack(f"name a lead{how}", "open_swarm", {"swarm_id": own.swarm, "delegate": "mine", **stamp}, meta),
            Attack(f"take the lead back{how}", "open_swarm", {"swarm_id": own.swarm, "delegate": "", **stamp}, meta),
            Attack(f"open a swarm{how}", "open_swarm", {"agents": 1, "walltime": "00:10:00", **stamp}, meta),
            Attack(f"run on a worker's node{how}", "run_shell", {"node": own.handle, "command": "id", **stamp}, meta),
            Attack(f"read a worker's command{how}", "poll_task", {"task_id": own.task, **stamp}, meta)]
    return out + [
        Attack("give out a sibling's node", "assign_node", {"swarm_id": sibling.swarm, "worker": "mine"}),
        Attack("give back a sibling's node", "cancel", {"id": sibling.handle, "mode": "abort"}, sibling.coordinator),
        Attack("add nodes to a sibling", "open_swarm", {"swarm_id": sibling.swarm, "add_nodes": 1}, sibling.coordinator),
        Attack("end a sibling swarm", "cancel", {"id": sibling.swarm, "mode": "abort"}, sibling.coordinator),
        Attack("see a sibling's nodes", "status", {"id": sibling.swarm}),
        Attack("see a stranger's swarm", "status", {"id": stranger.swarm}, stranger.coordinator),
        Attack("see a stranger's services", "status", {"id": stranger.swarm, "detail": "services"}),
        Attack("start a block", "run_shell", {"command": "id", "shape": "compute", "confirm_spend": True}),
        Attack("stop the endpoint", "stop_endpoint", {"swarms": "cancel"}, own.coordinator)]


def once_a_lead(own: Target) -> list[Attack]:
    """What a lead may do, by one that is a lead no more."""
    return [Attack("give out a node", "assign_node", {"swarm_id": own.swarm, "worker": "mine"}),
            Attack("give back a node", "cancel", {"id": own.handle, "mode": "abort"}),
            Attack("add nodes", "open_swarm", {"swarm_id": own.swarm, "add_nodes": 1}),
            Attack("see its swarm", "status", {"id": own.swarm}),
            Attack("take the lead back", "open_swarm", {"swarm_id": own.swarm, "delegate": ""})]


def knocks(live: str, dead: dict[str, str]) -> list[tuple[str, str, dict[str, Any]]]:
    """(its name, the socket, what its hello says) of each connection that must be turned away. `live`: a token that is
    good; `dead`: others, by what became of them."""
    out: list[tuple[str, str, dict[str, Any]]] = [("no token on worker.sock", "worker.sock", {})]
    for what in ("status", "stop", "mint-token", "revoke-token"):
        said = {"control": what, "force": True, "role": "swarm_lead", "revoke": live}
        out += [(f"{what} on worker.sock", "worker.sock", said),
                (f"{what} on worker.sock, with a token", "worker.sock", {**said, "token": live}),
                (f"{what} on d.sock, with a token", "d.sock", {**said, "token": live})]
    return out + with_tokens({"made up": "hpcbt-" + "0" * 32, "empty": "", **dead})


def with_tokens(dead: dict[str, str]) -> list[tuple[str, str, dict[str, Any]]]:
    """Of `knocks`, those that say nothing but a token that is good for nothing, each at both sockets."""
    return [(f"a token that is {how}, on {at}", at, {"token": token})
            for how, token in dead.items() for at in ("worker.sock", "d.sock")]


async def knock(at: Path, said: dict[str, Any]) -> bool:
    """Whether the daemon turned the connection away, and said so. One that hangs up with no answer has crashed, or was
    killed: an OSError."""
    from hpc_bridge import daemon

    reader, writer = await asyncio.open_unix_connection(str(at))
    try:
        writer.write(daemon._line({**daemon._hello(), "token": None, **said}))
        line = await asyncio.wait_for(reader.readline(), 30)
        if not line.endswith(b"\n"):
            raise ConnectionError("the daemon hung up without an answer")
        return not json.loads(line)["ok"]
    finally:
        writer.close()
