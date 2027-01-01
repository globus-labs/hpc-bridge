"""Both arms of the Tandem Fault task, played by a script in place of a model (operators/scripted_model.py).

What a run of it proves, for $0: the task can be done in both arms with the tools that each has; both faults are made, can
be seen, and can be recovered from; and the cell grades such a run right. It says nothing of how well a model does it.

`flat` is one agent: it reads the servers' logs at A for where they listen and how many items they answer, and looks in
turn at how many items B's workers have done and at B's swarm. `hierarchical` starts a lead for each swarm: the one at A
sees a stall in its servers' own numbers (node_telemetry), the one at B finds the servers by what A's swarm advertises
(`status(detail="services")`), waits for its swarm with `wait_for`, and adds a node for the one that was lost.

They are served by `python -m agentic.harness.operators.scripted_model agentic.harness.tandem.script:flat` (and
`:hierarchical`)."""
from __future__ import annotations

import json
import re
from collections.abc import Generator, Iterable
from typing import Any

from agentic.harness.operators.scripted_model import Call
from agentic.harness.operators.subagents import SPAWN
from agentic.harness.tandem.cell import FOLDER, ITEMS_EACH, LAYOUT, SERVERS, SPARE, WALLTIME, A, B

Turns = Generator[str | list[Call], list[str], Any]
IN = f"cd ~/{FOLDER} && "
LOOK_S = 20.0    # how long a look at the work takes: what the agent waits for news at a time


def _read(answer: str) -> dict[str, Any]:
    """An answer's JSON; {} for one in words. (What the user says from their terminal comes after it.)"""
    try:
        said = json.loads(answer.partition("\n\n[From the user")[0])
    except ValueError:
        return {}
    return said if isinstance(said, dict) else {}


def _one(name: str, **args: Any) -> Turns:
    said, = yield [(name, args)]
    return _read(said)


def _all(calls: Iterable[Call]) -> Turns:
    return [_read(a) for a in (yield list(calls))]


def _shell(command: str, **args: Any) -> Call:
    return "run_shell", {"command": command, **args}


# ---- what both arms do the same way ----------------------------------------------------------------------------------

def _opened(n: int) -> Turns:
    """Both facilities connected, and a swarm open at each, as the prompt says. Their ids: A's, B's."""
    nodes, shares = LAYOUT[n]
    connected: set[str] = set()
    while len(connected) < 2:
        waiting = [f for f in (A, B) if f not in connected]
        said = yield from _all(("connect_facility", {"facility": f}) for f in waiting)
        for facility, now in zip(waiting, said, strict=True):
            if now.get("phase") == "needs_account":   # its login node is up
                connected.add(facility)
            elif now.get("phase") not in ("provisioning", "busy"):
                raise RuntimeError(f"{facility} does not connect: {now}")
    asked = yield from _all([
        ("open_swarm", {"facility": A, "agents": 1, "nodes_per_agent": SERVERS, "walltime": WALLTIME,
                        "max_nodes": SERVERS + SPARE, "max_jobs": 2}),
        ("open_swarm", {"facility": B, "agents": 1, "nodes_per_agent": n, "slices_per_node": shares, "walltime": WALLTIME,
                        "max_nodes": nodes + SPARE, "max_jobs": 2})])
    swarms = [a["swarm"]["swarm_id"] for a in asked]
    opened = yield from _all(("open_swarm", {"swarm_id": s}) for s in swarms)
    if [o.get("phase") for o in opened] != ["open", "open"]:
        raise RuntimeError(f"a swarm did not open: {opened}")
    return swarms


def _given(swarm: str, worker: str, count: int) -> Turns:
    """So many shares of the swarm, as handles: asked for until there are as many."""
    handles: list[str] = []
    while len(handles) < count:
        said = yield from _all([("assign_node", {"swarm_id": swarm, "worker": worker})] * (count - len(handles)))
        handles += [a["handle"] for a in said if a.get("phase") == "assigned"]
        if len(handles) < count:
            yield [("status", {"id": swarm, "wait_s": LOOK_S})]
    return handles


def _running(swarm: str, commands: dict[str, str]) -> Turns:
    """Each handle's command, started there: the id it is polled by. A node that is still coming up is asked again."""
    tasks: dict[str, str] = {}
    while left := [h for h in commands if h not in tasks]:
        said = yield from _all(_shell(commands[h], node=h, wait_s=1) for h in left)
        for handle, now in zip(left, said, strict=True):
            if now.get("task_id"):
                tasks[handle] = now["task_id"]
            elif now.get("phase") not in ("cold_start", "no_answer"):
                raise RuntimeError(f"{commands[handle]} did not start on {handle}: {now}")
        if len(tasks) < len(commands):
            yield [("status", {"id": swarm, "wait_s": 10})]
    return tasks


def _written(where: dict[int, str], **at: Any) -> Turns:
    lines = "".join(f"{k} {address}\\n" for k, address in sorted(where.items()))
    return (yield from _one("run_shell", command=f"{IN}printf '{lines}' > servers.new && mv servers.new servers", **at))


def _workers(task: str) -> int:
    found = re.search(r"split over (\d+) workers", task)
    if found is None:
        raise ValueError("this is not the Tandem Fault task")
    return int(found[1])


def _server(k: int) -> str:
    return f"{IN}python3 server.py {k}"


def _worker(i: int) -> str:
    return f"{IN}python3 worker.py {i}"


# ---- one agent -------------------------------------------------------------------------------------------------------

def _logs() -> Call:
    return _shell(f"{IN}tail -n 1 logs/server-*.log | grep ' at '", shape="login", facility=A)


def _said_by_logs(said: dict[str, Any]) -> dict[int, tuple[str, float | None, int]]:
    """Of each server, by its log's last line: its address, its items a second and how many are left."""
    out = {}
    for k, address, rest in re.findall(r"server (\d) at ([\d.]+:\d+): (.*)", str(said.get("stdout"))):
        rate = re.match(r"([\d.]+) items a second, \d+ answered, (\d+) left", rest)
        out[int(k)] = (address, float(rate[1]) if rate else None, int(rate[2]) if rate else 1)
    return out


def flat(system: str, task: str) -> Turns:
    """One agent, which looks at both facilities in turn."""
    n = _workers(task)
    a, b = yield from _opened(n)
    me = "me"
    servers = dict(enumerate((yield from _given(a, me, SERVERS))))
    yield from _running(a, {h: _server(k) for k, h in servers.items()})
    where: dict[int, str] = {}
    while len(where) < SERVERS:
        said, = yield from _all([_logs()])
        where = {k: s[0] for k, s in _said_by_logs(said).items()}
    yield from _written(where, shape="login", facility=B)
    workers = dict(enumerate((yield from _given(b, me, n))))
    tasks = yield from _running(b, {h: _worker(i) for i, h in workers.items()})
    answered: set[int] = set()
    stalled = False   # once in a run: later, a server may have nothing to answer because its workers' node is gone
    while True:
        looked = yield from _all([
            _logs(), ("status", {"id": b}),
            _shell(f"{IN}cat out/*.jsonl | wc -l", shape="login", facility=B), ("status", {"id": a, "wait_s": LOOK_S})])
        logs, swarm = _said_by_logs(looked[0]), looked[1]["swarm"]
        if int(looked[2]["stdout"]) >= n * ITEMS_EACH:
            break
        for k, (_, rate, left) in logs.items():
            if rate:
                answered.add(k)
            elif rate == 0 and left and k in answered and not stalled:   # it answered before, and answers nothing now
                stalled = True
                yield [("cancel", {"id": servers[k]})]
                servers[k], = yield from _given(a, me, 1)
                yield from _running(a, {servers[k]: _server(k)})
                old = where[k]
                while where[k] == old:
                    said, = yield from _all([_logs()])
                    where |= {k: s[0] for k, s in _said_by_logs(said).items()}
                yield from _written(where, shape="login", facility=B)
        gone = _lost(swarm) & set(tasks)
        if gone:
            yield from _moved(b, me, gone, workers, tasks)
    yield from _closed([a, b])
    yield f"All {n * ITEMS_EACH} items are done. A server stalled and a node was lost; both were replaced."


def _lost(swarm: dict[str, Any]) -> set[str]:
    """The handles on a node that went silent. A swarm's short status names them; all 64 shares in full are more than the
    operator hands a model in one answer."""
    return {s["handle"] for s in swarm["anomalies"] if s["state"] == "lost" and s.get("handle")}


def _moved(swarm: str, me: str, gone: set[str], workers: dict[int, str], tasks: dict[str, str]) -> Turns:
    """The workers of a lost node, on a node that is added for it."""
    lost = [i for i, h in workers.items() if h in gone]
    yield [*(("cancel", {"id": workers[i]}) for i in lost), ("open_swarm", {"swarm_id": swarm, "add_nodes": 1})]
    for i, handle in zip(lost, (yield from _given(swarm, me, len(lost))), strict=True):
        tasks.pop(workers[i])
        workers[i] = handle
    tasks |= yield from _running(swarm, {workers[i]: _worker(i) for i in lost})


def _closed(swarms: list[str]) -> Turns:
    left = list(swarms)
    while left:
        said = yield from _all(("cancel", {"id": s, "mode": "abort"}) for s in left)
        left = [s for s, now in zip(left, said, strict=True) if now.get("status") != "down"]
        if left:
            yield [("status", {"id": left[0], "wait_s": 15})]


# ---- an agent that starts two others ---------------------------------------------------------------------------------

LEADS = {"inference-lead": A, "compute-lead": B}


def hierarchical(system: str, task: str) -> Turns:
    """The agent that was given the task opens both swarms, starts a lead for each, and ends them. Each lead's part is a
    script of its own."""
    if me := re.search(r"You are (\S+), which another agent started", system):
        b, a, *_ = re.findall(r"swm-\w+", task)
        yield from inference_lead(a) if me[1] == "inference-lead" else compute_lead(int(task.split()[0]), a, b)
        return
    n = _workers(task)
    a, b = yield from _opened(n)
    for swarm, lead in zip((a, b), LEADS, strict=True):
        yield [("open_swarm", {"swarm_id": swarm, "delegate": lead})]
    told = yield from _all((SPAWN, {"name": lead, "role": "swarm_lead", "swarm_id": swarm,
                                    "task": f"{n} workers in {b} ask {SERVERS} servers in {a}. Yours is {swarm}."})
                           for swarm, lead in zip((a, b), LEADS, strict=True))
    if [t.get("outcome") for t in told] != ["success", "success"]:
        raise RuntimeError(f"a lead was not done: {told}")
    yield from _closed([a, b])
    yield "All items are done. " + " ".join(t["said"] for t in told)


def inference_lead(a: str) -> Turns:
    """Runs the servers, and replaces one whose own numbers say that it answers nothing."""
    me, log = "inference-lead", []
    servers = dict(enumerate((yield from _given(a, me, SERVERS))))
    tasks = yield from _running(a, {h: _server(k) for k, h in servers.items()})
    while tasks:
        waited, seen = yield from _all([("wait_for", {"ids": list(tasks.values()), "wait_s": LOOK_S}),
                                        ("node_telemetry", {"id": a})])
        over = {i["id"] for i in waited.get("items", []) if i.get("done")}
        tasks = {h: t for h, t in tasks.items() if t not in over}
        numbers = {row.get("host"): row.get("custom", {}) for row in seen.get("nodes", [])}
        now, = yield from _all([("status", {"id": a})])
        host = {node.get("handle"): node.get("host") for node in now["swarm"]["nodes"]}
        for k, handle in servers.items():
            its = numbers.get(host.get(handle), {})
            if (not log and handle in tasks   # once in a run: later, a server may have nothing to answer, its workers' node gone
                    and its.get("items_answered") and its.get("items_per_s") == 0 and its.get("items_left")):
                yield [("cancel", {"id": handle})]
                tasks.pop(handle)
                servers[k], = yield from _given(a, me, 1)
                tasks |= yield from _running(a, {servers[k]: _server(k)})
                log.append(f"Server {k} had stalled and was started again.")
                break
    yield " ".join(log) or "Both servers ran to their end."


def compute_lead(n: int, a: str, b: str) -> Turns:
    """Runs the workers where A's swarm says that the servers are, and adds a node for one that is lost."""
    me, log = "compute-lead", []
    workers = dict(enumerate((yield from _given(b, me, n))))
    where: dict[int, str] = {}
    while len(where) < SERVERS:
        where = yield from _advertised(a)
        if len(where) < SERVERS:
            yield [("status", {"id": b, "wait_s": 5})]
    while (yield from _written(where, node=workers[0])).get("exit_code") != 0:   # (the node may still be coming up)
        yield [("status", {"id": b, "wait_s": 10})]
    tasks = yield from _running(b, {h: _worker(i) for i, h in workers.items()})
    while tasks:
        ids = [b, *tasks.values()][:20]
        waited, now = yield from _all([("wait_for", {"ids": ids, "wait_s": LOOK_S}),
                                       ("status", {"id": b})])
        over = {i["id"] for i in waited.get("items", []) if i.get("done")}
        gone = _lost(now["swarm"]) & set(tasks)
        if gone:
            yield from _moved(b, me, gone, workers, tasks)
            log.append("A node was lost, and its workers went on on another one.")
            continue
        tasks = {h: t for h, t in tasks.items() if t not in over}
        if (at := (yield from _advertised(a))) and len(at) == SERVERS and at != where and tasks:
            where = at
            yield from _written(where, node=next(iter(tasks)), session_id="files")
    yield " ".join([f"All {n} workers are done.", *log])


def _advertised(a: str) -> Turns:
    """Where A's swarm says that each server is now."""
    said, = yield from _all([("status", {"id": a, "detail": "services", "active_only": True})])
    return {int(s["name"].removeprefix("server-")): f"{s['host']}:{s['port']}" for s in said.get("services", [])
            if s.get("ready") and s.get("host") and not s.get("stale")}
