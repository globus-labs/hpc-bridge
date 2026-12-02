"""Swarm phase 3 (vault `Planned/Agent swarms.md` §3–§11, §13 "Phase 3"; D8, D10–D15, D19, D20): the swarm's job, its
nodes and a counterpart on each — shared mode, the pilot's (one N-node job divided across agents).

What it is: once the user has confirmed a swarm out of band (phase 2), hpc-bridge submits ONE job for it through Jobs
mode — the frozen job.sh, a job id at qsub, cancellable queued or running, never a parsl block — and that job starts a
small counterpart program on each of its nodes. The coordinator gives a node to a worker with `assign_node`, which
answers a handle (`hnd-…`); the worker runs commands on its node with the tool it already knows, `run_shell(node=…)`
(a persistent shell per session, as on a block), polls long ones with `poll_task`, and gives the node back with
`cancel("hnd-…")`. A node given back stays in the job (a node cannot leave a PBS job): it is free, still billed, and
can be given to another worker. hpc-bridge renews each counterpart's lease while it runs; if renewals stop (the laptop
gone) for the swarm's dead-man time, the counterparts end the job themselves. `status("swm-…")` shows each node's
busy, held and free node-hours; `cancel("swm-…")` drains or aborts the job (`qdel <its id>`, never `-u`); a stop asks
first (`swarms=`). One agent's path through hpc-bridge is unchanged: none of this exists until a swarm is opened.

Written failing first (stage A): strict xfails, plus guards that are green now and stay green. The world is
tests/swarm_world.py: a fake PBS under real bash for the login shape, a fake exchange hosting REAL counterparts
(`hpc_bridge.counterpart.Node`) in this process, the job's frozen job.sh run under bash when "PBS" starts it.

The surface these tests are written against (the stage-A checkpoint fixes it):

- MCP tool 20, `assign_node(swarm_id, worker, node=None)` → `models.NodeResult` {phase: assigned | refused, reason,
  swarm_id, handle ("hnd-" + 12 hex), node: SwarmNode, notice}. Coordinator only. `worker`: the worker's name as the
  coordinator knows it (a label); the handle binds to the first named agent (`_meta`) that uses it. `node`: a free
  node's index (default: the lowest free). refused reasons: swarm_worker | unknown_swarm | closed | per_agent_max (the
  answer carries the worker's current handle) | swarm_full | no_free_node | node_taken | invalid | separate_mode.
- `SwarmNode` {node, host, state: starting | free | assigned | draining | lost | ended, worker, handle,
  busy_node_hours, held_node_hours, free_node_hours}.
- `run_shell(…, node=None)`: node="hnd-…" runs the command on that node through its counterpart, in `session_id`'s
  shell there (cwd and env persist), never as a Globus Compute task. phase complete | running (task_id
  "<handle>.<n>", polled with poll_task) | cold_start (the job is not running yet: nothing sent) | failed (the
  counterpart did not answer within `swarm_nodes.CALL_TIMEOUT_S`) | refused (reason node_released, not_your_node,
  swarm_closed, node_submit — a qsub/sbatch in a node command —, unknown_node). The same command again while it
  runs answers the same task_id.
- `cancel("hnd-…", mode)`: release (coordinator or the holder): drain = TERM the node's commands, `counterpart.GRACE_S`,
  then kill; abort = kill now. status down once nothing of the worker runs there; `blocks_left` names the swarm's job
  (the node is free and still billed). The handle retires: a later call with it is refused (node_released).
- `cancel("swm-…", mode)`: coordinator only. abort = `qdel <the swarm's job id>` over the login shape now; drain =
  admit nothing more, TERM every node's commands, the grace, then end the job. status draining until the scheduler
  lists none of the swarm's jobs, then down; the swarm closes and every handle retires.
- `status("swm-…")` / `status("hnd-…")` → BatchStatus kind "swarm", `swarm: SwarmStatus` {swarm_id, state, job:
  JobInfo, nodes: [SwarmNode], workers: [SwarmWorker {worker, nodes, busy_node_hours, held_node_hours}],
  billed_node_hours, dead_man_minutes}, `envelope`. A worker sees only its own node.
- `stop_endpoint(…, swarms=None|"cancel"|"keep")`, `teardown_endpoint(…, swarms=…)`: a swarm whose job can bill
  makes a stop ask first, naming it (`EndpointStatus.swarms`), changing nothing. A swarm's job is named under
  `swarms`, never `jobs`.
- open_swarm: arguments unchanged. Collecting the user's confirmation of a SHARED swarm lays down the counterpart over
  the login shape (`~/.hpc-bridge/counterpart/`: counterpart.py — the shipped file —, counterpart.json, a venv with
  academy-py, the exchange token in `credential`, 0600 in a 0700 dir, written by a function task, never in a shell's
  text), opens the swarm's envelope (cap = the terms' cap; jobs listed before the open are the user's, never counted),
  reserves the job's whole worst case (a `job` row, source "swarm": nodes × max(walltime, the queue's minimum) ×
  rate), writes the frozen job.sh (its directives are the confirmed `request`'s, plus the facility's
  scheduler_options) and qsubs it ONCE: answer phase open with `job`. SwarmTerms gains `dead_man_minutes` (60, D19);
  the PBS request is `qsub -l select=N -l place=scatter:excl -l walltime=… -q … -A …`. A separate-mode swarm
  (job_per_agent=True) opens as in phase 2 (its budget only): assign_node answers refused separate_mode (deferred).
- `hpc_bridge.counterpart` (a standalone file shipped to the facility; the stdlib only at import, academy only in
  main()): `Node(*, swarm_id, job_id, node, dir, dead_man_s, native, scheduler="pbs", lead=False, host="",
  clock=time.time, push=None, grace_s=GRACE_S, heartbeat_s=HEARTBEAT_S)` with `.id`, `.node`, `.host`, `.lead`,
  `.native`, `.dead_man_s`, `.stopped` (True once it should exit: its dead-man switch ran, or end()),
  `.act(action, args) -> dict` (JSON in, JSON out; args not a dict, or an unknown action:
  {refused}): status → {node, host, lead, lease_left_s, running, sessions {sid: {running: [tickets]}}} | run{session,
  command} → {ticket} | poll{ticket, wait_s} → {state running | exited | killed, rc, tail, truncated} |
  signal{session?, sig} | reset{session?} (no session: every one; kills, clears, pushes node_free) → {killed} |
  renew{} (the caller's times never read) → {lease_until} | end{} (its OWN job only, whatever the args) →
  {cancelling}; `.tick(now=None)`, `.announce()`; events pushed {kind, swarm, job, node, host, counterpart, seq, t}:
  started, heartbeat (every HEARTBEAT_S), command_exit, lease_stale, node_free, ending {reason}. `parse_args(argv)`,
  `read_credential(path)`, `write_secret(rel, text)` (0700 dir, 0600 file, never returns the text), HEARTBEAT_S = 30,
  GRACE_S = 120, TAIL_CHARS. counterpart.json: {exchange, mailbox, heartbeat_s, proxy} — `proxy` the facility entry's
  `node_proxy` (A8: Aurora's compute nodes reach PyPI and the exchange only through ALCF's proxy), for the
  counterpart's own traffic only: never in job.sh, never in a command's environment.
- `hpc_bridge.swarm_nodes` (the core): `LAUNCHERS` (O3, settled live on Aurora 2026-12-02, job 9153546: "ssh" — the
  job's head node starts each other host's counterpart with `ssh -n -o BatchMode=yes -o
  StrictHostKeyChecking=accept-new <host> 'nohup … &'`, the agent's own `mpiexec` then worked; PBS's default. "srun":
  Slurm's default. Never `mpiexec`: a nested one put both inner runs on the first node. `pbsdsh` has no `-u` there:
  not used), chosen by the facility's `swarm_launch`, else the scheduler's default; `launch_line(how)`, `async tick(app)` (the owner's: events, renewals, accounting, the
  coordinator-gone rule, the deadline, the token's rotation), `async reconcile(app)`, `_now()`, RENEW_S,
  CALL_TIMEOUT_S, COORDINATOR_LAPSE_S, ACTIVE_GRACE_S, ROTATE_S, NODE_WAIT_S. `app.exchange`: the exchange
  (hpc_bridge.exchange.Exchange: url, mailbox, token(), call(…, timeout=), drain()).
- The ledger: `swarm` gains job_id, envelope_id, heartbeat (the owner's, by `swarm_nodes._now()`), coordinator_call;
  tables `swarm_node` and `swarm_handle`. The owner (swarm.owner_*) alone submits and renews; another process takes
  over a swarm (reconcile) only when its heartbeat is stale (3 × RENEW_S) AND its pid is gone.
- While a swarm is open its coordinator's OTHER spend paths are refused (reason swarm_open): the relayed yes proves
  nothing there either, and the swarm's budget is the one the user confirmed. Roles are read from the ledger in any
  process: an agent whose `_meta` root is an open swarm's, or bound to one of its handles, is its member.
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

from tests.swarm_world import BASH, HOSTS, MINQ, counterpart_dir, pbs_world, read_json, swarm_job
from tests.test_swarm_phase2 import (
    COORD,
    SWM,
    W1,
    W2,
    _Ctx,
    _fake_globus,
    _ledger,
    _meta,
    _rows,
    _user_confirms,
)

pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]
XF = pytest.mark.xfail(strict=True, reason="swarm phase 3, stage A: not built yet")

W3, W4 = "conv-worker-0003", "conv-worker-0004"
SHARED = {"agents": 4, "walltime": "02:00:00", "queue": "capacity"}   # ONE 4-node job the agents share, 2 h
HND = re.compile(r"^hnd-[0-9a-f]{12}$")
SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"

# the 19 tools of phase 2 and what each REQUIRES: phase 3 adds one tool and no requirement to any
REQUIRED_19 = {"authenticate": [], "complete_login": ["code"], "complete_preauth": ["code"], "list_facilities": [],
               "connect_facility": ["facility"], "ensure_endpoint_up": [], "stop_endpoint": [],
               "teardown_endpoint": [], "login_shell": ["command"], "run_shell": ["command"], "poll_task": ["task_id"],
               "reset_session": [], "run_batch": [], "submit_job": [], "status": [], "cancel": ["id"],
               "export_handoff": ["user_endpoint_config"], "open_campaign": [], "open_swarm": []}


# ---- calls, as a client sends them ------------------------------------------------------------------------------------

async def _as(app, caller: str | None, tool: str, **args):
    """One tool call through FastMCP's own tool manager, from `caller` (its `_meta`: the agent and the swarm's root),
    else with no `_meta` (a one-agent client)."""
    from hpc_bridge import server

    return await server.mcp._tool_manager.call_tool(tool, args, context=_Ctx(app, _meta(caller) if caller else None))


def _clocked(w, monkeypatch) -> None:
    """The core reads the world's clock (the counterparts already do)."""
    from hpc_bridge import swarm_nodes

    monkeypatch.setattr(swarm_nodes, "_now", w.clock)


def _node_env(w, monkeypatch) -> None:
    """A counterpart's own commands (its end()'s qdel) reach the fake PBS, as on a node."""
    for k, v in w.sched.env().items():
        monkeypatch.setenv(k, v)


async def _ask(w, **over):
    return await _as(w.app, COORD, "open_swarm", **{**SHARED, **over})


async def _open(w, g, **over):
    """The coordinator asks; the USER confirms in their own terminal; the coordinator collects (phase 3: the job)."""
    ask = await _ask(w, **over)
    assert ask.phase == "needs_confirmation", ask
    assert _user_confirms(g, ask.swarm.swarm_id).ok
    out = await _as(w.app, COORD, "open_swarm", swarm_id=ask.swarm.swarm_id)
    assert out.phase == "open", out
    return out


async def _running(w, g, monkeypatch, **over):
    """A swarm open, its job started by "PBS" (the frozen job.sh run under bash), the counterparts' `started` collected
    by the core's tick."""
    from hpc_bridge import swarm_nodes

    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 1.0)   # a node command's sync-wait, short for the tests
    out = await _open(w, g, **over)
    w.exchange.start(w, hosts=HOSTS[: out.terms.nodes_per_job])
    await swarm_nodes.tick(w.app)
    return out


async def _assign(w, sid: str, worker: str, *, by: str = COORD, **kw):
    return await _as(w.app, by, "assign_node", swarm_id=sid, worker=worker, **kw)


async def _on(w, caller: str | None, handle: str, command: str, **kw):
    return await _as(w.app, caller, "run_shell", command=command, node=handle, **kw)


def _qsubs(w) -> list[list[str]]:
    return w.sched.calls("qsub")


def _scoped(commands: list[str]) -> None:
    """No cancel of ours is ever by user: no `qdel -u`, no `qselect … | qdel` (ledger-scoped, by id only)."""
    for c in commands:
        assert not re.search(r"\bqdel\b[^;|&\n]*\s-u\b", c), c
        assert not re.search(r"qselect[^;&\n]*\|\s*(xargs\s+)?qdel", c), c


def _tools() -> dict:
    from hpc_bridge import server

    return {t.name: t for t in asyncio.run(server.mcp.list_tools())}


# ================================================================================================================
# 0. Guards: green now, green after — one agent's path is unchanged
# ================================================================================================================

async def test_a_login_command_without_a_node_never_reaches_the_exchange(tmp_path):
    w = pbs_world(tmp_path)
    out = await _as(w.app, None, "run_shell", command="echo hi", shape="login")
    assert out.phase == "complete" and "hi" in out.stdout, out
    assert w.exchange.calls == [] and w.exchange.nodes == {}


async def test_asking_for_a_swarm_still_submits_nothing(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    assert ask.phase == "needs_confirmation" and SWM.match(ask.swarm.swarm_id), ask
    assert _qsubs(w) == [] and w.login.functions == [] and _rows("job") == []
    assert not counterpart_dir(w).exists()


# ================================================================================================================
# 1. The surface: one new tool, one new argument on run_shell, `swarms` on the stops
# ================================================================================================================

@XF
def test_assign_node_is_the_one_new_tool_with_three_flat_arguments():
    tools = _tools()
    assert set(tools) == set(REQUIRED_19) | {"assign_node"}, sorted(set(tools) ^ (set(REQUIRED_19) | {"assign_node"}))
    schema = tools["assign_node"].inputSchema
    assert set(schema["properties"]) == {"swarm_id", "worker", "node"}
    assert sorted(schema.get("required", [])) == ["swarm_id", "worker"]
    flat = {"string", "integer", "number", "boolean", "null"}
    for name, p in schema["properties"].items():
        kinds = {p.get("type")} if "type" in p else {x.get("type") for x in p.get("anyOf", [])}
        assert kinds <= flat, (name, p)
    doc = tools["assign_node"].description or ""
    first = doc.split("\n\n", 1)[0]
    assert "node" in first and "worker" in first and "hnd-" in doc
    assert len(doc.split()) <= 150


@XF
def test_run_shell_gains_node_and_the_stops_gain_swarms_nothing_else_changes():
    tools = _tools()
    for name, required in REQUIRED_19.items():
        assert sorted(tools[name].inputSchema.get("required", [])) == sorted(required), name
    rs = tools["run_shell"].inputSchema["properties"]
    assert set(rs) == {"command", "session_id", "shape", "confirm_spend", "node"}
    assert rs["node"].get("default") is None and rs["session_id"]["default"] == "default"
    for stop in ("stop_endpoint", "teardown_endpoint"):
        p = tools[stop].inputSchema["properties"]["swarms"]
        assert p.get("default") is None
        assert {"cancel", "keep"} <= set(json.dumps(p).replace('"', " ").split())
    assert set(tools["open_swarm"].inputSchema["properties"]) == {
        "agents", "walltime", "nodes_per_agent", "job_per_agent", "queue", "account", "cap", "deadline_hours",
        "swarm_id"}
    assert "node" in (tools["run_shell"].description or "") and "hnd-" in (tools["run_shell"].description or "")


@XF
async def test_the_terms_show_the_dead_man_time_and_the_pbs_line_asks_whole_scattered_nodes(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    t = (await _ask(w)).terms
    assert t.dead_man_minutes == 60                                   # D19: the default, shown in the terms
    assert t.request == "qsub -l select=4 -l place=scatter:excl -l walltime=02:00:00 -q capacity", t.request


# ================================================================================================================
# 2. The counterpart (hpc_bridge.counterpart): the shipped file's core, on this machine's bash
# ================================================================================================================

def _node(tmp_path, *, clock=None, lead=False, dead_man_s=3600.0, native="1001.pbsserver", node=1, events=None,
          **kw):
    from hpc_bridge import counterpart

    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    out = events if events is not None else []
    return counterpart.Node(swarm_id="swm-0123456789ab", job_id="job-0123456789ab", node=node, dir=str(d),
                            dead_man_s=dead_man_s, native=native, scheduler="pbs", lead=lead, host=f"h{node}",
                            clock=clock or time.time, push=out.append, **kw), out


def _wait_exit(n, ticket: str, s: float = 10.0) -> dict:
    return n.act("poll", {"ticket": ticket, "wait_s": s})


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@XF
def test_the_counterpart_is_a_standalone_file_the_stdlib_only_at_import():
    path = SRC / "counterpart.py"
    tree = ast.parse(path.read_text())
    top: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            top |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            top.add((node.module or "").split(".")[0])
    assert top <= set(sys.stdlib_module_names) | {"__future__"}, top - set(sys.stdlib_module_names)
    every = {(n.module or "").split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    every |= {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    assert "hpc_bridge" not in every and "academy" in every        # academy: only inside main(), on the node
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "RuntimeConfig"]
    assert calls and all(any(k.arg == "allowed_deserializers" for k in c.keywords) for c in calls)   # JSON only (A1)


@XF
def test_every_action_is_json_in_and_json_out(tmp_path):
    n, _ = _node(tmp_path)
    for action, args in (("status", {}), ("run", {"session": "a", "command": "echo x"}), ("renew", {}),
                         ("signal", {"session": "a", "sig": "TERM"}), ("reset", {"session": "a"}),
                         ("nope", {}), ("run", {"session": "a"})):
        got = n.act(action, args)
        assert isinstance(got, dict) and json.loads(json.dumps(got)) == got, (action, got)
    assert "refused" in n.act("nope", {}) and "refused" in n.act("run", {"session": "a"})
    assert "refused" in n.act("run", ["not", "a", "dict"])


@XF
def test_a_session_keeps_its_cwd_and_env_and_two_sessions_are_apart(tmp_path):
    n, _ = _node(tmp_path)
    here = tmp_path / "work"
    here.mkdir()
    t = n.act("run", {"session": "a", "command": f"cd {here} && export HPCB_X=kept"})["ticket"]
    assert _wait_exit(n, t)["rc"] == 0
    t = n.act("run", {"session": "a", "command": "pwd; echo X=${HPCB_X:-none}"})["ticket"]
    got = _wait_exit(n, t)
    assert got["state"] == "exited" and str(here) in got["tail"] and "X=kept" in got["tail"], got
    t = n.act("run", {"session": "b", "command": "pwd; echo X=${HPCB_X:-none}"})["ticket"]
    other = _wait_exit(n, t)
    assert str(here) not in other["tail"] and "X=none" in other["tail"], other


@XF
def test_a_command_is_a_ticket_polled_to_its_exit_and_its_tail_is_cut_to_the_end(tmp_path):
    from hpc_bridge import counterpart

    n, events = _node(tmp_path)
    t = n.act("run", {"session": "a", "command": "sleep 0.6; echo done; exit 3"})["ticket"]
    first = n.act("poll", {"ticket": t, "wait_s": 0})
    assert first["state"] == "running" and first["rc"] is None, first
    got = _wait_exit(n, t)
    assert (got["state"], got["rc"]) == ("exited", 3) and "done" in got["tail"], got
    n.tick()
    assert any(e["kind"] == "command_exit" and e.get("rc") == 3 for e in events)
    big = n.act("run", {"session": "a", "command": "seq 1 200000; echo THE_END"})["ticket"]
    out = _wait_exit(n, big)
    assert out["truncated"] is True and out["tail"].rstrip().endswith("THE_END")
    assert len(out["tail"]) <= counterpart.TAIL_CHARS + 200


@XF
def test_a_reset_kills_the_sessions_commands_and_clears_it(tmp_path):
    n, events = _node(tmp_path)
    t = n.act("run", {"session": "a", "command": "echo $$ > pid; exec sleep 300"})["ticket"]
    pidfile = None
    for _ in range(100):
        st = n.act("status", {})
        found = list(Path(tmp_path).rglob("pid"))
        if found and found[0].read_text().strip():
            pidfile = found[0]
            break
        time.sleep(0.05)
    assert pidfile is not None and st["running"] == 1, st
    pid = int(pidfile.read_text())
    got = n.act("reset", {})
    assert got.get("killed", 0) >= 1, got
    for _ in range(100):
        if not _alive(pid):
            break
        time.sleep(0.05)
    assert not _alive(pid)
    assert n.act("poll", {"ticket": t, "wait_s": 1})["state"] in ("killed", "exited")
    assert n.act("status", {})["running"] == 0
    assert any(e["kind"] == "node_free" for e in events)


_STUBBORN = ("trap 'echo TERM >> {m}' TERM; echo $$ > {m}.pid; while :; do sleep 0.1; done")


def _stubborn(n, tmp_path, session="a") -> tuple[str, Path]:
    m = tmp_path / f"marker-{session}"
    t = n.act("run", {"session": session, "command": _STUBBORN.format(m=m)})["ticket"]
    for _ in range(100):
        if Path(f"{m}.pid").exists() and Path(f"{m}.pid").read_text().strip():
            break
        time.sleep(0.05)
    return t, m


def _settle(pred, s: float = 5.0) -> bool:
    end = time.time() + s
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


@XF
def test_the_dead_man_switch_terms_then_kills_and_frees_the_node(tmp_path, monkeypatch):
    from hpc_bridge import counterpart
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n, events = _node(tmp_path, clock=clock, dead_man_s=3600)
    t, m = _stubborn(n, tmp_path)
    clock.advance(3599)
    n.tick()
    assert not m.exists() and not any(e["kind"] == "lease_stale" for e in events)
    clock.advance(2)
    n.tick()
    assert _settle(lambda: m.exists() and "TERM" in m.read_text())          # the checkpoint signal first
    assert any(e["kind"] == "lease_stale" for e in events)
    assert n.act("poll", {"ticket": t, "wait_s": 0})["state"] == "running"   # it ignored TERM: the grace runs
    clock.advance(counterpart.GRACE_S + 1)
    n.tick()
    assert _settle(lambda: n.act("poll", {"ticket": t, "wait_s": 0})["state"] in ("killed", "exited"))
    assert any(e["kind"] == "node_free" for e in events)
    assert not any(e["kind"] == "ending" for e in events)                    # a non-lead never ends the job
    assert n.stopped                                                         # ...but stops: no orphan on the node


@XF
def test_the_lead_counterparts_dead_man_switch_ends_its_own_job_only(tmp_path, monkeypatch):
    from hpc_bridge import counterpart
    from tests.fake_sched import FakeSched
    from tests.swarm_world import FakeClock

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    mine, other = sched.add_job(state="RUNNING", nodes=4), sched.add_job(state="RUNNING")
    for k, v in sched.env().items():
        monkeypatch.setenv(k, v)
    clock = FakeClock()
    n, events = _node(tmp_path, clock=clock, lead=True, node=0, native=f"{mine}.pbsserver")
    clock.advance(3601)
    n.tick()
    clock.advance(counterpart.GRACE_S + 1)
    n.tick()
    assert _settle(lambda: sched.job(mine)["state"] == "CANCELLED")
    assert sched.calls("qdel") == [["qdel", f"{mine}.pbsserver"]]            # by id: never -u, never another
    assert sched.job(other)["state"] == "RUNNING"
    assert any(e["kind"] == "ending" and e.get("reason") == "dead_man" for e in events) and n.stopped


@XF
def test_renewals_keep_it_alive_on_its_own_clock(tmp_path):
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n, events = _node(tmp_path, clock=clock, dead_man_s=3600)
    for _ in range(12):                                     # 3 × T, renewed every 15 minutes
        clock.advance(900)
        got = n.act("renew", {"lease_until": 0, "now": 0})  # the laptop's times are never read
        assert got["lease_until"] == pytest.approx(clock.t + 3600), got
        n.tick()
    assert not any(e["kind"] in ("lease_stale", "node_free", "ending") for e in events)
    assert n.act("status", {})["lease_left_s"] == pytest.approx(3600)


@XF
def test_end_cancels_the_counterparts_own_job_by_id(tmp_path, monkeypatch):
    from tests.fake_sched import FakeSched

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    jid = sched.add_job(state="RUNNING", nodes=2)
    for k, v in sched.env().items():
        monkeypatch.setenv(k, v)
    n, _ = _node(tmp_path, node=1, native=f"{jid}.pbsserver")
    got = n.act("end", {"job": "9999.pbsserver"})                # another id is never taken from the caller
    assert got.get("cancelling") == f"{jid}.pbsserver", got
    assert _settle(lambda: sched.job(jid)["state"] == "CANCELLED")
    assert sched.calls("qdel") == [["qdel", f"{jid}.pbsserver"]]


@XF
def test_a_command_never_inherits_the_counterparts_proxy_or_credential_path(tmp_path, monkeypatch):
    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "no_proxy"):
        monkeypatch.setenv(k, "http://proxy.example.invalid:3128")
    monkeypatch.setenv("HPCB_COUNTERPART_CRED", str(tmp_path / "credential"))
    n, _ = _node(tmp_path)
    t = n.act("run", {"session": "a", "command": "env | sort"})["ticket"]
    env = _wait_exit(n, t)["tail"]
    assert "proxy.example.invalid" not in env and "HPCB_COUNTERPART" not in env, env
    assert "HOME=" in env


@XF
def test_the_credential_is_a_private_file_written_by_a_function_and_refused_when_loose(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    monkeypatch.setenv("HOME", str(tmp_path))
    got = counterpart.write_secret(".hpc-bridge/counterpart/credential", "secret-value-1")
    p = tmp_path / ".hpc-bridge" / "counterpart" / "credential"
    assert "secret-value-1" not in json.dumps(got)
    assert p.read_text().strip() == "secret-value-1"
    assert p.stat().st_mode & 0o777 == 0o600 and p.parent.stat().st_mode & 0o777 == 0o700
    assert counterpart.read_credential(str(p)) == "secret-value-1"
    p.chmod(0o644)
    assert counterpart.read_credential(str(p)) is None                         # readable by others: refused (A7)
    assert counterpart.write_secret(".hpc-bridge/counterpart/credential", "secret-value-2") is not None
    assert p.stat().st_mode & 0o777 == 0o600 and counterpart.read_credential(str(p)) == "secret-value-2"


@XF
def test_events_carry_the_counterpart_and_a_rising_seq_and_status_shows_whats_running(tmp_path):
    from hpc_bridge import counterpart
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n, events = _node(tmp_path, clock=clock)
    n.announce()
    for _ in range(3):
        clock.advance(counterpart.HEARTBEAT_S)
        n.tick()
    kinds = [e["kind"] for e in events]
    assert kinds[0] == "started" and kinds.count("heartbeat") == 3, kinds
    assert all(e["counterpart"] == n.id and e["node"] == 1 and e["swarm"] == "swm-0123456789ab" for e in events)
    seqs = [e["seq"] for e in events]
    assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)
    t = n.act("run", {"session": "sim", "command": "sleep 300"})["ticket"]
    st = n.act("status", {})
    assert st["running"] == 1 and t in st["sessions"]["sim"]["running"], st        # D20: a running command is activity
    n.act("reset", {})


@XF
def test_parse_args_reads_what_the_job_script_passes():
    from hpc_bridge import counterpart

    kw = counterpart.parse_args(["--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "2", "--dir",
                                 "/x/jobs/job-0123456789ab", "--dead-man-s", "3600", "--native", "1001.pbsserver",
                                 "--scheduler", "pbs"])
    assert kw == {"swarm_id": "swm-0123456789ab", "job_id": "job-0123456789ab", "node": 2,
                  "dir": "/x/jobs/job-0123456789ab", "dead_man_s": 3600.0, "native": "1001.pbsserver",
                  "scheduler": "pbs", "lead": False}
    assert counterpart.parse_args(["--swarm", "s", "--job", "j", "--node", "0", "--dir", "/d", "--dead-man-s", "60",
                                   "--native", "1", "--scheduler", "slurm", "--lead"])["lead"] is True


# ================================================================================================================
# 3. The launch (O3, behind ONE function) and the frozen job script
# ================================================================================================================

@XF
def test_the_launchers_are_one_line_each_and_mpiexec_is_not_one():
    from hpc_bridge import swarm_nodes

    assert {"ssh", "srun"} <= set(swarm_nodes.LAUNCHERS)
    for how in swarm_nodes.LAUNCHERS:
        line = swarm_nodes.launch_line(how)
        assert "\n" not in line.strip() and "mpiexec" not in line, (how, line)
    ssh = swarm_nodes.launch_line("ssh")       # Aurora, live: one ssh per other host from the head node
    assert "BatchMode=yes" in ssh and re.search(r"StrictHostKeyChecking=(accept-new|no)\b", ssh), ssh
    assert re.search(r"(^|\s)-n(\s|$)", ssh) or "</dev/null" in ssh, ssh   # never reads the job's node list
    assert "nohup" in ssh, ssh
    with pytest.raises(ValueError):
        swarm_nodes.launch_line("mpiexec")      # a nested mpiexec puts its runs on the first node (Aurora, live)


def _started(w) -> list[tuple[str, list[str]]]:
    return [(a[a.index("--node") + 1], a) for a in w.exchange.started]


@XF
@pytest.mark.parametrize("launch", [None, "ssh"])
async def test_the_job_starts_one_counterpart_per_node_the_first_the_lead(tmp_path, monkeypatch, launch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, launch=launch)
    _node_env(w, monkeypatch)
    _clocked(w, monkeypatch)
    await _open(w, g)
    nodes = w.exchange.start(w)
    assert sorted(n.node for n in nodes) == [0, 1, 2, 3]
    assert {n.node: n.host for n in nodes} == dict(enumerate(HOSTS))         # node i: the nodefile's i-th host
    assert [n.node for n in nodes if n.lead] == [0]
    calls = (w.home / "launch.calls").read_text().splitlines()
    tool = launch or "ssh"                                                      # PBS's default (O3, Aurora live)
    assert len(calls) == 3 and all(c.startswith(tool + " ") for c in calls), calls   # nodes 1..3; node 0 is local
    assert not (w.home / "launch.calls").read_text().count("mpiexec")
    for n in nodes:
        assert n.dead_man_s == 3600 and n.native == f"{swarm_job(w)['id']}.pbsserver"


@XF
async def test_the_job_ends_when_its_lead_counterpart_exits(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    py = counterpart_dir(w) / "venv" / "bin" / "python"
    py.write_text("#!/bin/sh\ncase \" $* \" in *' --lead '*) exit 7;; esac\nexit 0\n")   # the lead fails to start
    job = swarm_job(w)
    nodefile = tmp_path / "nf"
    nodefile.write_text("".join(f"{h}\n" for h in HOSTS))
    env = {**w.login.env(), "PBS_JOBID": f"{job['id']}.pbsserver", "PBS_NODEFILE": str(nodefile)}
    script = Path(job["script_path"])
    p = subprocess.run([BASH, str(script)], cwd=str(script.parent), env=env, capture_output=True, text=True,
                       timeout=30)
    assert p.returncode == 7, (p.returncode, p.stderr[-400:])               # the job ends with it: nothing bills on
    assert (script.parent / "exit_code").read_text().strip() == "7"


def _directives(text: str, prefix: str = "#PBS") -> list[str]:
    return [ln[len(prefix):].strip() for ln in text.splitlines() if ln.startswith(prefix + " ")]


@XF
async def test_the_job_script_asks_exactly_what_the_user_confirmed(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, scheduler_options="#PBS -l filesystems=home:flare")
    out = await _open(w, g, account="Diaspora")
    job = swarm_job(w)
    text = Path(job["script_path"]).read_text()
    got = _directives(text)
    request = out.terms.request.split()[1:]                                    # after `qsub`
    asked = [" ".join(request[i:i + 2]) for i in range(0, len(request), 2)]
    assert asked == ["-l select=4", "-l place=scatter:excl", "-l walltime=02:00:00", "-q capacity", "-A Diaspora"]
    extra = [d for d in got if d not in asked]
    assert all(d in asked or d.startswith("-N hpcb-swm-") or d == "-l filesystems=home:flare" for d in got), extra
    assert set(asked) <= set(got) and "-l filesystems=home:flare" in got     # Aurora's mandatory filesystems
    led = _ledger()
    row = led.job(led.swarm(out.swarm.swarm_id)["job_id"])
    assert row["script_hash"] == hashlib.sha256(Path(job["script_path"]).read_bytes()).hexdigest()


@XF
async def test_the_facility_proxy_is_the_counterparts_alone(tmp_path, monkeypatch):
    """A8 (Aurora, live 2026-12-02): compute nodes reach PyPI and the exchange only through the facility's proxy. The
    counterpart gets it from the facility entry (counterpart.json); the job script and the agent's commands never do."""
    g = _fake_globus(monkeypatch)
    proxy = "http://proxy.example.invalid:3128"
    w = pbs_world(tmp_path, node_proxy=proxy)
    await _open(w, g)
    assert read_json(counterpart_dir(w) / "counterpart.json")["proxy"] == proxy
    assert "proxy.example.invalid" not in Path(swarm_job(w)["script_path"]).read_text()


@XF
async def test_no_secret_is_in_any_shell_text_the_job_script_or_the_config(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    tok = w.exchange.token()
    assert not any(tok in c for c in w.login.commands)                       # never a shell's text (ps on the login)
    assert tok not in Path(swarm_job(w)["script_path"]).read_text()
    cfg = counterpart_dir(w) / "counterpart.json"
    assert tok not in cfg.read_text()
    cred = counterpart_dir(w) / "credential"
    assert cred.read_text().strip() == tok
    assert cred.stat().st_mode & 0o777 == 0o600 and cred.parent.stat().st_mode & 0o777 == 0o700
    assert [f[0] for f in w.login.functions] == ["write_secret"]             # a function task, as A9's put_token


@XF
async def test_the_counterpart_is_laid_down_once_from_the_shipped_file(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    d = counterpart_dir(w)
    shipped = (SRC / "counterpart.py").read_bytes()
    assert hashlib.sha256((d / "counterpart.py").read_bytes()).digest() == hashlib.sha256(shipped).digest()
    cfg = read_json(d / "counterpart.json")
    assert cfg["exchange"] == w.exchange.url and cfg["mailbox"] == w.exchange.mailbox
    assert cfg.get("heartbeat_s") == 30
    uv = (w.home / "uv.calls").read_text()
    assert "uv venv" in uv and re.search(r"pip install .*academy-py==\d", uv), uv
    await _open(w, g, agents=2)                                                # a second swarm: nothing rebuilt
    assert (w.home / "uv.calls").read_text().count("uv venv") == 1


# ================================================================================================================
# 4. Opening: the swarm's job, through Jobs mode, reserved at its whole worst case
# ================================================================================================================

@XF
async def test_collecting_the_users_confirmation_submits_one_job_and_reserves_its_worst_case(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    sid = out.swarm.swarm_id
    assert len(_qsubs(w)) == 1 and w.compute == []                           # one qsub; never a parsl block
    assert out.job is not None and out.job.native_id and out.job.native_id.endswith(".pbsserver"), out
    assert out.job.source == "swarm" and out.job.worst_case == pytest.approx(8.0)   # 4 nodes × 2 h × 1/node-hour
    led = _ledger()
    s = led.swarm(sid)
    job = led.job(s["job_id"])
    assert job["source"] == "swarm" and job["nodes"] == 4 and job["native_id"] == out.job.native_id
    env = led.envelope(s["envelope_id"])
    assert env["cap"] == pytest.approx(out.terms.cap) and env["approved_by"] == sid
    nodes = _rows("swarm_node", swarm_id=sid)
    assert sorted(r["idx"] for r in nodes) == [0, 1, 2, 3] and {r["state"] for r in nodes} == {"starting"}
    assert "assign_node" in (out.notice or "")


@XF
async def test_the_reservation_counts_the_queues_minimum_charge(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g, agents=2, queue="minq", walltime="01:00:00")     # 1 h asked, 2 h the queue's minimum
    assert MINQ.min_charge_h == 2.0
    led = _ledger()
    job = led.job(led.swarm(out.swarm.swarm_id)["job_id"])
    assert job["worst_case"] == pytest.approx(2 * 2.0 * 1.0)                  # never understated


@XF
async def test_collecting_again_or_from_another_server_submits_nothing_more(tmp_path, monkeypatch):
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    sid = out.swarm.swarm_id
    again = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert again.phase == "open" and again.job.native_id == out.job.native_id
    w2 = new_server(w)
    other = await _as(w2.app, COORD, "open_swarm", swarm_id=sid)
    assert other.phase == "open" and other.job.native_id == out.job.native_id
    assert len(_qsubs(w)) == 1 and len(_rows("job")) == 1


@XF
async def test_jobs_the_user_ran_before_the_open_are_never_counted_against_the_swarm(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    theirs = w.sched.add_job(state="RUNNING", nodes=8, timelimit_min=600)    # the user's own, already running
    out = await _open(w, g)                                                   # cap = the worst case exactly
    assert out.job is not None and len(_qsubs(w)) == 1, out
    led = _ledger()
    env = led.envelope(led.swarm(out.swarm.swarm_id)["envelope_id"])
    assert theirs in " ".join(led.excluded_jobs(env["id"])) or not float(env.get("unledgered_hold") or 0)


@XF
async def test_a_separate_mode_swarm_opens_its_budget_only_and_assigning_is_deferred(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g, agents=2, job_per_agent=True)
    assert _qsubs(w) == [] and out.job is None
    got = await _assign(w, out.swarm.swarm_id, "w1")
    assert got.phase == "refused" and got.reason == "separate_mode", got
    assert "job_per_agent" in (got.notice or "")


@XF
async def test_a_queued_swarm_job_is_cancelled_by_its_id(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    sid, native = out.swarm.swarm_id, out.job.native_id
    other = w.sched.add_job(state="PENDING")
    got = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert got.status in ("down", "draining"), got
    assert w.sched.calls("qdel") == [["qdel", native]]
    assert w.sched.job(native)["state"] == "CANCELLED" and w.sched.job(other)["state"] == "PENDING"
    _scoped(w.login.commands)
    final = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert final.status == "down" and _ledger().swarm(sid)["state"] == "closed", final


# ================================================================================================================
# 5. Assignment and handles
# ================================================================================================================

@XF
async def test_the_coordinator_assigns_a_node_and_gets_a_handle(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    got = await _assign(w, sid, "w1")                                         # before the job runs: recorded
    assert got.phase == "assigned" and HND.match(got.handle) and got.node.node == 0, got
    assert got.node.state == "starting" and got.node.worker == "w1"
    w.exchange.start(w)
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.kind == "swarm", st
    by = {n.node: n for n in st.swarm.nodes}
    assert by[0].state == "assigned" and by[0].handle == got.handle and by[0].host == HOSTS[0]
    assert {by[i].state for i in (1, 2, 3)} == {"free"}


@XF
async def test_only_the_coordinator_assigns_and_only_in_an_open_swarm(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id
    worker = await _assign(w, sid, "w2", by=W1)
    assert worker.phase == "refused" and worker.reason == "swarm_worker", worker
    unknown = await _assign(w, "swm-000000000000", "w1")
    assert unknown.phase == "refused" and unknown.reason == "unknown_swarm", unknown
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    closed = await _assign(w, sid, "w1")
    assert closed.phase == "refused" and closed.reason in ("closed", "unknown_swarm"), closed
    assert _rows("swarm_handle") == []


@XF
async def test_an_assignment_past_the_per_agent_max_is_refused_by_name_with_the_handle_it_holds(tmp_path,
                                                                                                monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id                                  # nodes_per_agent: 1
    first = await _assign(w, sid, "w1")
    again = await _assign(w, sid, "w1")                                       # a duplicated turn, or a greedy ask
    assert again.phase == "refused" and again.reason == "per_agent_max", again
    assert again.handle == first.handle and again.node.node == first.node.node
    assert len(_rows("swarm_handle", swarm_id=sid)) == 1


@XF
async def test_more_workers_than_the_terms_allow_are_refused(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g, agents=2, nodes_per_agent=2)).swarm.swarm_id     # 4 nodes, 2 workers of 2 nodes
    for worker in ("w1", "w1", "w2"):
        assert (await _assign(w, sid, worker)).phase == "assigned"
    third = await _assign(w, sid, "w3")
    assert third.phase == "refused" and third.reason == "swarm_full", third
    assert "w1" in (third.notice or "") and "w2" in (third.notice or "")
    assert (await _assign(w, sid, "w2")).phase == "assigned"                  # w2's own second node: still fits


@XF
async def test_a_named_node_is_given_if_free_and_refused_by_name_if_not(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id
    got = await _assign(w, sid, "w1", node=2)
    assert got.phase == "assigned" and got.node.node == 2, got
    taken = await _assign(w, sid, "w2", node=2)
    assert taken.phase == "refused" and taken.reason == "node_taken" and "w1" in (taken.notice or ""), taken
    bad = await _assign(w, sid, "w2", node=9)
    assert bad.phase == "refused" and bad.reason == "invalid", bad


@XF
async def test_a_handle_is_bound_to_the_first_agent_that_uses_it(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    mine = await _on(w, W1, h, "echo mine")
    assert mine.phase == "complete" and "mine" in mine.stdout, mine
    sent = len(w.exchange.calls)
    other = await _on(w, W2, h, "cat /etc/hostname")
    assert other.phase == "refused" and other.reason == "not_your_node" and "coordinator" in (other.notice or "")
    implicit = await _on(w, None, h, "echo implicit")                          # no _meta: no one's
    assert implicit.phase == "refused" and implicit.reason == "not_your_node", implicit
    assert len(w.exchange.calls) == sent                                       # nothing reached the counterpart
    assert (await _on(w, W1, h, "echo again")).phase == "complete"


@XF
async def test_a_ghost_never_reattaches_and_the_next_holder_starts_fresh(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    got = await _assign(w, sid, "w1", node=1)
    h1 = got.handle
    long = await _on(w, W1, h1, "export HPCB_MARK=w1; cd /tmp && sleep 300", )
    assert long.phase == "running" and long.task_id and long.task_id.startswith(h1 + "."), long
    rel = await _as(w.app, COORD, "cancel", id=h1, mode="abort")
    assert rel.status == "down", rel
    ghost = await _on(w, W1, h1, "echo back")                                  # the App resumed the conversation
    assert ghost.phase == "refused" and ghost.reason == "node_released" and "coordinator" in (ghost.notice or "")
    old = await _as(w.app, W1, "poll_task", task_id=long.task_id)
    assert old.phase == "refused" and old.reason == "node_released", old
    h3 = (await _assign(w, sid, "w3", node=1)).handle
    assert h3 != h1
    fresh = await _on(w, W3, h3, "echo HPCB_SEEN=${HPCB_MARK:-none}; pwd")
    assert "HPCB_SEEN=none" in fresh.stdout and fresh.stdout.strip().splitlines()[-1] != "/tmp", fresh


# ================================================================================================================
# 6. Using a node: run_shell(node=…)
# ================================================================================================================

@XF
async def test_a_node_command_goes_to_its_counterpart_never_through_compute(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1", node=2)).handle
    login_sent = len(w.login.commands)
    out = await _on(w, W1, h, "echo on-the-node; exit 4")
    assert out.phase == "complete" and out.exit_code == 4 and "on-the-node" in out.stdout, out
    assert w.compute == [] and len(w.login.commands) == login_sent
    runs = [c for c in w.exchange.calls if c[1] == "run"]
    assert len(runs) == 1 and runs[0][0] == w.exchange.by_node(2).id


@XF
async def test_a_nodes_session_persists_and_session_id_keeps_two_apart(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    d = tmp_path / "sim"
    d.mkdir()
    await _on(w, W1, h, f"cd {d}; export HPCB_MARK=kept")
    again = await _on(w, W1, h, "pwd; echo HPCB_SEEN=${HPCB_MARK:-none}")
    assert str(d) in again.stdout and "HPCB_SEEN=kept" in again.stdout, again
    other = await _on(w, W1, h, "echo HPCB_SEEN=${HPCB_MARK:-none}", session_id="watch")
    assert "HPCB_SEEN=none" in other.stdout, other


@XF
async def test_a_long_command_is_polled_and_the_same_command_again_is_the_same_task(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.5)
    h = (await _assign(w, sid, "w1")).handle
    cmd = "sleep 1.5; echo simulated"
    first = await _on(w, W1, h, cmd)
    assert first.phase == "running" and first.task_id.startswith(h + "."), first
    dup = await _on(w, W1, h, cmd)                                             # the split-brain's duplicated turn
    assert dup.phase == "running" and dup.task_id == first.task_id, dup
    assert sum(1 for c in w.exchange.calls if c[1] == "run") == 1
    done = await _as(w.app, W1, "poll_task", task_id=first.task_id, wait=10)
    assert done.phase == "complete" and "simulated" in done.stdout, done


@XF
async def test_before_the_job_runs_a_node_command_is_a_cold_start_and_nothing_is_sent(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    h = (await _assign(w, out.swarm.swarm_id, "w1")).handle
    got = await _on(w, W1, h, "hostname")
    assert got.phase == "cold_start" and out.job.native_id in (got.notice or "") and "capacity" in (got.notice or "")
    assert w.exchange.calls == []


@XF
@pytest.mark.parametrize("cmd", ["qsub job.sh", "cd /x && sbatch --wrap hostname", "env X=1 qsub -l select=2 j.sh"])
async def test_a_scheduler_submit_on_a_node_is_refused_by_name(tmp_path, monkeypatch, cmd):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    sent = len(w.exchange.calls)
    got = await _on(w, W1, h, cmd)
    assert got.phase == "refused" and got.reason == "node_submit", got
    assert len(w.exchange.calls) == sent and len(_qsubs(w)) == 1


@XF
async def test_a_silent_counterpart_is_a_bounded_failure_and_its_node_reads_lost_never_ended(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    monkeypatch.setattr(swarm_nodes, "CALL_TIMEOUT_S", 0.5)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1", node=3)).handle
    w.exchange.dead.add(w.exchange.by_node(3).id)
    t0 = time.monotonic()
    got = await _on(w, W1, h, "hostname")
    assert got.phase == "failed" and "answer" in (got.notice or ""), got
    assert time.monotonic() - t0 < 5
    w.clock.advance(4 * 30)                                                    # past 3 missed heartbeats
    w.exchange.tick()
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    node3 = next(n for n in st.swarm.nodes if n.node == 3)
    assert node3.state == "lost", node3                                        # silence: look, never `down`
    assert st.swarm.job.state.upper() in ("RUNNING", "R")


# ================================================================================================================
# 7. Leases, the dead-man switch, the coordinator-gone rule, reconcile, roles across processes
# ================================================================================================================

@XF
async def test_the_owner_renews_every_counterpart_and_none_fires_while_it_does(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, walltime="04:00:00")).swarm.swarm_id
    for i in range(int(3 * 3600 / swarm_nodes.RENEW_S)):                      # 3 × T of ticks
        w.clock.advance(swarm_nodes.RENEW_S)
        if i % 10 == 0:                                                        # the coordinator is still there
            await _as(w.app, COORD, "status", id=sid)
        await swarm_nodes.tick(w.app)
        w.exchange.tick()
    renewed = {c[0] for c in w.exchange.calls if c[1] == "renew"}
    assert renewed == set(w.exchange.nodes)
    assert not [e for e in w.exchange.events if e["kind"] in ("lease_stale", "ending")]
    assert swarm_job(w)["state"] == "RUNNING"


@XF
async def test_with_the_host_gone_the_job_ends_within_t_plus_the_grace_with_no_call(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)                                    # renewed once, then the laptop is gone
    w.clock.advance(3600 + 1)
    w.exchange.tick()
    w.clock.advance(counterpart.GRACE_S + 1)
    w.exchange.tick()
    assert _settle(lambda: swarm_job(w)["state"] == "CANCELLED")
    assert w.sched.calls("qdel") == [["qdel", out.job.native_id]]


async def _idle_workers(w, g, monkeypatch):
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    hs = [(await _assign(w, sid, f"w{i}")).handle for i in (1, 2)]
    await _on(w, W1, hs[0], "echo hi")
    await _on(w, W2, hs[1], "echo hi")
    return sid, hs


@XF
async def test_the_coordinator_gone_and_no_worker_active_the_swarm_drains_and_ends(tmp_path, monkeypatch):
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid, _hs = await _idle_workers(w, g, monkeypatch)
    w.clock.advance(swarm_nodes.COORDINATOR_LAPSE_S + swarm_nodes.ACTIVE_GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.exchange.tick()
    assert _settle(lambda: swarm_job(w)["state"] == "CANCELLED")
    await swarm_nodes.tick(w.app)
    s = _ledger().swarm(sid)
    assert s["state"] == "closed" and "coordinator" in (s["close_reason"] or ""), s


@XF
async def test_a_worker_waiting_on_a_running_simulation_keeps_the_swarm_running(tmp_path, monkeypatch):
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid, hs = await _idle_workers(w, g, monkeypatch)
    sim = await _on(w, W1, hs[0], "sleep 600")                                 # D20: active while it runs
    assert sim.phase == "running", sim
    w.clock.advance(swarm_nodes.COORDINATOR_LAPSE_S + swarm_nodes.ACTIVE_GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    assert swarm_job(w)["state"] == "RUNNING" and w.sched.calls("qdel") == []
    assert _ledger().swarm(sid)["state"] == "open"
    for n in w.exchange.nodes.values():
        n.act("reset", {})


@XF
async def test_at_its_deadline_the_swarm_drains_and_its_job_ends(tmp_path, monkeypatch):
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    w.clock.advance(2 * 3600 + 1)                                              # deadline_hours: the walltime, 2 h
    await swarm_nodes.tick(w.app)
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.exchange.tick()
    assert _settle(lambda: swarm_job(w)["state"] == "CANCELLED")
    await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["state"] == "closed"


@XF
async def test_reconcile_cancels_an_expired_swarms_job_by_its_id_only(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    other = w.sched.add_job(state="RUNNING")
    w.clock.advance(2 * 3600 + 1)                                              # past its deadline, no owner ticking
    w2 = new_server(w)
    await swarm_nodes.reconcile(w2.app)
    assert w.sched.calls("qdel") == [["qdel", out.job.native_id]]
    assert w.sched.job(other)["state"] == "RUNNING"
    _scoped(w2.login.commands)


@XF
async def test_reconcile_adopts_a_live_swarm_and_its_renewals_resume(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    w.exchange.dead.add(w.exchange.by_node(3).id)                              # one counterpart silent: bounded
    w.clock.advance(3 * swarm_nodes.RENEW_S + 1)                               # the first owner's heartbeat goes stale
    w2 = new_server(w)
    t0 = time.monotonic()
    await swarm_nodes.reconcile(w2.app)
    assert time.monotonic() - t0 < 4 * swarm_nodes.CALL_TIMEOUT_S
    s = _ledger().swarm(sid)
    assert int(s["owner_pid"]) == w2.app.batch_owner.pid, s                    # adopted under the owner lease
    before = sum(1 for c in w.exchange.calls if c[1] == "renew")
    w.clock.advance(swarm_nodes.RENEW_S)
    await swarm_nodes.tick(w2.app)
    assert sum(1 for c in w.exchange.calls if c[1] == "renew") > before
    assert w.sched.calls("qdel") == []


@XF
async def test_roles_are_read_from_the_ledger_in_another_process(tmp_path, monkeypatch):
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id
    w2 = new_server(w)                                                        # nothing of the swarm in its memory
    assert w2.app.swarms == {}
    worker = await _as(w2.app, W1, "submit_job", command="echo hi", walltime="00:10:00", partition="capacity",
                       confirm_spend=True, envelope={"deadline_hours": 1, "cap": 10})
    assert worker.phase == "refused" and worker.reason == "swarm_worker", worker   # its _meta root is the swarm's
    coord = await _assign(w2, sid, "w1")
    assert coord.phase == "assigned", coord                                    # the coordinator, by its id
    outsider = await _as(w2.app, None, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    assert getattr(outsider, "reason", None) not in ("swarm_worker", "swarm_open"), outsider   # not a member


@XF
async def test_the_token_file_is_rewritten_well_within_its_48_hours(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _running(w, g, monkeypatch)
    assert swarm_nodes.ROTATE_S < 48 * 3600                                   # A7: the token lives 48 h
    monkeypatch.setattr(swarm_nodes, "ROTATE_S", 600.0)                       # (inside the swarm's other clocks)
    new = w.exchange.rotate()
    w.clock.advance(601)
    await swarm_nodes.tick(w.app)
    cred = counterpart_dir(w) / "credential"
    assert cred.read_text().strip() == new and cred.stat().st_mode & 0o777 == 0o600
    assert not any(new in c for c in w.login.commands)
    assert [f[0] for f in w.login.functions] == ["write_secret", "write_secret"]


# ================================================================================================================
# 8. Ending: release, abort, drain, the stop's question; the account
# ================================================================================================================

@XF
async def test_a_released_node_is_free_still_billed_and_named(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    h = (await _assign(w, sid, "w1", node=1)).handle
    rel = await _as(w.app, W1, "cancel", id=h)                                 # the holder gives it back (drain)
    assert rel.status == "down", rel
    assert rel.blocks_left and rel.blocks_left[0].job_id == out.job.native_id
    assert "free" in (rel.notice or "") and "billed" in (rel.notice or "")
    st = await _as(w.app, COORD, "status", id=sid)
    node1 = next(n for n in st.swarm.nodes if n.node == 1)
    assert node1.state == "free" and node1.worker is None and node1.handle is None
    assert swarm_job(w)["state"] == "RUNNING"


@XF
async def test_a_worker_releases_only_its_own_node_and_never_ends_the_swarm(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h1 = (await _assign(w, sid, "w1")).handle
    await _on(w, W1, h1, "echo bind")
    h2 = (await _assign(w, sid, "w2")).handle
    await _on(w, W2, h2, "echo bind")
    assert (await _as(w.app, W2, "cancel", id=h1)).status == "refused"
    assert (await _as(w.app, W1, "cancel", id=sid)).status == "refused"
    assert (await _as(w.app, COORD, "cancel", id=h2)).status == "down"        # the coordinator may release any


@XF
async def test_abort_cancels_the_swarms_job_only_and_says_down_once_it_is_gone(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    theirs = w.sched.add_job(state="RUNNING")
    first = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert first.status in ("draining", "down"), first
    assert w.sched.calls("qdel") == [["qdel", out.job.native_id]]
    final = first if first.status == "down" else await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert final.status == "down", final
    assert w.sched.job(theirs)["state"] == "RUNNING"
    assert _ledger().swarm(sid)["state"] == "closed"
    late = await _on(w, W1, h, "echo late")
    assert late.phase == "refused" and late.reason in ("swarm_closed", "node_released"), late


@XF
async def test_drain_checkpoints_every_command_admits_nothing_then_ends_the_job(tmp_path, monkeypatch):
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    m = tmp_path / "ckpt"
    await _on(w, W1, h, f"trap 'echo TERM >> {m}; exit 0' TERM; while :; do sleep 0.1; done")
    first = await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert first.status == "draining", first
    assert _settle(lambda: m.exists() and "TERM" in m.read_text())           # the checkpoint reached the command
    assert (await _assign(w, sid, "w2")).phase == "refused"                    # nothing more is admitted
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    assert _settle(lambda: swarm_job(w)["state"] == "CANCELLED")
    final = await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert final.status == "down", final


@XF
async def test_a_stop_asks_first_names_the_swarm_and_changes_nothing(tmp_path, monkeypatch):
    from hpc_bridge import server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    ask = await server._stop_endpoint(w.app)
    assert ask.status == "needs_confirmation", ask
    assert [s.swarm_id for s in ask.swarms] == [sid] and not any(j.job_id == out.job.job_id for j in ask.jobs)
    assert 'swarms="cancel"' in (ask.notice or "") and 'swarms="keep"' in (ask.notice or "")
    assert w.sched.calls("qdel") == [] and _ledger().swarm(sid)["state"] == "open"
    keep = await server._stop_endpoint(w.app, swarms="keep")
    assert keep.status == "draining" and sid in (keep.notice or ""), keep      # never down while it can bill
    assert w.sched.calls("qdel") == []
    stop = await server._stop_endpoint(w.app, swarms="cancel")
    assert stop.status in ("down", "draining") and w.sched.calls("qdel") == [["qdel", out.job.native_id]], stop


@XF
async def test_teardown_asks_too_and_says_keep_leaves_only_the_dead_man_switch(tmp_path, monkeypatch):
    from hpc_bridge import server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    ask = await server._teardown_endpoint(w.app)
    assert ask.status == "needs_confirmation" and [s.swarm_id for s in ask.swarms] == [sid], ask
    assert 'swarms="keep"' in (ask.notice or "") and "dead-man" in (ask.notice or "")   # keep: no lifecycle channel
    assert w.sched.calls("qdel") == [] and _ledger().swarm(sid)["state"] == "open"


@XF
async def test_every_billed_node_hour_is_busy_held_or_free_per_node_and_per_worker(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h1 = (await _assign(w, sid, "w1", node=0)).handle
    h2 = (await _assign(w, sid, "w2", node=1)).handle
    await _on(w, W2, h2, "echo idle")
    assert (await _on(w, W1, h1, "sleep 600")).phase == "running"
    w.clock.advance(1800)
    await swarm_nodes.tick(w.app)
    await _as(w.app, COORD, "cancel", id=h2, mode="abort")                     # w2's node back to the pool
    w.clock.advance(1800)
    await swarm_nodes.tick(w.app)
    st = (await _as(w.app, COORD, "status", id=sid)).swarm
    by = {n.node: n for n in st.nodes}
    assert by[0].busy_node_hours == pytest.approx(1.0, abs=0.02)
    assert by[1].held_node_hours == pytest.approx(0.5, abs=0.02) and by[1].free_node_hours == pytest.approx(0.5,
                                                                                                          abs=0.02)
    assert by[2].free_node_hours == pytest.approx(1.0, abs=0.02)
    total = sum(n.busy_node_hours + n.held_node_hours + n.free_node_hours for n in st.nodes)
    assert st.billed_node_hours == pytest.approx(4.0, abs=0.05) and total == pytest.approx(st.billed_node_hours,
                                                                                            abs=0.05)
    workers = {x.worker: x for x in st.workers}
    assert workers["w1"].busy_node_hours == pytest.approx(1.0, abs=0.02)
    assert workers["w2"].held_node_hours == pytest.approx(0.5, abs=0.02)
    for n in w.exchange.nodes.values():
        n.act("reset", {})


@XF
async def test_a_worker_sees_only_its_own_node(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h1 = (await _assign(w, sid, "w1")).handle
    await _on(w, W1, h1, "echo bind")
    await _assign(w, sid, "w2")
    mine = await _as(w.app, W1, "status", id=sid)
    assert [n.handle for n in mine.swarm.nodes] == [h1], mine.swarm.nodes
    by_handle = await _as(w.app, W1, "status", id=h1)
    assert [n.node for n in by_handle.swarm.nodes] == [0]


@XF
async def test_the_swarms_envelope_holds_the_jobs_worst_case_while_it_can_bill(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    led = _ledger()
    eid = led.swarm(out.swarm.swarm_id)["envelope_id"]
    st = await _as(w.app, COORD, "status", id=eid)
    assert st.kind == "envelope", st
    held = st.envelope.spent + st.envelope.committed
    assert held >= out.job.worst_case - 1e-6, st.envelope


# ================================================================================================================
# 9. Phase 2's leftovers: the coordinator's other spend while a swarm is open
# ================================================================================================================

_SPEND = [
    ("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True}),
    ("submit_job", {"command": "echo hi", "walltime": "00:10:00", "partition": "capacity", "confirm_spend": True,
                    "envelope": {"deadline_hours": 1, "cap": 100}}),
    ("run_batch", {"command": "echo {n}", "rows": [{"n": 1}], "task_walltime_s": 60, "confirm_spend": True}),
    ("open_campaign", {"pool": {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300,
                                "partition": "capacity", "whole_node": True},
                       "envelope": {"deadline_hours": 1, "cap": 100}, "confirm_spend": True}),
    ("export_handoff", {"user_endpoint_config": {"partition": "capacity"}, "confirm_spend": True}),
    ("run_shell", {"command": "qsub job.sh", "shape": "login", "confirm_spend": True}),
]


@XF
@pytest.mark.parametrize("tool,args", _SPEND, ids=[t for t, _ in _SPEND])
async def test_while_its_swarm_is_open_the_coordinators_relayed_yes_starts_nothing_else(tmp_path, monkeypatch, tool,
                                                                                       args):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    sent, jobs = len(w.login.commands), len(_rows("job"))
    got = await _as(w.app, COORD, tool, **args)
    phase = getattr(got, "phase", None) or getattr(got, "status", None)
    assert phase == "refused" and got.reason == "swarm_open", got
    assert out.swarm.swarm_id in (got.notice or "") and "cancel" in (got.notice or "")
    assert w.compute == [] and len(_rows("job")) == jobs and len(_qsubs(w)) == 1
    assert len(w.login.commands) == sent

