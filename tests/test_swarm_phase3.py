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
first (`swarms=`). One agent's path through hpc-bridge is unchanged: none of this exists until a swarm is opened, and a
client that names no agents (one agent) cannot open one.

Written failing first (stage A): strict xfails, plus guards that are green now and stay green. The world is
tests/swarm_world.py: a fake PBS under real bash for the login shape, a fake exchange hosting REAL counterparts
(`hpc_bridge.counterpart.Node`) in this process, the job's frozen job.sh run under bash when "PBS" starts it, its ssh
as faithful as Aurora's where a launch line can go wrong.

The surface these tests are written against (the stage-A checkpoint and the user's rulings of 2026-12-02 fix it):

- MCP tool 20, `assign_node(swarm_id, worker)` → `models.NodeResult` {phase: assigned | refused, reason, swarm_id,
  handle ("hnd-" + 12 hex), node: SwarmNode, notice}. Coordinator only; any free node (a shared job's nodes are
  interchangeable). `worker`: the worker's name as the coordinator knows it (a label); the handle binds to the first
  named agent (`_meta`) that uses it, and the per-agent max is enforced on that agent at bind time, in the same
  transaction. refused reasons: swarm_worker | unknown_swarm | closed | per_agent_max (the answer carries the
  worker's current handle) | swarm_full (no node can be given now: the notice says which are held, draining or lost,
  and what to do — give one back, wait for a drain, or ask for a bigger swarm).
- `SwarmNode` {node, host, state: starting | free | assigned | draining | lost | ended, worker, handle,
  busy_node_hours, held_node_hours, free_node_hours, starting_node_hours, lost_node_hours}: every billed node-hour of
  the job (from the scheduler's start time, `stime`) is in exactly one bucket.
- `run_shell(…, node=None)`: node="hnd-…" runs the command on that node through its counterpart, in `session_id`'s
  shell there (cwd and env persist), never as a Globus Compute task; with node, shape="login" or confirm_spend=True
  is refused (invalid), as is any shape but the default. phase complete | running (task_id "<handle>.<n>", polled
  with poll_task) | cold_start (the job is not running yet: nothing sent) | failed (the counterpart did not answer
  within `swarm_sched.CALL_TIMEOUT_S`) | refused (reason node_released, not_your_node, per_agent_max, swarm_closed,
  node_submit — a qsub/sbatch in a node command —, unknown_node, invalid). A command is sent with a request id (a
  random id, never made from the command's text) kept in the ledger, and it is PENDING until its outcome has been
  returned to the agent once: the same command on the same handle and session while it is pending (a retry after a
  lost answer, a duplicated turn) is the same request — the counterpart runs it once; once its outcome was returned,
  the same command again is a new request and runs again.
- `cancel("hnd-…", mode)`: release (coordinator or the holder; exactly a handle — a task id "hnd-….n" is refused):
  drain = TERM the node's commands (and what they detached), `counterpart.GRACE_S`, then kill; abort = kill now.
  status down once nothing of the worker runs there; `blocks_left` names the swarm's job (free, still billed). The
  handle retires: a later call with it is refused (node_released).
- `cancel("swm-…", mode)`: coordinator only. abort = `qdel <the swarm's job id>` over the login shape now; drain =
  admit nothing more, TERM every node's commands, the grace, then the lead counterpart exits (the job ends). The swarm
  is `closing` until the scheduler lists its job no more, then `closed`; every handle retires.
- ONE function ends a swarm's job, `swarm_sched.end_job(app, swarm_id, why)`, and every close path goes through it:
  cancel("swm-…"), the user's `hpc-bridge close` (`confirm.close(swarm_id, say=…, run_login=…)`: it prints the
  `qdel <id>` it ran over the swarm's endpoint's login shape; when that cannot run — the endpoint offline — the swarm
  stays `closing` and it prints the `qdel <id>` for the user to run and the dead-man bound), a confirmation that no
  longer verifies, the in-process deadline (`swarm._held`), and the ledger's sweep of lapsed swarms (`ask_swarm`),
  its tick, a stop.
- `status("swm-…")` → BatchStatus kind "swarm", `swarm: SwarmStatus` {swarm_id, state, job: JobInfo, nodes:
  [SwarmNode], workers: [SwarmWorker {worker, nodes, busy_node_hours, held_node_hours}], billed_node_hours,
  dead_man_minutes}, `envelope`. A worker sees only its own node.
- `stop_endpoint(…, swarms=None|"cancel"|"keep")`, `teardown_endpoint(…, swarms=…)`: a swarm whose job can bill
  makes a stop ask first, naming it (`EndpointStatus.swarms`), changing nothing. Its job is named under `swarms`,
  never `jobs`.
- open_swarm gains ONE optional argument, `dead_man_minutes` (60; 15 to 24 × 60: a swarm can outlive a laptop asleep
  overnight), shown in the terms (D19). It is refused at ASK time — nothing recorded, no sign-in — for a client that
  names no agent (no `_meta`: it could never use a node), and when HPC_BRIDGE_ENVELOPE_MAX cannot hold its cap. (The
  unbuilt separate mode, `job_per_agent`, was refused here until the code review's slice 7 removed it.) Collecting the user's confirmation of a swarm lays down
  the counterpart over the login shape (`~/.hpc-bridge/counterpart/`: counterpart.py — the shipped file —,
  counterpart.json {exchange, proxy}, a Python recorded for the nodes, the exchange token in `credential`, 0600 in
  a 0700 dir, written by a function task, never in a shell's text), opens the swarm's envelope (cap = the terms' cap, checked against the ceiling again; jobs listed before
  the open are the user's, never counted), claims the submit (job_id 'submitting', in one BEGIN IMMEDIATE), reserves
  the job's whole worst case (a `job` row, source "swarm": nodes × max(walltime, the queue's minimum) × rate), writes
  the frozen job.sh (its directives are the confirmed `request`'s, plus the facility's scheduler_options; the
  counterparts' argv carries the swarm, the job, the dead-man time and the swarm's deadline) and qsubs it
  ONCE: answer phase open with `job`. A refused qsub closes the swarm (reason submit_failed). A qsub with no receipt,
  or a claim whose holder died (its pid gone, its heartbeat stale), is settled by looking the job up by its FULL name
  (`qselect -N hpcb-swm-…`, never a listing's truncated name): found, it is recorded; not found, the swarm closes
  (submit_failed); a lookup that fails (rc ≠ 0) finds nothing either way: the swarm stays `closing`. A coordinator may
  open a second swarm while one is open: it is another out-of-band confirmation, a re-ask beyond the first budget. The PBS request is `qsub -l select=N -l place=scatter:excl -l walltime=… -r n -q … -A …`.
- `hpc_bridge.counterpart` (a standalone file shipped to the facility; the stdlib only at import, academy only in
  main()): `Node(*, swarm_id, job_id, node, dir, dead_man_s, deadline, native, scheduler="pbs", lead=False,
  host="", proxy=None, clock=time.time, grace_s=GRACE_S)` with `.id`, `.node`,
  `.host`, `.lead`, `.native`, `.dead_man_s`, `.deadline`, `.winding`, `.stopped` (True once it should exit: its
  dead-man switch ran, its deadline passed, or — the lead — end()), `.act(action, args) -> dict` (JSON in, JSON out;
  args not a dict, or an unknown action: {refused}): status → {node, host, lead, lease_left_s, running (commands,
  and processes they detached), sessions {sid: {running: [tickets]}}} | run{session, command, request} → {ticket} (the
  same request again: the same ticket, run once) | poll{ticket, wait_s} → {state running | exited | killed, rc, tail,
  truncated, running (the node's count)} | signal{session?, sig} | reset{session?} (no session: every one; kills each
  command's process group and whatever it detached under the session — nohup, setsid —, clears) → {killed} | renew{}
  (the caller's times never read) → {lease_until, running} | end{} (the lead: it exits, so job.sh does and the job
  ends — no PBS command on a compute node; another counterpart: refused) → {ending}; `.tick(now=None)`,
  `.announce()` (its id written to the job's counterparts/node<i>.json). It pushes nothing (the code review's slice 7
  dropped its events): hpc-bridge hears it only in its answers. Every command runs
  with the environment marker HPCB_SWARM_WORK (its counterpart and session); what reset kills is the command's
  process group and the processes carrying its marker (found through /proc, on Linux) — never a kill by uid. At the
  swarm's deadline a running counterpart does as its dead-man switch does (D15): TERM, the grace, kill, then stops;
  one started past the deadline stops at once (the lead too: the job ends). The proxy is for its own traffic: it never ADDS it to a
  command's environment (a user's own proxy, already in the login environment, is left alone). `parse_args(argv)`,
  `read_credential(path)`, `write_secret(rel, text)` (0700 dir, 0600 file, never returns the text),
  GRACE_S = 120, TAIL_CHARS, WORK_MARKER = "HPCB_SWARM_WORK".
- `hpc_bridge.swarm_sched` (the job on the scheduler) and `hpc_bridge.swarm_nodes` (the nodes; the tick), the core:
  `LAUNCHERS` (hpc_bridge.node_job's; O3, settled live on Aurora 2026-12-02: "ssh" — the
  job's head node starts each other host's counterpart with `ssh -n -o BatchMode=yes -o
  StrictHostKeyChecking=accept-new <host> 'nohup … >/dev/null 2>&1 &'`, after which the agent's own `mpiexec` worked;
  PBS's default. "srun": Slurm's default. Never `mpiexec`: a nested one put both inner runs on the first node.
  `pbsdsh` has no `-u` there: not used), chosen by the facility's `swarm_launch`, else the scheduler's default;
  its `launch_line(how)`; `end_job(app, swarm_id, why)`, `async tick(app)` (any process's: the owner's renewals,
  accounting, the coordinator-gone rule, the deadline; a
  process that is not the owner takes over when the owner's pid is gone — under another host name, or with the
  submit still on its way, once the owner's heartbeat is stale (3 × RENEW_S) as well),
  `async reconcile(app)`, `_now()`, RENEW_S, CALL_TIMEOUT_S, COORDINATOR_LAPSE_S, ACTIVE_GRACE_S, ROTATE_S,
  NODE_WAIT_S. `app.exchange`: the exchange (hpc_bridge.exchange.Exchange: url, token(), call(…, timeout=)).
- The ledger: `swarm` gains job_id ('submitting' while claimed: the claim is the owner's, with its pid and
  heartbeat), envelope_id, heartbeat (the owner's, by `swarm_sched._now()`), coordinator_call; state requested | open | closing | closed; tables `swarm_node` and
  `swarm_handle` (with the request ids of the commands in flight).
- While a swarm is open its coordinator's OTHER billed paths are refused (reason swarm_open): the swarm's budget is
  the one the user confirmed, and a relayed yes proves nothing (the user's ruling). Free login-shape commands run.
  Roles are read from the ledger in any process: an agent whose `_meta` root is an open swarm's, or bound to one of
  its handles, is its member; phase 2's rule holds too (in the process that opened it, every other agent is a worker).
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from tests.support import node_home
from tests.support.swarm_rows import job_row, set_node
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

W3 = "conv-worker-0003"
SHARED = {"agents": 4, "walltime": "02:00:00", "queue": "capacity"}   # ONE 4-node job the agents share, 2 h
HND = re.compile(r"^hnd-[0-9a-f]{12}$")
SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"
ENDED = ("COMPLETED", "CANCELLED", "FAILED")

# the tools of phase 2 and what each REQUIRES (less the endpoint handoff's, deleted in consolidation Stage 3): phase 3
# adds one tool and no requirement to any
REQUIRED_PHASE2 = {"authenticate": [], "complete_login": ["code"], "complete_preauth": ["code"], "list_facilities": [],
                   "connect_facility": ["facility"], "ensure_endpoint_up": [], "stop_endpoint": [],
                   "teardown_endpoint": [], "login_shell": ["command"], "run_shell": ["command"],
                   "poll_task": ["task_id"], "reset_session": [], "run_batch": [], "submit_job": [], "status": [],
                   "cancel": ["id"], "open_campaign": [], "open_swarm": []}


# ---- calls, as a client sends them ------------------------------------------------------------------------------------

async def _as(app, caller: str | None, tool: str, **args):
    """One tool call through FastMCP's own tool manager, from `caller` (its `_meta`: the agent and the swarm's root),
    else with no `_meta` (a one-agent client)."""
    from hpc_bridge import server

    return await server.mcp._tool_manager.call_tool(tool, args, context=_Ctx(app, _meta(caller) if caller else None))


async def _as_agent(app, agent, tool: str, **args):
    """…from an agent of a conversation of its own, not the swarm's."""
    from hpc_bridge import server

    return await server.mcp._tool_manager.call_tool(tool, args, context=_Ctx(app, _meta(agent.id, agent.root)))


def _clocked(w, monkeypatch) -> None:
    """The core reads the world's clock (the counterparts already do); its waits are short for the tests. `_now` and
    CALL_TIMEOUT_S are swarm_sched's, and swarm_nodes imports them: each is patched in both."""
    from hpc_bridge import swarm_nodes, swarm_sched

    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "_now", w.clock)
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 0.5)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 1.0)


def _node_env(w, monkeypatch) -> None:
    """A counterpart's own commands run with the facility's commands on PATH, as on a node."""
    for k, v in w.sched.env().items():
        monkeypatch.setenv(k, v)


async def _ask(w, caller: str | None = COORD, **over):
    return await _as(w.app, caller, "open_swarm", **{**SHARED, **over})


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
    out = await _open(w, g, **over)
    w.exchange.start(w, hosts=HOSTS[: out.terms.nodes_per_job])
    await swarm_nodes.tick(w.app)
    return out


async def _assign(w, sid: str, worker: str, *, by: str = COORD):
    return await _as(w.app, by, "assign_node", swarm_id=sid, worker=worker)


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


def _settle(pred, s: float = 5.0) -> bool:
    end = time.time() + s
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


def _job_ended(w) -> bool:
    return swarm_job(w)["state"] in ENDED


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
# 1. The surface: one new tool, one argument on run_shell and on open_swarm, `swarms` on the stops
# ================================================================================================================

def test_assign_node_is_the_one_new_tool_with_two_flat_arguments():
    tools = _tools()
    # none a swarm tool: report_issue, the bug report (2026-12-15); node_telemetry, how nodes are used, and wait_for,
    # one wait for several ids (2026-12-26); transfer_file, one small file to or from a facility (2026-12-28)
    later = {"assign_node", "report_issue", "node_telemetry", "wait_for", "transfer_file"}
    assert set(tools) == set(REQUIRED_PHASE2) | later, sorted(set(tools) ^ (set(REQUIRED_PHASE2) | later))
    schema = tools["assign_node"].inputSchema
    assert set(schema["properties"]) == {"swarm_id", "worker"}               # any free node: no `node` argument
    assert sorted(schema.get("required", [])) == ["swarm_id", "worker"]
    for name, p in schema["properties"].items():
        kinds = {p.get("type")} if "type" in p else {x.get("type") for x in p.get("anyOf", [])}
        assert kinds <= {"string", "null"}, (name, p)
    doc = tools["assign_node"].description or ""
    first = doc.split("\n\n", 1)[0]
    assert "node" in first and "worker" in first and "hnd-" in doc
    assert len(doc.split()) <= 150


def test_run_shell_gains_node_open_swarm_dead_man_minutes_and_the_stops_swarms_nothing_else():
    tools = _tools()
    for name, required in REQUIRED_PHASE2.items():
        assert sorted(tools[name].inputSchema.get("required", [])) == sorted(required), name
    rs = tools["run_shell"].inputSchema["properties"]
    assert set(rs) == {"command", "session_id", "shape", "confirm_spend", "node", "facility", "wait_s"}
    assert rs["wait_s"].get("default") is None
    assert rs["node"].get("default") is None and rs["session_id"]["default"] == "default"
    assert rs["shape"]["default"] == "compute"                                 # the one-agent default, unchanged
    for stop in ("stop_endpoint", "teardown_endpoint"):
        p = tools[stop].inputSchema["properties"]["swarms"]
        assert p.get("default") is None
        assert {"cancel", "keep"} <= set(json.dumps(p).replace('"', " ").split())
    osw = tools["open_swarm"].inputSchema["properties"]
    assert set(osw) == {"agents", "walltime", "nodes_per_agent", "queue", "account", "cap",
                        "deadline_hours", "dead_man_minutes", "swarm_id", "facility",   # no mode of submitting:
                        "max_nodes", "max_jobs", "slices_per_node", "gpus_per_slice", "add_nodes", "delegate", "lead"}
    assert osw["dead_man_minutes"].get("default") == 60
    assert set(tools["status"].inputSchema["properties"]) == {"id", "detail", "offset", "limit", "wait_s",
                                                              "facility", "active_only"}
    assert "node" in (tools["run_shell"].description or "") and "hnd-" in (tools["run_shell"].description or "")


async def test_the_terms_show_the_dead_man_time_and_the_pbs_line_asks_whole_scattered_nodes(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    t = (await _ask(w)).terms
    assert t.dead_man_minutes == 60                                           # D19: the default, shown in the terms
    assert t.request == "qsub -l select=4 -l place=scatter:excl -l walltime=02:00:00 -r n -q capacity", t.request


async def test_a_dead_man_time_can_be_set_to_outlast_a_night_and_is_bounded(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    night = await _ask(w, dead_man_minutes=720, walltime="24:00:00")          # a laptop asleep overnight
    assert night.phase == "needs_confirmation" and night.terms.dead_man_minutes == 720, night
    for bad in (14, 24 * 60 + 1, 0):
        got = await _ask(w, dead_man_minutes=bad, agents=2)
        assert got.phase == "refused" and got.reason == "invalid" and "dead_man_minutes" in (got.notice or ""), got
    assert len(_rows("swarm")) == 1
    assert _user_confirms(g, night.swarm.swarm_id).ok
    await _as(w.app, COORD, "open_swarm", swarm_id=night.swarm.swarm_id)
    assert "--dead-man-s 43200" in Path(swarm_job(w)["script_path"]).read_text()


async def test_a_client_that_names_no_agent_cannot_ask_for_a_swarm(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    got = await _ask(w, caller=None)                                           # no _meta, no stamp: one agent
    assert got.phase == "refused" and got.reason == "one_agent", got
    assert _rows("swarm") == [] and g.sign_ins == []
    assert "ensure_endpoint_up" in (got.notice or "") or "submit_job" in (got.notice or "")


async def test_the_ceiling_on_open_envelopes_bounds_a_swarm_at_ask_and_again_at_collect(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Owner

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "5")                        # the worst case is 8
    low = await _ask(w)
    assert low.phase == "refused" and low.reason == "envelope_ceiling", low
    assert _rows("swarm") == [] and g.sign_ins == []
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "10")
    ask = await _ask(w)
    assert ask.phase == "needs_confirmation", ask
    assert _user_confirms(g, ask.swarm.swarm_id).ok
    _ledger().add_envelope("env-0000000000aa", facility="aurora-small", account=None, unit="billing units", cap=5.0,
                           deadline=time.time() + 3600, approved_by="another-session", owner=Owner.here())
    out = await _as(w.app, COORD, "open_swarm", swarm_id=ask.swarm.swarm_id)   # 5 + 8 > 10 now
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert _qsubs(w) == []


# ================================================================================================================
# 2. The counterpart (hpc_bridge.counterpart): the shipped file's core, on this machine's bash
# ================================================================================================================

def _node(tmp_path, *, clock=None, lead=False, dead_man_s=3600.0, deadline=None, native="1001.pbsserver", node=1,
          **kw):
    from hpc_bridge import counterpart

    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    clock = clock or time.time
    return counterpart.Node(swarm_id="swm-0123456789ab", job_id="job-0123456789ab", node=node, dir=str(d),
                            dead_man_s=dead_man_s, deadline=deadline if deadline is not None else clock() + 86400,
                            native=native, scheduler="pbs", lead=lead, host=f"h{node}", clock=clock, **kw)


def _wound_down(w) -> list:
    """The counterparts that began winding down (their dead-man time or the deadline: TERM sent) or stopped."""
    return [n for n in w.exchange.nodes.values() if n.winding is not None or n.stopped]


def _run(n, session: str, command: str, request: str | None = None) -> str:
    args = {"session": session, "command": command}
    if request is not None:
        args["request"] = request
    got = n.act("run", args)
    assert "ticket" in got, got
    return got["ticket"]


def _wait_exit(n, ticket: str, s: float = 10.0) -> dict:
    return n.act("poll", {"ticket": ticket, "wait_s": s})


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def test_the_counterpart_is_a_standalone_file_that_imports_nothing_but_the_standard_library():
    """The ratchet: whatever a node's Python 3.10 has is all that the file may import, at its top or in a function, and
    by no other way (an import by name)."""
    path = SRC / "counterpart.py"
    tree = ast.parse(path.read_text())
    froms = [n for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
    assert all(n.level == 0 for n in froms)
    every = {(n.module or "").split(".")[0] for n in froms}
    every |= {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    assert every <= set(sys.stdlib_module_names) | {"__future__"}, every - set(sys.stdlib_module_names)
    assert not every & {"importlib", "runpy", "pkgutil", "tomllib"}      # (tomllib: 3.11's)
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Name) and n.id == "__import__"]
    # The one scheduler command in the file is the cancel of the caller's own job, built in cancel_command and nowhere
    # else: every string in the code naming qdel or scancel (docstrings aside: words, never run) lies in that one
    # function. Two callers: the steward role's end() (Stewards.md §2), and the backstop of a node that stopped for
    # idleness, which only its clock sets (keep_time). No other code of the swarm role reaches either.
    scopes = (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
    docs = {n.body[0].value for n in ast.walk(tree) if isinstance(n, (ast.Module, *scopes)) and n.body
            and isinstance(n.body[0], ast.Expr) and isinstance(n.body[0].value, ast.Constant)}
    parent = {child: n for n in ast.walk(tree) for child in ast.iter_child_nodes(n)}

    def where(node: ast.AST) -> str:
        names = []
        while node in parent:
            node = parent[node]
            if isinstance(node, scopes):
                names.append(node.name)
        return ".".join(reversed(names))

    named = [where(n) for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)
             and n not in docs and re.search(r"\b(qdel|scancel)\b", n.value)]
    assert named == ["cancel_command"] * 2, named                       # "scancel" and "qdel": there, and only there
    callers = {fn: sorted(where(c) for c in ast.walk(tree) if isinstance(c, ast.Name) and c.id == fn)
               for fn in ("cancel_command", "cancel_if_left")}
    assert callers == {"cancel_command": ["Steward.end_command", "cancel_if_left"], "cancel_if_left": ["keep_time"]}
    swarm = [n for n in tree.body if isinstance(n, scopes) and n.name in ("Node", "parse_args", "swarm_agent",
                                                                          "run_swarm")]
    assert len(swarm) == 4
    for n in swarm:
        used = {getattr(c, "attr", getattr(c, "id", None)) for c in ast.walk(n) if isinstance(c, (ast.Attribute,
                                                                                                ast.Name))}
        reached = used & {"Steward", "end_command", "_cancel", "cancel_command", "cancel_if_left"}
        assert not reached, (n.name, reached)


def test_every_action_is_json_in_and_json_out(tmp_path):
    n = _node(tmp_path)
    for action, args in (("status", {}), ("run", {"session": "a", "command": "echo x", "request": "r1"}),
                         ("renew", {}), ("signal", {"session": "a", "sig": "TERM"}), ("reset", {"session": "a"}),
                         ("nope", {}), ("run", {"session": "a"})):
        got = n.act(action, args)
        assert isinstance(got, dict) and json.loads(json.dumps(got)) == got, (action, got)
    assert "refused" in n.act("nope", {}) and "refused" in n.act("run", {"session": "a"})
    assert "refused" in n.act("run", ["not", "a", "dict"])


def test_the_same_request_runs_once(tmp_path):
    n = _node(tmp_path)
    m = tmp_path / "ran"
    t1 = _run(n, "a", f"echo once >> {m}", request="req-1")
    t2 = _run(n, "a", f"echo once >> {m}", request="req-1")                  # a retry after a lost answer
    assert t1 == t2
    _wait_exit(n, t1)
    assert m.read_text().count("once") == 1
    t3 = _run(n, "a", f"echo once >> {m}", request="req-2")                  # a new request: runs again
    assert t3 != t1 and _wait_exit(n, t3)["rc"] == 0 and m.read_text().count("once") == 2
    assert _wait_exit(n, t1)["request"] == "req-1"                            # the core settles a request by it


def test_a_session_keeps_its_cwd_and_env_and_two_sessions_are_apart(tmp_path):
    n = _node(tmp_path)
    here = tmp_path / "work"
    here.mkdir()
    assert _wait_exit(n, _run(n, "a", f"cd {here} && export HPCB_X=kept"))["rc"] == 0
    got = _wait_exit(n, _run(n, "a", "pwd; echo X=${HPCB_X:-none}"))
    assert got["state"] == "exited" and str(here) in got["tail"] and "X=kept" in got["tail"], got
    other = _wait_exit(n, _run(n, "b", "pwd; echo X=${HPCB_X:-none}"))
    assert str(here) not in other["tail"] and "X=none" in other["tail"], other


def test_every_command_of_a_node_is_told_its_nodes_metrics_file_and_a_session_never_keeps_it(tmp_path):
    """HPCB_METRICS_FILE is the file its node's samples read (`metrics_at`), in a directory of the job made as the node
    starts; every session of the node has the same one, and a session's env keeps neither, whatever a command sets."""
    from hpc_bridge import counterpart

    n = _node(tmp_path, node=1)
    n.announce()
    mdir = tmp_path / "job" / "metrics"
    assert n.metrics_at == (str(mdir), "node1.json") and mdir.stat().st_mode & 0o777 == 0o700
    show = 'echo "$HPCB_METRICS_DIR $HPCB_METRICS_FILE ${KEPT:-none}"'
    got = _wait_exit(n, _run(n, "a", f"{show}; echo '{{\"loss\": -0.25}}' > \"$HPCB_METRICS_FILE\"; export KEPT=1 "
                                     "HPCB_METRICS_FILE=/mine HPCB_SERVICES_DIR=/mine HPCB_FABRIC_HOST=mine"))
    assert got["rc"] == 0 and got["tail"] == f"{mdir} {mdir}/node1.json none\n", got
    assert counterpart.read_metrics(*n.metrics_at)["custom"] == {"loss": -0.25}
    kept = {ln.split("=")[0] for ln in (tmp_path / "job" / "node1" / "a" / "env").read_text().splitlines()}
    assert "export KEPT" in kept and not {n for n in kept if n.startswith(("export HPCB_METRICS_", "export HPCB_SERVICES_",
                                                                           "export HPCB_FABRIC_HOST"))}, sorted(kept)
    assert _wait_exit(n, _run(n, "a", show))["tail"] == f"{mdir} {mdir}/node1.json 1\n"
    assert _wait_exit(n, _run(n, "b", show))["tail"] == f"{mdir} {mdir}/node1.json none\n"
    assert _node(tmp_path, node=2).metrics_at == (str(mdir), "node2.json")   # one file a node


def test_every_command_of_a_node_is_told_where_to_name_its_services_and_the_address_they_are_reached_at(
        tmp_path, monkeypatch):
    """As its metrics: one file a node, in a directory of the job. The address is the one other nodes reach THIS node
    by, looked up once with the interface its launch names, which is the program's own word and never a command's."""
    from hpc_bridge import counterpart

    asked: list[str | None] = []
    monkeypatch.setattr(counterpart, "fabric_host", lambda nic, net=None: asked.append(nic) or "10.4.0.9")
    monkeypatch.setattr(counterpart, "_FABRIC", {})
    monkeypatch.setenv("HPCB_COUNTERPART_IFACE", "hsn0")
    n = _node(tmp_path, node=1, interface="hsn0")
    n.announce()
    sdir = tmp_path / "job" / "services"
    assert n.services_at == (str(sdir), "node1.json") and sdir.stat().st_mode & 0o777 == 0o700
    show = 'echo "$HPCB_SERVICES_DIR $HPCB_SERVICES_FILE $HPCB_FABRIC_HOST ${HPCB_COUNTERPART_IFACE-unset}"'
    for session in ("a", "a", "b"):
        assert _wait_exit(n, _run(n, session, show))["tail"] == f"{sdir} {sdir}/node1.json 10.4.0.9 unset\n"
    assert asked == ["hsn0"]


def test_a_command_is_a_ticket_polled_to_its_exit_and_its_tail_is_cut_to_the_end(tmp_path):
    from hpc_bridge import counterpart

    n = _node(tmp_path)
    t = _run(n, "a", "sleep 0.6; echo done; exit 3")
    first = n.act("poll", {"ticket": t, "wait_s": 0})
    assert first["state"] == "running" and first["rc"] is None, first
    got = _wait_exit(n, t)
    assert (got["state"], got["rc"]) == ("exited", 3) and "done" in got["tail"], got
    out = _wait_exit(n, _run(n, "a", "seq 1 200000; echo THE_END"))
    assert out["truncated"] is True and out["tail"].rstrip().endswith("THE_END")
    assert len(out["tail"]) <= counterpart.TAIL_CHARS + 200


def _pid_of(path: Path, s: float = 5.0) -> int:
    assert _settle(lambda: path.exists() and path.read_text().strip().isdigit(), s), path
    return int(path.read_text().strip())


def _decoy() -> subprocess.Popen:
    """A process of the same user that no command of the node started (no marker): a release must never kill it."""
    return subprocess.Popen(["sleep", "300"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True)


def test_a_reset_kills_the_sessions_commands_and_their_background_work_never_by_uid(tmp_path):
    n = _node(tmp_path)
    decoy = _decoy()
    try:
        t = _run(n, "a", f"echo $$ > {tmp_path}/fg; exec sleep 300")
        d = _run(n, "b", f"nohup sleep 300 >/dev/null 2>&1 & echo $! > {tmp_path}/p1; "
                         f"env | grep -c '^HPCB_SWARM_WORK=' > {tmp_path}/marked")
        pids = [_pid_of(tmp_path / f) for f in ("fg", "p1")]
        assert _wait_exit(n, d)["state"] == "exited"                          # its command is done…
        assert (tmp_path / "marked").read_text().strip() == "1"                # every command carries the marker
        st = n.act("status", {})
        assert st["running"] >= 2, st                                         # …its background work still counts (D20)
        got = n.act("reset", {})
        assert got.get("killed", 0) >= 2, got
        assert _settle(lambda: not any(_alive(p) for p in pids)), [p for p in pids if _alive(p)]
        assert decoy.poll() is None                                           # never a kill by uid
        assert n.act("poll", {"ticket": t, "wait_s": 1})["state"] in ("killed", "exited")
        assert n.act("status", {})["running"] == 0                            # the node is free
    finally:
        decoy.kill()


@pytest.mark.skipif(not Path("/proc/self/environ").exists(), reason="the marker is read through /proc: Linux")
def test_a_reset_kills_what_a_command_detached_with_setsid_by_its_marker(tmp_path):
    n = _node(tmp_path)
    decoy = _decoy()                                                          # setsid'd too, but unmarked
    try:
        d = _run(n, "b", f"{sys.executable} -c 'import os, time; os.setsid(); time.sleep(300)' >/dev/null 2>&1 & "
                         f"echo $! > {tmp_path}/p2")
        pid = _pid_of(tmp_path / "p2")
        assert _wait_exit(n, d)["state"] == "exited"
        assert n.act("status", {})["running"] >= 1                            # out of its process group, still its work
        n.act("reset", {"session": "b"})
        assert _settle(lambda: not _alive(pid)) and decoy.poll() is None
    finally:
        decoy.kill()


_STUBBORN = ("trap 'echo TERM >> {m}' TERM; echo $$ > {m}.pid; while :; do sleep 0.1; done")


def _stubborn(n, tmp_path, session="a") -> tuple[str, Path]:
    m = tmp_path / f"marker-{session}"
    t = _run(n, session, _STUBBORN.format(m=m))
    _pid_of(Path(f"{m}.pid"))
    return t, m


def test_the_dead_man_switch_terms_then_kills_frees_the_node_and_stops(tmp_path):
    from hpc_bridge import counterpart
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n = _node(tmp_path, clock=clock, dead_man_s=3600)
    t, m = _stubborn(n, tmp_path)
    clock.advance(3599)
    n.tick()
    assert not m.exists() and n.winding is None
    clock.advance(2)
    n.tick()
    assert _settle(lambda: m.exists() and "TERM" in m.read_text())          # the checkpoint signal first
    assert n.winding is not None and n.winding[0] == "dead_man"
    assert n.act("poll", {"ticket": t, "wait_s": 0})["state"] == "running"   # it ignored TERM: the grace runs
    clock.advance(counterpart.GRACE_S + 1)
    n.tick()
    assert _settle(lambda: n.act("poll", {"ticket": t, "wait_s": 0})["state"] in ("killed", "exited"))
    assert n.stopped and n.act("status", {})["running"] == 0                 # no orphan left on the node


def test_the_lead_counterparts_dead_man_switch_ends_the_job_by_exiting(tmp_path, monkeypatch):
    from hpc_bridge import counterpart
    from tests.fake_sched import FakeSched
    from tests.swarm_world import FakeClock

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    for k, v in sched.env().items():
        monkeypatch.setenv(k, v)
    clock = FakeClock()
    n = _node(tmp_path, clock=clock, lead=True, node=0)
    clock.advance(3601)
    n.tick()
    assert not n.stopped
    clock.advance(counterpart.GRACE_S + 1)
    n.tick()
    assert n.stopped and n.winding is not None and n.winding[0] == "dead_man"
    assert sched.calls("qdel") == [] and sched.calls("qstat") == []          # the job ends because the lead exits


def test_renewals_keep_it_alive_on_its_own_clock(tmp_path):
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n = _node(tmp_path, clock=clock, dead_man_s=3600)
    for _ in range(12):                                     # 3 × T, renewed every 15 minutes
        clock.advance(900)
        got = n.act("renew", {"lease_until": 0, "now": 0})  # the laptop's times are never read
        assert got["lease_until"] == pytest.approx(clock.t + 3600), got
        n.tick()
    assert n.winding is None and not n.stopped
    assert n.act("status", {})["lease_left_s"] == pytest.approx(3600)


def test_end_is_the_lead_exiting_and_only_the_lead_ends_the_job(tmp_path, monkeypatch):
    from tests.fake_sched import FakeSched

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    for k, v in sched.env().items():
        monkeypatch.setenv(k, v)
    other = _node(tmp_path, node=1)
    assert "refused" in other.act("end", {}) and not other.stopped
    lead = _node(tmp_path, node=0, lead=True)
    got = lead.act("end", {"job": "9999.pbsserver"})                          # no id is ever taken from the caller
    assert "ending" in got and lead.stopped, got
    assert sched.calls("qdel") == []


def test_at_the_swarms_deadline_a_running_counterpart_terms_waits_the_grace_then_kills(tmp_path):
    from hpc_bridge import counterpart
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n = _node(tmp_path, clock=clock, lead=True, node=0, deadline=clock.t + 100, dead_man_s=86400)
    t, m = _stubborn(n, tmp_path)
    clock.advance(101)
    n.tick()
    assert _settle(lambda: m.exists() and "TERM" in m.read_text())          # D15: the checkpoint first, never instant
    assert not n.stopped and n.act("poll", {"ticket": t, "wait_s": 0})["state"] == "running"
    clock.advance(counterpart.GRACE_S + 1)
    n.tick()
    assert _settle(lambda: n.act("poll", {"ticket": t, "wait_s": 0})["state"] in ("killed", "exited"))
    assert n.stopped and n.winding is not None and n.winding[0] == "deadline"


def test_a_counterpart_started_past_the_swarms_deadline_stops_at_once(tmp_path):
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    lead = _node(tmp_path, clock=clock, lead=True, node=0, deadline=clock.t - 1)
    lead.announce()
    lead.tick()
    assert lead.started_late and lead.stopped
    other = _node(tmp_path, clock=clock, node=1, deadline=clock.t - 1)
    other.tick()
    assert other.stopped and "refused" in other.act("run", {"session": "a", "command": "echo late", "request": "r"})


def test_the_counterpart_never_adds_its_proxy_to_a_command_and_leaves_the_users_alone(tmp_path, monkeypatch):
    monkeypatch.setenv("https_proxy", "http://user-own.example.invalid:8080")   # the user's own login environment
    monkeypatch.delenv("http_proxy", raising=False)
    monkeypatch.delenv("HTTP_PROXY", raising=False)
    monkeypatch.setenv("HPCB_COUNTERPART_CRED", str(tmp_path / "credential"))
    n = _node(tmp_path, proxy="http://node-proxy.example.invalid:3128")
    env = _wait_exit(n, _run(n, "a", "env | sort"))["tail"]
    assert "node-proxy.example.invalid" not in env, env                       # never added
    assert "https_proxy=http://user-own.example.invalid:8080" in env, env     # an Aurora worker's pip needs its own
    assert "HPCB_COUNTERPART_CRED" not in env and "HOME=" in env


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


def test_its_start_records_its_id_and_status_shows_whats_running(tmp_path):
    n = _node(tmp_path)
    n.announce()                                                              # how hpc-bridge learns its id
    rec = json.loads((tmp_path / "job" / "counterparts" / "node1.json").read_text())
    assert rec == {"node": 1, "host": "h1", "counterpart": n.id, "lead": False, "began": n.began}, rec
    t = _run(n, "sim", "sleep 300")
    st = n.act("status", {})
    assert st["running"] >= 1 and t in st["sessions"]["sim"]["running"], st   # D20: a running command is activity
    n.act("reset", {})


def test_its_start_says_where_its_start_up_time_went(tmp_path):
    """The five times of a steward's `started`, beside what an earlier server reads there. An agent run again after a
    refused credential says the same."""
    from tests.swarm_world import FakeClock

    clock = FakeClock()
    n = _node(tmp_path, clock=clock, t0=clock.t - 9.5, t_proc=clock.t - 1)
    assert n.timings == {"t0": clock.t - 9.5, "t_proc": clock.t - 1, "t_imported": None, "t_registered": None,
                         "t_running": None}
    came_up = clock.t
    for step in ("t_imported", "t_registered"):   # (`_swarm_main`'s: tests/test_exchange_cut.py runs it)
        n.timings[step] = clock.advance(2)
    clock.advance(1)
    first = n.started()
    assert first == {"kind": "started", "swarm": n.swarm_id, "job": n.job_id, "node": 1, "host": "h1",
                     "counterpart": n.id, "lead": False, "seq": 1, "began": came_up,
                     "timings": {"t0": came_up - 9.5, "t_proc": came_up - 1, "t_imported": came_up + 2,
                                 "t_registered": came_up + 4, "t_running": came_up + 5}}
    clock.advance(3600)
    assert n.started() == first == json.loads(json.dumps(first))


def test_parse_args_reads_what_the_job_script_passes():
    from hpc_bridge import counterpart

    argv = ["--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "2", "--dir",
            "/x/jobs/job-0123456789ab", "--dead-man-s", "3600", "--deadline", "1796260000",
            "--native", "1001.pbsserver", "--scheduler", "pbs"]
    assert counterpart.parse_args(argv) == {
        "swarm_id": "swm-0123456789ab", "job_id": "job-0123456789ab", "node": 2, "dir": "/x/jobs/job-0123456789ab",
        "dead_man_s": 3600.0, "deadline": 1796260000.0, "native": "1001.pbsserver", "scheduler": "pbs",
        "lead": False, "mailbox": None, "idle_s": 0.0, "min_life_s": 0.0, "whole_node": True, "lead_only": False,
        "scratch": None, "t0": None}
    assert counterpart.parse_args([*argv, "--lead"])["lead"] is True
    # the swarm's mailbox, for its one "started" message (every build's job.sh passes it)
    box = "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7"
    assert counterpart.parse_args([*argv, "--mailbox", box])["mailbox"] == box
    with pytest.raises(SystemExit):
        counterpart.parse_args([a for a in argv if a != "1001.pbsserver"][:-3] + ["--native"])


# ================================================================================================================
# 3. The launch (O3, behind ONE function) and the frozen job script
# ================================================================================================================

def test_the_launchers_are_one_line_each_and_mpiexec_is_not_one():
    from hpc_bridge import node_job

    assert {"ssh", "srun"} <= set(node_job.LAUNCHERS)
    for how in node_job.LAUNCHERS:
        line = node_job.launch_line(how)
        assert "\n" not in line.strip() and "mpiexec" not in line, (how, line)
    ssh = node_job.launch_line("ssh")       # Aurora, live: one ssh per other host from the head node
    assert "BatchMode=yes" in ssh and "StrictHostKeyChecking=accept-new" in ssh, ssh
    assert "StrictHostKeyChecking=no" not in ssh, ssh                         # never blind trust of a host key
    assert re.search(r"(^|\s)-n(\s|$)", ssh) and "nohup" in ssh and ">/dev/null" in ssh, ssh
    with pytest.raises(ValueError):
        node_job.launch_line("mpiexec")      # a nested mpiexec puts its runs on the first node (Aurora, live)


@pytest.mark.parametrize("launch", [None, "ssh"])
async def test_the_job_starts_one_counterpart_per_node_the_first_the_lead(tmp_path, monkeypatch, launch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, launch=launch)
    _node_env(w, monkeypatch)
    _clocked(w, monkeypatch)
    out = await _open(w, g)
    t0 = time.time()
    nodes = w.exchange.start(w)                                               # the faithful ssh: none left on stdio
    assert time.time() - t0 < 5
    assert sorted(n.node for n in nodes) == [0, 1, 2, 3]
    assert {n.node: n.host for n in nodes} == dict(enumerate(HOSTS))         # node i: the nodefile's i-th host
    assert [n.node for n in nodes if n.lead] == [0]
    calls = (w.home / "launch.calls").read_text().splitlines()
    assert len(calls) == 3 and all(c.startswith("ssh ") for c in calls), calls   # nodes 1..3; node 0 is local
    s = _ledger().swarm(out.swarm.swarm_id)
    for n in nodes:
        assert n.dead_man_s == 3600 and n.native == f"{swarm_job(w)['id']}.pbsserver"
        assert n.swarm_id == s["id"] and n.deadline == pytest.approx(out.swarm.deadline_at, abs=1)


async def test_the_job_ends_when_its_lead_counterpart_exits(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    node_home.record(w.home, does="case \" $* \" in *' --lead '*) exit 7;; esac\nexit 0\n")   # the lead fails to start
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


async def test_the_job_script_asks_exactly_what_the_user_confirmed(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, scheduler_options="#PBS -l filesystems=home:flare")
    out = await _open(w, g, account="MyProject")
    job = swarm_job(w)
    text = Path(job["script_path"]).read_text()
    got = _directives(text)
    request = out.terms.request.split()[1:]                                    # after `qsub`
    asked = [" ".join(request[i:i + 2]) for i in range(0, len(request), 2)]
    assert asked == ["-l select=4", "-l place=scatter:excl", "-l walltime=02:00:00", "-r n", "-q capacity",
                     "-A MyProject"]
    extra = [d for d in got if d not in asked]
    assert all(d in asked or d.startswith("-N hpcb-swm-") or d == "-l filesystems=home:flare" for d in got), extra
    assert set(asked) <= set(got) and "-l filesystems=home:flare" in got     # Aurora's mandatory filesystems
    led = _ledger()
    row = led.job(led.swarm(out.swarm.swarm_id)["job_id"])
    assert row["script_hash"] == hashlib.sha256(Path(job["script_path"]).read_bytes()).hexdigest()


async def test_the_facility_proxy_is_the_counterparts_alone(tmp_path, monkeypatch):
    """A8 (Aurora, live 2026-12-02): compute nodes reach PyPI and the exchange only through the facility's proxy. The
    counterpart gets it from the facility entry: counterpart.json, and its job's script, in the counterpart's own
    variable and nowhere else (machines that share a home share the file)."""
    g = _fake_globus(monkeypatch)
    proxy = "http://proxy.example.invalid:3128"
    w = pbs_world(tmp_path, node_proxy=proxy)
    await _open(w, g)
    assert read_json(counterpart_dir(w) / "counterpart.json")["proxy"] == proxy
    named = [ln for ln in Path(swarm_job(w)["script_path"]).read_text().splitlines() if "proxy.example.invalid" in ln]
    assert len(named) == 1 and named[0].startswith(f'__hpcb_cmd="env HPCB_COUNTERPART_PROXY={proxy} ')


async def test_no_secret_is_in_any_shell_text_the_job_script_or_the_config(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    tok = w.exchange.adopted[-1]                                              # the swarm's, from the user's sign-in
    assert not any(tok in c for c in w.login.commands)                       # never a shell's text (ps on the login)
    assert tok not in Path(swarm_job(w)["script_path"]).read_text()
    cfg = counterpart_dir(w) / "counterpart.json"
    assert tok not in cfg.read_text()
    cred = counterpart_dir(w) / "credential"
    assert cred.read_text().strip() == tok
    assert cred.stat().st_mode & 0o777 == 0o600 and cred.parent.stat().st_mode & 0o777 == 0o700
    # function tasks: the files of a first install, and the credential (as A9's put_token)
    assert [f[0] for f in w.login.functions] == ["lay_down", "write_secret"]
    assert tok not in repr(w.login.functions[0])


async def test_the_counterpart_is_laid_down_once_from_the_shipped_file(tmp_path, monkeypatch):
    from hpc_bridge import node_install, telemetry

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    d = counterpart_dir(w)
    shipped = (SRC / "counterpart.py").read_bytes()
    assert hashlib.sha256((d / "counterpart.py").read_bytes()).digest() == hashlib.sha256(shipped).digest()
    cfg = read_json(d / "counterpart.json")
    # nothing else: a swarm's own is in its job's argv — but the facility home's node-telemetry period, written by any
    # install while stewards and telemetry are on (their default since 2026-12-16; the swarm role samples nothing)
    assert cfg == {"exchange": w.exchange.url, **({"telemetry_s": node_install.TELEMETRY_S}
                                                  if telemetry.on(w.app) else {})}
    uv = (w.home / "uv.calls").read_text()
    assert uv.count("uv python install") == 1 and "pip" not in uv and "venv" not in uv, uv   # a Python, and no package
    await _open(w, g, agents=2)                                                # a second swarm: nothing fetched again
    assert (w.home / "uv.calls").read_text() == uv


# ================================================================================================================
# 4. Opening: the swarm's job, through Jobs mode, reserved at its whole worst case, submitted once
# ================================================================================================================

async def test_collecting_the_users_confirmation_submits_one_job_and_reserves_its_worst_case(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    sid = out.swarm.swarm_id
    assert len(_qsubs(w)) == 1 and w.compute == []                           # one qsub; never a parsl block
    assert out.job is not None and out.job.native_id and out.job.native_id.endswith(".pbsserver"), out
    assert out.job.source == "swarm" and out.job.worst_case == pytest.approx(8.2)   # 4 nodes × 2.05 h × 1/node-hour
    led = _ledger()
    s = led.swarm(sid)
    job = led.job(s["job_id"])
    assert job["source"] == "swarm" and job["nodes"] == 4 and job["native_id"] == out.job.native_id
    assert s["state"] == "open"
    env = led.envelope(s["envelope_id"])
    assert env["cap"] == pytest.approx(out.terms.cap) and env["approved_by"] == sid
    nodes = _rows("swarm_node", swarm_id=sid)
    assert sorted(r["node_idx"] for r in nodes) == [0, 1, 2, 3] and {r["state"] for r in nodes} == {"starting"}
    assert "assign_node" in (out.notice or "")


async def test_the_reservation_counts_the_queues_minimum_charge(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g, agents=2, queue="minq", walltime="01:00:00")     # 1 h asked, 2 h the queue's minimum
    assert MINQ.min_charge_h == 2.0
    led = _ledger()
    job = led.job(led.swarm(out.swarm.swarm_id)["job_id"])
    assert job["worst_case"] == pytest.approx(2 * 2.0 * 1.0)                  # never understated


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


def _in_thread(coro_fn) -> tuple[threading.Thread, dict]:
    box: dict = {}

    def run():
        try:
            box["out"] = asyncio.run(coro_fn())
        except BaseException as exc:  # noqa: BLE001 - the test reads it
            box["exc"] = exc

    t = threading.Thread(target=run)
    t.start()
    return t, box


async def test_two_processes_collecting_at_once_submit_exactly_one_job(tmp_path, monkeypatch):
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w2 = new_server(w, first_gone=False)                                      # both servers alive
    w.sched.knob(qsub_hang=1.0)                                               # a qsub takes a while
    ta, a = _in_thread(lambda: _as(w.app, COORD, "open_swarm", swarm_id=sid))
    tb, b = _in_thread(lambda: _as(w2.app, COORD, "open_swarm", swarm_id=sid))
    ta.join(30)
    tb.join(30)
    assert "exc" not in a and "exc" not in b, (a, b)
    assert len(_qsubs(w)) == 1 and len(_rows("job")) == 1                     # the submit is claimed in one transaction
    assert {a["out"].phase, b["out"].phase} == {"open"}, (a, b)


async def test_a_cancel_while_the_job_is_being_submitted_is_never_down(tmp_path, monkeypatch):
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w2 = new_server(w, first_gone=False)
    w.sched.knob(qsub_hang=2.0)
    ta, a = _in_thread(lambda: _as(w.app, COORD, "open_swarm", swarm_id=sid))
    assert _settle(lambda: (_ledger().swarm(sid) or {}).get("job_id") == "submitting", 10)
    mid = await _as(w2.app, COORD, "cancel", id=sid, mode="abort")
    assert mid.status != "down", mid                                          # a job may be on its way to PBS
    ta.join(30)
    assert "exc" not in a, a
    final = mid
    for _ in range(5):
        final = await _as(w2.app, COORD, "cancel", id=sid, mode="abort")
        if final.status == "down":
            break
    assert final.status == "down", final
    assert all(j["state"] in ENDED for j in w.sched.submitted())             # what was submitted was ended
    assert _ledger().swarm(sid)["state"] == "closed"


@pytest.mark.parametrize("knob", ["refuse", "lost_submit"])
async def test_a_submit_that_fails_closes_the_swarm_and_leaves_the_coordinator_free(tmp_path, monkeypatch, knob):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w.sched.knob(**{knob: True})
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "submit_failed", out
    assert "qsub" in (out.notice or "")
    s = _ledger().swarm(sid)
    assert s["state"] == "closed", s
    env = _ledger().envelope(s["envelope_id"]) if s.get("envelope_id") else None
    # refused: nothing of it can bill, its envelope closed. No id and no job of its name listed: it may yet appear, so
    # its worst case stays held — the envelope draining, admitting nothing — until the sweep decides (RV4 F2, B8)
    assert env is None or env["state"] == ("closed" if knob == "refuse" else "draining"), env
    after = await _as(w.app, COORD, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    assert getattr(after, "reason", None) not in ("swarm_open", "swarm_worker"), after


def _lookalike(w, sid: str) -> str:
    """A job whose name the default listing truncates to the same 15 characters as the swarm's (hpcb-swm-<6 hex>…)."""
    real = f"hpcb-{sid}"
    twin = real[:15] + ("0" if real[15] != "0" else "1") + real[16:]
    return w.sched.add_job(name=twin, state="PENDING", nodes=4)


async def test_a_submit_with_no_receipt_finds_its_job_by_its_full_name(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    twin = _lookalike(w, sid)
    w.sched.knob(no_receipt=True)                                             # qsub took it and said nothing
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open" and out.job.native_id == f"{swarm_job(w)['id']}.pbsserver", out
    assert out.job.native_id.split(".")[0] != twin and len(_qsubs(w)) == 1
    assert any(f"hpcb-{sid}" in c and "qselect" in c for c in w.login.commands)   # by the FULL name


async def test_a_submit_with_no_receipt_whose_lookup_fails_decides_nothing_until_the_lookup_works(tmp_path,
                                                                                                    monkeypatch):
    # stage B round 4 (the coordinator's rule: nothing decided without evidence): the claim stays, the loop decides
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w.sched.knob(no_receipt=True, qselect_fail=True)
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.job is None and "looked up" in (out.notice or ""), out
    assert _ledger().swarm(sid)["job_id"] == "submitting"                     # unknown is not "not found"
    w.sched.knob(qselect_fail=False)
    await swarm_nodes.tick(w.app)                                              # the lookup works: it decides
    row = _ledger().swarm(sid)
    assert row["state"] == "open" and row["job_id"] not in (None, "submitting"), row
    assert len(_qsubs(w)) == 1                                                # never a second submit


def _dead_claim(sid: str, *, reached_qsub: bool = False) -> None:
    """The process that claimed the swarm's submit died mid-submit: its claim, pid and heartbeat stay behind.
    `reached_qsub`: it died at or after its qsub — so, as `_submit` does before the qsub, it had written the swarm's
    envelope and the job's reserved row (stage B round 1: a dead claimant whose job exists without them is not a state
    the submit can leave)."""
    from hpc_bridge.ledger import Owner

    if reached_qsub:
        led = _ledger()
        env, job = "env-0d0d0d0d0d0d", "job-0d0d0d0d0d0d"
        led.add_envelope(env, facility="aurora-small", account=None, unit="billing units", cap=8.0,
                         deadline=time.time() + 7200, approved_by=sid, owner=Owner.here())
        led.reserve_job(env, job, session=sid, worst_case=8.0, nodes=4, partition="capacity", source="swarm",
                        scheduler="pbs")
        led.update_swarm(sid, envelope_id=env)
        led.close()
    led = _ledger()
    led._con.execute("update swarm set state = 'open', opened_at = ?, job_id = 'submitting', owner_pid = ?, "
                     "heartbeat = ? where id = ?", (time.time(), os.getpid(), time.time() - 3600, sid))
    led.close()


@pytest.mark.parametrize("submitted", [True, False])
async def test_a_dead_claimants_submit_is_settled_by_the_jobs_full_name(tmp_path, monkeypatch, submitted):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    _dead_claim(sid, reached_qsub=submitted)
    _lookalike(w, sid)
    real = w.sched.add_job(name=f"hpcb-{sid}", state="PENDING", nodes=4) if submitted else None
    w2 = new_server(w)                                                        # the claimant's pid is gone here
    _clocked(w2, monkeypatch)
    await swarm_nodes.tick(w2.app)
    s = _ledger().swarm(sid)
    if submitted:                                                             # its qsub went through: recorded
        assert s["state"] == "open" and _ledger().job(s["job_id"])["native_id"] == f"{real}.pbsserver", s
    else:                                                                     # it never reached PBS: closed honestly
        assert s["state"] == "closed" and "submit" in (s["close_reason"] or ""), s
    assert _qsubs(w) == []                                                    # the takeover never submits again
    after = await _as(w2.app, COORD, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    if not submitted:
        assert getattr(after, "reason", None) not in ("swarm_open", "swarm_worker"), after


async def test_a_dead_claimants_submit_whose_lookup_fails_decides_nothing(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    _dead_claim(sid, reached_qsub=True)                                       # its qsub may have gone
    w.sched.knob(qselect_fail=True)
    w2 = new_server(w)
    _clocked(w2, monkeypatch)
    await swarm_nodes.tick(w2.app)
    row = _ledger().swarm(sid)                                                # stage B round 4: no evidence, no
    assert row["job_id"] == "submitting" and _qsubs(w) == [], row             # decision — the claim stays
    w.sched.knob(qselect_fail=False)
    await swarm_nodes.tick(w2.app)                                            # the lookup works: none — it never
    assert _ledger().swarm(sid)["state"] == "closed"                          # reached the scheduler (yet)
    after = await _as(w2.app, COORD, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    assert getattr(after, "reason", None) not in ("swarm_open", "swarm_worker"), after   # closed locks no one out
    # stage B round 5: the close may be premature (its claimant died mid-send) — a job of its name that lands before
    # its deadline is ended by its id, and recorded on its job row and envelope
    late = w.sched.add_job(name=f"hpcb-{sid}", state="PENDING", nodes=4)
    await swarm_nodes.tick(w2.app)
    assert [c[1].split(".")[0] for c in w.sched.calls("qdel")] == [str(late)]
    env = _ledger().envelope(_ledger().swarm(sid)["envelope_id"])
    assert env["state"] == "closed" and str(late) in (env["close_reason"] or ""), env


async def test_jobs_the_user_ran_before_the_open_are_never_counted_against_the_swarm(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    theirs = w.sched.add_job(state="RUNNING", nodes=8, timelimit_min=600)    # the user's own, already running
    out = await _open(w, g)                                                   # cap = the worst case exactly
    assert out.job is not None and len(_qsubs(w)) == 1, out
    led = _ledger()
    env = led.envelope(led.swarm(out.swarm.swarm_id)["envelope_id"])
    assert theirs in " ".join(led.excluded_jobs(env["id"])) or not float(env.get("unledgered_hold") or 0)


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


async def test_a_job_still_queued_at_the_deadline_ends_as_soon_as_it_starts(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    await _open(w, g)
    w.clock.advance(4 * 3600 + 1)                                             # the laptop is gone; PBS has no deadline
    nodes = w.exchange.start(w)
    w.exchange.tick()
    lead = next(n for n in nodes if n.lead)
    assert lead.stopped and all(n.stopped for n in nodes) and lead.started_late
    assert _settle(lambda: _job_ended(w))                                     # the lead exited: so did the job


# ================================================================================================================
# 5. Assignment and handles
# ================================================================================================================

async def test_the_coordinator_assigns_a_free_node_and_gets_a_handle(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    got = await _assign(w, sid, "w1")                                         # before the job runs: recorded
    assert got.phase == "assigned" and HND.match(got.handle) and got.node.node in range(4), got
    assert got.node.state == "starting" and got.node.worker == "w1"
    w.exchange.start(w)
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.kind == "swarm", st
    by = {n.node: n for n in st.swarm.nodes}
    mine = by[got.node.node]
    assert mine.state == "assigned" and mine.handle == got.handle and mine.host == HOSTS[got.node.node]
    assert sorted(n.state for n in st.swarm.nodes) == ["assigned", "free", "free", "free"]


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


async def test_the_per_agent_max_holds_for_the_agent_that_binds_not_the_label(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id                  # nodes_per_agent: 1
    h1 = (await _assign(w, sid, "w1")).handle
    h2 = (await _assign(w, sid, "w2")).handle
    assert (await _on(w, W1, h1, "echo bind")).phase == "complete"
    sent = len(w.exchange.calls)
    grab = await _on(w, W1, h2, "echo second")                               # the same agent, the other label
    assert grab.phase == "refused" and grab.reason == "per_agent_max", grab
    assert len(w.exchange.calls) == sent
    assert (await _on(w, W2, h2, "echo mine")).phase == "complete"            # h2 is still W2's to bind


async def test_when_no_node_can_be_given_the_refusal_says_why_and_what_to_do(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g, agents=2, nodes_per_agent=2)).swarm.swarm_id     # 4 nodes, 2 workers of 2 nodes
    for worker in ("w1", "w1", "w2"):
        assert (await _assign(w, sid, worker)).phase == "assigned"
    third = await _assign(w, sid, "w3")
    assert third.phase == "refused" and third.reason == "swarm_full", third   # one reason: no_free_node merged in
    assert "w1" in (third.notice or "") and "w2" in (third.notice or "") and "cancel" in (third.notice or "")
    assert (await _assign(w, sid, "w2")).phase == "assigned"                  # w2's own second node: still fits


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


async def test_a_ghost_never_reattaches_and_the_next_holder_starts_fresh(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=1)).swarm.swarm_id       # one node: the next holder gets it
    h1 = (await _assign(w, sid, "w1")).handle
    long = await _on(w, W1, h1, "export HPCB_MARK=w1; cd /tmp && sleep 300")
    assert long.phase == "running" and long.task_id and long.task_id.startswith(h1 + "."), long
    rel = await _as(w.app, COORD, "cancel", id=h1, mode="abort")
    # `down`; or `draining` when the reset's count still saw the killed sleep (not yet reaped: the safe side, review
    # round 2 of #405) — then the drained-node look frees the node once nothing of it runs
    assert rel.status in ("down", "draining"), rel
    if rel.status == "draining":
        from hpc_bridge import counterpart, swarm_nodes

        w.clock.advance(counterpart.GRACE_S + 1)
        await swarm_nodes.tick(w.app)
    ghost = await _on(w, W1, h1, "echo back")                                  # the App resumed the conversation
    assert ghost.phase == "refused" and ghost.reason == "node_released" and "coordinator" in (ghost.notice or "")
    old = await _as(w.app, W1, "poll_task", task_id=long.task_id)
    assert old.phase == "refused" and old.reason == "node_released", old
    h3 = (await _assign(w, sid, "w3")).handle
    assert h3 != h1
    fresh = await _on(w, W3, h3, "echo HPCB_SEEN=${HPCB_MARK:-none}; pwd")
    assert "HPCB_SEEN=none" in fresh.stdout and fresh.stdout.strip().splitlines()[-1] != "/tmp", fresh


async def test_a_task_id_is_not_a_handle_to_release(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    await _on(w, W1, h, "echo bind")
    got = await _as(w.app, W1, "cancel", id=f"{h}.1")
    assert got.status == "refused", got
    st = await _as(w.app, COORD, "status", id=sid)
    assert any(n.handle == h and n.state == "assigned" for n in st.swarm.nodes)


# ================================================================================================================
# 6. Using a node: run_shell(node=…)
# ================================================================================================================

async def test_a_node_command_goes_to_its_counterpart_never_through_compute(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    got = await _assign(w, sid, "w1")
    login_sent = len(w.login.commands)
    out = await _on(w, W1, got.handle, "echo on-the-node; exit 4")
    assert out.phase == "complete" and out.exit_code == 4 and "on-the-node" in out.stdout, out
    assert w.compute == [] and len(w.login.commands) == login_sent
    runs = [c for c in w.exchange.calls if c[1] == "run"]
    assert len(runs) == 1 and runs[0][0] == w.exchange.by_node(got.node.node).id and runs[0][2].get("request")


@pytest.mark.parametrize("extra", [{"shape": "login"}, {"shape": "gpu"}, {"confirm_spend": True}])
async def test_a_node_command_takes_no_shape_and_no_spend_yes(tmp_path, monkeypatch, extra):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    sent, login_sent = len(w.exchange.calls), len(w.login.commands)
    got = await _on(w, W1, h, "hostname", **extra)
    assert got.phase == "refused" and got.reason == "invalid", got
    assert len(w.exchange.calls) == sent and len(w.login.commands) == login_sent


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
    assert len({c[2].get("request") for c in w.exchange.calls if c[1] == "run"}) == 1
    done = await _as(w.app, W1, "poll_task", task_id=first.task_id, wait=10)
    assert done.phase == "complete" and "simulated" in done.stdout, done


async def test_a_command_whose_answer_was_lost_runs_once_when_retried(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    got = await _assign(w, sid, "w1")
    m = tmp_path / "ran"
    w.exchange.lose_answer.add(w.exchange.by_node(got.node.node).id)
    first = await _on(w, W1, got.handle, f"echo once >> {m}")
    assert first.phase == "no_answer" and "answer" in (first.notice or ""), first   # it may have run: never says not
    retry = await _on(w, W1, got.handle, f"echo once >> {m}")
    assert retry.phase in ("complete", "running"), retry
    assert _settle(lambda: m.exists()) and m.read_text().count("once") == 1   # the ledger's request id, deduped


async def test_a_command_whose_outcome_was_returned_runs_again_when_sent_again(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    m = tmp_path / "ran"
    first = await _on(w, W1, h, f"echo again >> {m}")
    assert first.phase == "complete", first                                    # its outcome reached the agent
    second = await _on(w, W1, h, f"echo again >> {m}")                        # the agent means it: run it again
    assert second.phase == "complete", second
    assert m.read_text().count("again") == 2
    ids = [c[2].get("request") for c in w.exchange.calls if c[1] == "run"]
    assert len(ids) == 2 and len(set(ids)) == 2 and all(ids), ids             # two requests, ids not from the text


async def test_before_the_job_runs_a_node_command_is_a_cold_start_and_nothing_is_sent(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    h = (await _assign(w, out.swarm.swarm_id, "w1")).handle
    got = await _on(w, W1, h, "hostname")
    assert got.phase == "cold_start" and out.job.native_id in (got.notice or "") and "capacity" in (got.notice or "")
    assert w.exchange.calls == []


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


async def test_a_silent_counterpart_is_a_bounded_failure_and_its_node_reads_lost_never_ended(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    got = await _assign(w, sid, "w1")
    w.exchange.dead.add(w.exchange.by_node(got.node.node).id)
    t0 = time.monotonic()
    out = await _on(w, W1, got.handle, "hostname")
    assert out.phase == "no_answer" and "answer" in (out.notice or ""), out
    assert swarm_sched.CALL_TIMEOUT_S <= time.monotonic() - t0 < 5            # the fake waits out the bound
    w.clock.advance(swarm_nodes.SILENT_S + 1)                                  # past 3 missed renewals
    w.exchange.tick()
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    node = next(n for n in st.swarm.nodes if n.node == got.node.node)
    assert node.state == "lost", node                                          # silence: look, never `down`
    assert st.swarm.job.state.upper() in ("RUNNING", "R")


# ================================================================================================================
# 7. Leases, the dead-man switch, the coordinator-gone rule, takeover, reconcile, roles across processes
# ================================================================================================================

@pytest.mark.slow
async def test_the_owner_renews_every_counterpart_and_none_fires_while_it_does(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, walltime="04:00:00")).swarm.swarm_id
    assert 10 * swarm_nodes.RENEW_S < swarm_nodes.COORDINATOR_LAPSE_S          # the coordinator's call below keeps it
    for i in range(int(3 * 3600 / swarm_nodes.RENEW_S)):                      # 3 × T of ticks
        w.clock.advance(swarm_nodes.RENEW_S)
        if i % 10 == 0:                                                        # the coordinator is still there
            await _as(w.app, COORD, "status", id=sid)
        await swarm_nodes.tick(w.app)
        w.exchange.tick()
    renewed = {c[0] for c in w.exchange.calls if c[1] == "renew"}
    assert renewed == set(w.exchange.nodes)
    assert not _wound_down(w)
    assert swarm_job(w)["state"] == "RUNNING"


async def test_with_the_host_gone_the_job_ends_within_t_plus_the_grace_with_no_call(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _running(w, g, monkeypatch)                                          # renewed once, then the laptop is gone
    w.clock.advance(3600 + 1)
    w.exchange.tick()
    w.clock.advance(counterpart.GRACE_S + 1)
    w.exchange.tick()
    assert _settle(lambda: _job_ended(w))                                     # the lead exited, so did job.sh
    assert w.sched.calls("qdel") == []


async def test_a_swarm_outlives_a_laptop_asleep_overnight(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, walltime="24:00:00", dead_man_minutes=720)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "sleep 600")).phase == "running"             # a simulation, Waiting on it overnight
    w.clock.advance(10 * 3600)                                                 # asleep 10 h: no tick, no renewal
    w.exchange.tick()
    assert not _wound_down(w)
    await swarm_nodes.tick(w.app)                                              # the laptop wakes
    assert swarm_job(w)["state"] == "RUNNING" and _ledger().swarm(sid)["state"] == "open"
    for n in w.exchange.nodes.values():
        n.act("reset", {})


async def _idle_workers(w, g, monkeypatch):
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    hs = [(await _assign(w, sid, f"w{i}")).handle for i in (1, 2)]
    await _on(w, W1, hs[0], "echo hi")
    await _on(w, W2, hs[1], "echo hi")
    return sid, hs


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
    assert _settle(lambda: _job_ended(w))
    await swarm_nodes.tick(w.app)
    s = _ledger().swarm(sid)
    assert s["state"] == "closed" and "coordinator" in (s["close_reason"] or ""), s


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


async def test_at_its_deadline_the_swarm_drains_and_its_job_ends(tmp_path, monkeypatch):
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    w.clock.advance(4 * 3600 + 1)                                              # deadline_hours: 2 h + 2 h for the queue
    await swarm_nodes.tick(w.app)
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.exchange.tick()
    assert _settle(lambda: _job_ended(w))
    await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["state"] == "closed"


# ---- nodes that are starting are heard within seconds, and nothing else goes faster ------------------------------------

def _reads(w) -> list[str]:
    """Every read of a mailbox for "started" messages from now on, by the mailbox."""
    real, reads = w.exchange.read_started, []

    async def read(mailbox, keep):
        reads.append(mailbox)
        await real(mailbox, keep)

    w.exchange.read_started = read
    return reads


def _states(sid: str) -> list[str]:
    return [n["state"] for n in _ledger().swarm_slices(sid)]


async def _comes_true(pred, s: float) -> float:
    """How long until `pred()` holds: `s` seconds at most."""
    began = time.monotonic()
    while not pred():
        assert time.monotonic() - began < s, "it never came to pass"
        await asyncio.sleep(0.02)
    return time.monotonic() - began


async def _asked_for(w, g, monkeypatch, *, agents: int = 2, loop: bool = False) -> str:
    """A swarm open, its job queued. `loop`: with its owner's loop, as production runs it, after its first tick."""
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    w.app.batch_autoloop = loop
    sid = (await _open(w, g, agents=agents)).swarm.swarm_id
    if loop:
        await _comes_true(lambda: w.app.swarm_ticks >= 1, 15)
    return sid


@pytest.mark.slow
async def test_the_loop_hears_a_starting_node_within_5_s_and_renews_and_reads_the_scheduler_as_before(
        tmp_path, monkeypatch):
    """At the product's own times. A node that came up just after a tick was found by the next one, 60 s later."""
    from hpc_bridge import swarm_nodes

    n = swarm_nodes
    assert (n.RENEW_S, n.LOOP_S, n.SILENT_S, n.STALE_S, n.CONFIRM_GRACE_S) == (60, 60, 180, 180, 120)
    assert n.HEAR_AGAIN_S < n.START_HEAR_S <= 3                               # (a wait hears of it at once: `changes`)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch, loop=True)
    ticks, sent, beat = w.app.swarm_ticks, len(w.login.commands), _ledger().swarm(sid)["heartbeat"]
    w.exchange.start(w, hosts=HOSTS[:2])
    w.clock.advance(30)
    assert await _comes_true(lambda: _states(sid) == ["free", "free"], 5) < 5
    assert {c[1] for c in w.exchange.calls} == {"status"}, w.exchange.calls   # each asked who it is; no lease renewed
    assert (w.app.swarm_ticks, len(w.login.commands)) == (ticks, sent)        # nothing on the login node
    row = _ledger().swarm(sid)
    [job] = _ledger().swarm_jobs(sid)
    assert row["heartbeat"] == beat and job["started_at"] == w.clock.t - 30   # its bill runs from the node's own start


async def test_the_loop_listens_only_while_a_node_is_starting_and_its_ticks_come_as_before(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    monkeypatch.setattr(swarm_nodes, "START_HEAR_S", 0.05)
    monkeypatch.setattr(swarm_nodes, "HEAR_AGAIN_S", 0.0)
    monkeypatch.setattr(swarm_nodes, "LOOP_S", 1.0)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch, loop=True)
    reads, ticks = _reads(w), w.app.swarm_ticks
    began = time.monotonic()
    await _comes_true(lambda: len(reads) >= 5, 5)                             # its job is queued: every look listens
    w.exchange.start(w, hosts=HOSTS[:2])
    await _comes_true(lambda: _states(sid) == ["free", "free"], 5)
    await asyncio.sleep(0.1)
    reads.clear()
    await _comes_true(lambda: w.app.swarm_ticks >= ticks + 2, 10)
    assert reads == []                                                        # each node known: no look listens
    assert w.app.swarm_ticks - ticks <= time.monotonic() - began + 1          # never more than one tick a LOOP_S


@pytest.mark.parametrize("starts", ["the swarm's start", "its job's state"])
async def test_a_swarm_queued_for_10_minutes_is_listened_for_every_30_s_until_its_job_starts(
        tmp_path, monkeypatch, starts):
    """The loop's own pace: a `status` hears at once all the same, and a swarm opened meanwhile is listened for as
    ever."""
    from hpc_bridge import swarm_nodes

    n = swarm_nodes
    assert (n.QUEUED_LONG_S, n.HEAR_SLOWLY_S, n.START_HEAR_S, n.HEAR_AGAIN_S) == (600, 30, 2.5, 2)
    monkeypatch.setattr(swarm_nodes, "START_HEAR_S", 0.02)
    monkeypatch.setattr(swarm_nodes, "HEAR_AGAIN_S", 0.0)
    monkeypatch.setattr(swarm_nodes, "HEAR_SLOWLY_S", 3600.0)     # so a read of the loop's is one at its usual pace
    monkeypatch.setattr(swarm_nodes, "LOOP_S", 3600.0)            # no second tick
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch, loop=True)
    box, reads = str(_ledger().swarm(sid)["mailbox"]), _reads(w)

    def queued_now(sid: str) -> None:                             # (the ledger stamps the job by the real clock)
        _ledger().update_job(str(_ledger().swarm(sid)["job_id"]), created_at=w.clock.t)

    async def listens(mailbox: str) -> None:
        reads.clear()
        await _comes_true(lambda: reads.count(mailbox) >= 3, 10)

    queued_now(sid)
    w.clock.advance(600)
    await listens(box)
    w.clock.advance(1)                                                        # over 10 minutes in the queue
    await asyncio.sleep(0.1)
    reads.clear()
    await asyncio.sleep(0.4)
    assert reads == []

    began = time.monotonic()
    await _as(w.app, COORD, "status", id=sid)
    assert reads == [box] and time.monotonic() - began < 2

    other = (await _open(w, g, agents=1)).swarm.swarm_id
    queued_now(other)
    await listens(str(_ledger().swarm(other)["mailbox"]))
    assert box not in reads

    monkeypatch.setattr(swarm_nodes, "HEAR_SLOWLY_S", 0.3)
    for _ in range(2):
        last = w.app.swarm_heard[sid]                                         # (when its last read ended)
        await _comes_true(lambda last=last: w.app.swarm_heard[sid] != last, 10)
        assert w.app.swarm_heard[sid] - last >= 0.3

    monkeypatch.setattr(swarm_nodes, "HEAR_SLOWLY_S", 3600.0)
    if starts == "the swarm's start":
        _ledger().update_job(str(_ledger().swarm(sid)["job_id"]), started_at=w.clock.t)
    else:
        _ledger().update_job(str(_ledger().swarm(sid)["job_id"]), state="running")
    await listens(box)


async def test_a_slow_read_of_the_mailbox_never_holds_up_the_loops_next_tick(tmp_path, monkeypatch):
    """The ticks renew the leases of the nodes that are up."""
    from hpc_bridge import swarm_nodes

    monkeypatch.setattr(swarm_nodes, "START_HEAR_S", 0.05)
    monkeypatch.setattr(swarm_nodes, "HEAR_AGAIN_S", 0.0)
    monkeypatch.setattr(swarm_nodes, "LOOP_S", 0.3)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _asked_for(w, g, monkeypatch, loop=True)
    monkeypatch.setattr(swarm_nodes, "CALL_TIMEOUT_S", 20.0)
    real, hung = w.exchange.read_started, []
    hear, waits = swarm_nodes.hear_starting, []

    async def read(mailbox, keep):
        if not hung and w.app.reconciler.running(swarm_nodes._HEARING):       # between two ticks
            hung.append(mailbox)
            await asyncio.sleep(3600)
        await real(mailbox, keep)

    async def hearing(app, sid, *, wait_s=None):
        waits.append(wait_s)
        await hear(app, sid, wait_s=wait_s)

    w.exchange.read_started = read
    monkeypatch.setattr(swarm_nodes, "hear_starting", hearing)
    await _comes_true(lambda: hung, 5)
    ticks = w.app.swarm_ticks
    await _comes_true(lambda: w.app.swarm_ticks >= ticks + 2, 5)
    assert waits and max(waits) <= swarm_nodes.START_HEAR_S                   # nor another swarm's look for long


async def test_a_read_goes_on_while_messages_come_and_its_nodes_are_taken_meanwhile(tmp_path, monkeypatch):
    """The exchange takes the next message out before it is asked for, so a read cut off between two can lose one. The
    nodes of a large job start one after another for longer than a call may take."""
    from hpc_bridge import swarm_nodes

    monkeypatch.setattr(swarm_nodes, "START_HEAR_S", 0.05)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch)
    w.exchange.start(w, hosts=HOSTS[:2])
    box = w.exchange.boxes[str(_ledger().swarm(sid)["mailbox"])]
    box.sort(key=lambda said: said["node"])
    reads, seen = [], []

    async def trickles(mailbox, keep):
        reads.append(mailbox)
        keep(box.pop(0))
        for _ in range(30):                                                   # 1.5 s of others: a call may take 0.5
            await asyncio.sleep(0.05)
            keep({"kind": "sample"})
        seen.extend(_states(sid))
        keep(box.pop(0))

    w.exchange.read_started = trickles
    await _as(w.app, COORD, "status", id=sid)
    await _comes_true(lambda: _states(sid) == ["free", "free"], 10)
    assert seen == ["free", "starting"] and len(reads) == 1


async def test_a_status_shows_a_node_that_came_up_just_now(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch)
    reads = _reads(w)
    w.exchange.start(w, hosts=HOSTS[:2])
    box = w.exchange.boxes[str(_ledger().swarm(sid)["mailbox"])]
    held = box.pop(next(i for i, said in enumerate(box) if said["node"] == 1))   # its message is still on its way

    async def shown() -> list[str]:
        return [n.state for n in (await _as(w.app, COORD, "status", id=sid)).swarm.nodes]

    assert await shown() == ["free", "starting"]                              # no tick, no loop
    box.append(held)
    assert await shown() == ["free", "starting"] and len(reads) == 1          # read just now: not again so soon
    monkeypatch.setattr(swarm_nodes, "HEAR_AGAIN_S", 0.0)
    assert await shown() == ["free", "free"] and len(reads) == 2
    assert await shown() == ["free", "free"] and len(reads) == 2              # all known: nothing to listen for
    assert {c[1] for c in w.exchange.calls} == {"status"}


async def test_a_status_waits_a_little_for_a_slow_exchange_and_never_cuts_its_read(tmp_path, monkeypatch):
    """A node says once that it started, and a read that is cut off can take that and lose it: the read goes on after
    the status that began it has answered, or was stopped, and those that come meanwhile share it."""
    from hpc_bridge import swarm_nodes

    monkeypatch.setattr(swarm_nodes, "HEAR_WAIT_S", 0.2)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch)
    monkeypatch.setattr(swarm_nodes, "CALL_TIMEOUT_S", 20.0)
    w.exchange.start(w, hosts=HOSTS[:2])
    real, go, reads = w.exchange.read_started, asyncio.Event(), []

    async def slow(mailbox, keep):
        reads.append(mailbox)
        await go.wait()
        await real(mailbox, keep)

    w.exchange.read_started = slow
    stopped = asyncio.ensure_future(_as(w.app, COORD, "status", id=sid))
    await _comes_true(lambda: reads, 5)
    stopped.cancel()                                                          # Esc
    began = time.monotonic()
    got = await asyncio.gather(*(_as(w.app, COORD, "status", id=sid) for _ in range(3)))
    assert time.monotonic() - began < 5 and len(reads) == 1
    assert [[n.state for n in st.swarm.nodes] for st in got] == [["starting"] * 2] * 3
    go.set()
    await _comes_true(lambda: _states(sid) == ["free", "free"], 5)
    assert len(reads) == 1


async def test_only_the_swarms_owner_listens_and_only_while_it_is_open(tmp_path, monkeypatch):
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _asked_for(w, g, monkeypatch)
    reads = _reads(w)
    w2 = new_server(w, first_gone=False)
    assert (await _as(w2.app, COORD, "status", id=sid)).swarm.state == "open" and reads == []
    _ledger().close_swarm(sid, reason="the test ends it", now=w.clock.t)
    assert (await _as(w.app, COORD, "status", id=sid)).swarm.state == "closing" and reads == []


async def test_a_second_processs_open_leaves_the_counterparts_to_the_swarms_owner(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    ask = await _ask(w)                                                        # asked in server A…
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w2 = new_server(w, first_gone=False)
    out = await _as(w2.app, COORD, "open_swarm", swarm_id=sid)                 # …collected (and owned) in server B
    assert out.phase == "open", out
    w.exchange.start(w)
    w.app.ledger = _ledger()
    w.app.ledger.pid_alive = lambda pid: True                                  # B runs (its pid in this test is no one's)
    await swarm_nodes.tick(w.app)                                              # A is not the owner: it takes nothing
    assert not [n for n in _ledger().swarm_slices(sid) if n.get("counterpart")]
    await swarm_nodes.tick(w2.app)
    st = await _as(w2.app, COORD, "status", id=sid)
    assert sorted(n.state for n in st.swarm.nodes) == ["free"] * 4, st.swarm.nodes


@pytest.mark.slow
async def test_when_the_owner_dies_mid_simulation_another_process_takes_over_on_its_loop(tmp_path, monkeypatch):
    # stage B round 1: the loop as production runs it (started by B's own swarm call), never a tick by hand; B never
    # sees A's mailbox (a process's own), so what it knows of the counterparts is the ledger's and the job dir's
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3_r1 import _loop, _stop_loop, _ticks

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)                                    # owned by server A
    sid = out.swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    w2 = new_server(w)                                                         # server B, the worker's; A then dies
    _loop(w2.app, monkeypatch)
    try:
        assert (await _on(w2, W1, h, "sleep 600")).phase == "running"         # a swarm call: B's loop starts
        w.clock.advance(swarm_nodes.STALE_S + 1)                               # A's heartbeat goes stale
        w.exchange.tick()
        await _ticks(w2.app, 2)
        s = _ledger().swarm(sid)
        assert int(s["owner_pid"]) == w2.app.batch_owner.pid, s
        for _ in range(int(1.2 * 3600 / swarm_nodes.RENEW_S)):                 # past T: renewals kept it
            w.clock.advance(swarm_nodes.RENEW_S)
            await _ticks(w2.app, 1)
            w.exchange.tick()
        assert not _wound_down(w)
        st = await _as(w2.app, COORD, "status", id=sid)
        assert swarm_job(w)["state"] == "RUNNING" and not [n for n in st.swarm.nodes if n.state == "lost"]
        assert (await _as(w2.app, W1, "status", id=sid)).swarm.nodes[0].busy_node_hours > 0
    finally:
        await _stop_loop(w2.app)
        for n in w.exchange.nodes.values():
            n.act("reset", {})


async def _bind(app, monkeypatch) -> None:
    """connect_facility, as far as the swarm loop cares: the facility is bound (the connect flow itself stubbed)."""
    from hpc_bridge import connect, server
    from hpc_bridge.models import ConnectFacilityResult

    async def bound(app, facility, *a, **kw):
        return ConnectFacilityResult(phase="needs_account", facility=facility)

    monkeypatch.setattr(connect, "_connect_facility", bound)
    await server._connect_facility(app, "aurora-small")


async def test_reconcile_cancels_an_expired_swarms_job_by_its_id_only(tmp_path, monkeypatch):
    # stage B round 1: reconcile runs on the loop a bind starts; past its deadline AND the grace (D15: the counterparts'
    # own wind-down is over) and its lead silent, the job is cancelled by its id
    from hpc_bridge import counterpart
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3_r1 import _loop, _stop_loop, _until

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    other = w.sched.add_job(state="RUNNING")
    w.exchange.dead.add(w.exchange.by_node(0).id)                              # its lead no longer answers
    w.clock.advance(4 * 3600 + counterpart.GRACE_S + 1)                        # past its deadline, no owner ticking
    w2 = new_server(w)
    _loop(w2.app, monkeypatch)
    try:
        await _bind(w2.app, monkeypatch)                                       # the loop's reconcile ends it
        await _until(lambda: w.sched.calls("qdel") == [["qdel", out.job.native_id]])
        assert w.sched.job(other)["state"] == "RUNNING"
        _scoped(w2.login.commands)
    finally:
        await _stop_loop(w2.app)
        for n in w.exchange.nodes.values():
            n.act("reset", {})


@pytest.mark.slow
async def test_reconcile_adopts_a_live_swarm_asking_its_counterparts_at_once(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3_r1 import _loop, _stop_loop, _ticks

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 1.0)
    for i in (1, 2, 3):
        w.exchange.dead.add(w.exchange.by_node(i).id)                          # three silent: asked side by side
    w.clock.advance(3 * swarm_nodes.RENEW_S + 1)                               # the first owner's heartbeat goes stale
    w2 = new_server(w)
    t0 = time.monotonic()
    await swarm_nodes.reconcile(w2.app)
    assert time.monotonic() - t0 < 2.5 * swarm_sched.CALL_TIMEOUT_S           # one after another would take 3
    s = _ledger().swarm(sid)
    assert int(s["owner_pid"]) == w2.app.batch_owner.pid, s                    # adopted under the owner lease
    _loop(w2.app, monkeypatch)
    try:
        before = sum(1 for c in w.exchange.calls if c[1] == "renew")
        await _bind(w2.app, monkeypatch)                                       # and its loop renews from the bind on
        w.clock.advance(swarm_nodes.RENEW_S)
        await _ticks(w2.app, 2)
        assert sum(1 for c in w.exchange.calls if c[1] == "renew") > before
        assert w.sched.calls("qdel") == []
    finally:
        await _stop_loop(w2.app)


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
    coord = await _as(w2.app, COORD, "assign_node", swarm_id=sid, worker="w1")
    assert coord.phase == "assigned", coord                                    # the coordinator, by its id
    outsider = await _as(w2.app, None, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    assert getattr(outsider, "reason", None) not in ("swarm_worker", "swarm_open"), outsider   # not a member


def _two_clients(w):
    """Two clients of the server `w.app` is on, beside the one it started with: the view each one's calls get."""
    from hpc_bridge.core import Core

    core = Core(w.app)
    return core, *(w.app.for_client(core.new_client()) for _ in range(2))


async def test_a_swarm_makes_workers_of_its_own_clients_agents_and_no_other_clients(tmp_path, monkeypatch):
    """One server, two clients, one swarm. At the client that opened it every other agent is a worker, a conversation
    begun since (`/clear`) and a call that names no agent too, as before. Another client's agents are not — unless the
    ledger has them in the swarm: by its conversation, or by a node one of them ever held."""
    from hpc_bridge import swarm
    from hpc_bridge.agents import Agent

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _core, ours, theirs = _two_clients(w)
    w.app = ours
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    assert set(ours.swarms) == {sid} and theirs.swarms == {}

    def roles(app, agent):
        refused = swarm.spend_refusal(app, agent)
        return set(swarm.worker_in(app, agent)), None if refused is None else refused[0]

    cleared, unnamed, member = Agent(root="the-new-conversation", main=True), Agent(), Agent("conv-x", "root-7f3e2a10-swarm")
    for agent in (cleared, unnamed, member):
        assert roles(ours, agent) == ({sid}, "swarm_worker"), agent
    for agent in (cleared, unnamed):
        assert roles(theirs, agent) == (set(), None), agent
    assert roles(theirs, member) == ({sid}, "swarm_worker"), "of the swarm's own conversation"
    assert roles(theirs, Agent(COORD, "root-7f3e2a10-swarm")) == (set(), "swarm_open"), "its coordinator, by its id"

    guest = Agent("conv-guest", "another-conversation")
    assert roles(theirs, guest) == (set(), None)
    handle = (await _assign(w, sid, "guest")).handle
    ran = await _as_agent(theirs, guest, "run_shell", command="echo hi", node=handle)
    assert ran.phase == "complete", ran
    assert roles(theirs, guest) == ({sid}, "swarm_worker"), "it holds a node of it"
    assert (await _as(ours, COORD, "cancel", id=handle)).status == "down"
    assert roles(theirs, guest) == ({sid}, "swarm_worker"), "…or held one, until the swarm has closed"


async def test_the_background_tick_sweeps_a_swarm_whichever_client_opened_it(tmp_path, monkeypatch):
    """The loop runs on the view of the call that started it. It goes by the ledger: the swarm of another client is
    renewed and ended as its own is, also once that client has left; and its end lifts the roles where it was opened."""
    from hpc_bridge import counterpart, swarm, swarm_nodes
    from hpc_bridge.agents import Agent

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    first = w.app
    core, ours, gone = _two_clients(w)
    stranger = Agent(root="another-conversation", main=True)
    w.app = ours
    sids = [(await _running(w, g, monkeypatch)).swarm.swarm_id]
    w.app = gone
    sids.append((await _open(w, g, agents=2)).swarm.swarm_id)
    for app in (ours, gone):
        assert swarm.spend_refusal(app, stranger) is not None and swarm.spend_refusal(first, stranger) is None
    core.release_client(gone.client)

    w.clock.advance(swarm_nodes.RENEW_S)
    await swarm_nodes.tick(first)
    assert {c[0] for c in w.exchange.calls if c[1] == "renew"} == set(w.exchange.nodes) != set()
    beats = {_ledger().swarm(sid)["heartbeat"] for sid in sids}
    assert beats == {w.clock.t}, "both are looked after"

    w.clock.advance(4 * 3600 + 1)                                              # past both deadlines
    await swarm_nodes.tick(first)
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(first)
    w.exchange.tick()
    ended = lambda: all(j["state"] in ENDED for j in w.sched.jobs().values())  # noqa: E731
    assert _settle(ended), w.sched.jobs()
    await swarm_nodes.tick(first)
    assert [_ledger().swarm(sid)["state"] for sid in sids] == ["closed", "closed"]
    assert swarm.spend_refusal(ours, stranger) is None and ours.swarms == {}


# (stage B round 1: the token's rotation is gone — a swarm lasts at most 47 h, inside the 48 h life of the token minted
# at its submit: test_swarm_phase3_r1.test_a_swarm_lasts_at_most_47_hours_the_life_of_the_token_minted_at_its_submit)


# ================================================================================================================
# 8. Ending: one function every close path goes through; release, abort, drain, the stop's question; the account
# ================================================================================================================

def _ended_by_id(w, native: str, sid: str) -> None:
    assert w.sched.calls("qdel") == [["qdel", native]], w.sched.calls("qdel")
    assert w.sched.job(native)["state"] == "CANCELLED"
    assert _ledger().swarm(sid)["state"] in ("closing", "closed")


async def test_the_users_close_command_ends_the_job_and_prints_the_qdel_it_ran(tmp_path, monkeypatch):
    from hpc_bridge import confirm

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    said: list[str] = []
    ok = confirm.close(out.swarm.swarm_id, say=said.append,
                       run_login=lambda cmd: w.login.submit(cmd).result().stdout)   # over the swarm's endpoint
    assert ok is True
    assert any(f"qdel {out.job.native_id}" in s for s in said), said
    assert not any("nothing of it was submitted" in s for s in said), said
    _ended_by_id(w, out.job.native_id, out.swarm.swarm_id)


async def test_when_close_cannot_reach_the_endpoint_the_swarm_stays_closing_and_says_what_to_run(tmp_path,
                                                                                                 monkeypatch):
    from hpc_bridge import confirm

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)

    def offline(cmd):
        raise RuntimeError("the endpoint is offline")

    said: list[str] = []
    ok = confirm.close(out.swarm.swarm_id, say=said.append, run_login=offline)
    assert ok is False, said
    text = "\n".join(said)
    assert f"qdel {out.job.native_id}" in text and "dead-man" in text and "60" in text, text
    assert _ledger().swarm(out.swarm.swarm_id)["state"] == "closing"
    assert swarm_job(w)["state"] == "RUNNING" and w.sched.calls("qdel") == []


async def test_a_confirmation_that_no_longer_verifies_ends_the_job(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    g.signed.clear()                                                           # Globus no longer vouches for it
    got = await _as(w.app, COORD, "open_swarm", swarm_id=out.swarm.swarm_id)
    assert got.phase == "refused", got
    from hpc_bridge import swarm_nodes
    await swarm_nodes.tick(w.app)                                      # (stage B r2) the loop ends what is owed
    _ended_by_id(w, out.job.native_id, out.swarm.swarm_id)


async def test_the_in_process_deadline_ends_the_job(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    w.app.swarms[out.swarm.swarm_id]["deadline_at"] = time.time() - 1          # its verified time is up
    await _as(w.app, W1, "ensure_endpoint_up", shape="compute", confirm_spend=True)   # roles are read (_held)
    from hpc_bridge import swarm_nodes
    await swarm_nodes.tick(w.app)                                      # (stage B r2) the loop ends what is owed
    _ended_by_id(w, out.job.native_id, out.swarm.swarm_id)


async def test_the_ledgers_sweep_of_lapsed_swarms_ends_their_jobs(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    con = sqlite3.connect(_ledger().path)
    con.execute("update swarm_confirm set iat = iat - 5 * 3600 where swarm_id = ?", (out.swarm.swarm_id,))   # 4 h
    con.commit()
    con.close()
    await _ask(w, agents=2)                                                    # any ask sweeps the lapsed ones
    from hpc_bridge import swarm_nodes
    await swarm_nodes.tick(w.app)                                      # (stage B r2) the loop ends what is owed
    _ended_by_id(w, out.job.native_id, out.swarm.swarm_id)


async def test_a_swarm_is_closing_until_the_scheduler_lists_its_job_no_more(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    w.sched.knob(cancel_lag=3)                                                 # qdel'd, still exiting a while
    first = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert first.status == "draining", first
    assert _ledger().swarm(sid)["state"] == "closing"
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.state == "closing", st.swarm
    final = first
    for _ in range(6):
        final = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
        if final.status == "down":
            break
    assert final.status == "down" and _ledger().swarm(sid)["state"] == "closed", final
    assert w.sched.calls("qdel") == [["qdel", out.job.native_id]]            # one qdel, then reads


async def test_a_released_node_is_free_still_billed_and_named(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    got = await _assign(w, sid, "w1")
    rel = await _as(w.app, W1, "cancel", id=got.handle)                        # the holder gives it back (drain)
    assert rel.status == "down", rel
    assert rel.blocks_left and rel.blocks_left[0].job_id == out.job.native_id
    assert "free" in (rel.notice or "") and "billed" in (rel.notice or "")
    st = await _as(w.app, COORD, "status", id=sid)
    node = next(n for n in st.swarm.nodes if n.node == got.node.node)
    assert node.state == "free" and node.worker is None and node.handle is None
    assert swarm_job(w)["state"] == "RUNNING"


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
    w.exchange.tick()
    assert _settle(lambda: _job_ended(w))                                     # the lead exited: the job ended
    final = await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert final.status == "down", final


@pytest.mark.slow
async def test_a_stop_asks_first_names_the_swarm_and_changes_nothing(tmp_path, monkeypatch):
    from hpc_bridge import server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    ask = await _as(w.app, COORD, "stop_endpoint")
    assert ask.status == "needs_confirmation", ask
    assert [s.swarm_id for s in ask.swarms] == [sid] and not any(j.job_id == out.job.job_id for j in ask.jobs)
    assert 'swarms="cancel"' in (ask.notice or "") and 'swarms="keep"' in (ask.notice or "")
    assert w.sched.calls("qdel") == [] and _ledger().swarm(sid)["state"] == "open"
    keep = await server._stop_endpoint(w.app, swarms="keep")
    assert keep.status == "draining" and sid in (keep.notice or ""), keep      # never down while it can bill
    assert w.sched.calls("qdel") == []
    stop = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")
    assert stop.status in ("down", "draining") and w.sched.calls("qdel") == [["qdel", out.job.native_id]], stop


async def test_teardown_asks_too_and_says_keep_leaves_only_the_dead_man_switch(tmp_path, monkeypatch):
    from hpc_bridge import server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    ask = await server._teardown_endpoint(w.app)
    assert ask.status == "needs_confirmation" and [s.swarm_id for s in ask.swarms] == [sid], ask
    assert 'swarms="keep"' in (ask.notice or "") and "dead-man" in (ask.notice or "")   # keep: no lifecycle channel
    assert w.sched.calls("qdel") == [] and _ledger().swarm(sid)["state"] == "open"


def _buckets(n) -> float:
    return n.busy_node_hours + n.held_node_hours + n.free_node_hours + n.starting_node_hours + n.lost_node_hours


async def test_every_billed_node_hour_is_busy_held_or_free_per_node_and_per_worker(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    a1, a2 = await _assign(w, sid, "w1"), await _assign(w, sid, "w2")
    await _on(w, W2, a2.handle, "echo idle")
    assert (await _on(w, W1, a1.handle, "sleep 600")).phase == "running"
    w.clock.advance(1800)
    await swarm_nodes.tick(w.app)
    await _as(w.app, COORD, "cancel", id=a2.handle, mode="abort")              # w2's node back to the pool
    w.clock.advance(1800)
    await swarm_nodes.tick(w.app)
    st = (await _as(w.app, COORD, "status", id=sid)).swarm
    by = {n.node: n for n in st.nodes}
    assert by[a1.node.node].busy_node_hours == pytest.approx(1.0, abs=0.02)
    n2 = by[a2.node.node]
    assert n2.held_node_hours == pytest.approx(0.5, abs=0.02) and n2.free_node_hours == pytest.approx(0.5, abs=0.02)
    rest = [n for i, n in by.items() if i not in (a1.node.node, a2.node.node)]
    assert all(n.free_node_hours == pytest.approx(1.0, abs=0.02) for n in rest)
    assert st.billed_node_hours == pytest.approx(4.0, abs=0.05)                # 4 nodes × 1 h since stime
    assert sum(_buckets(n) for n in st.nodes) == pytest.approx(st.billed_node_hours, abs=0.05)
    workers = {x.worker: x for x in st.workers}
    assert workers["w1"].busy_node_hours == pytest.approx(1.0, abs=0.02)
    assert workers["w2"].held_node_hours == pytest.approx(0.5, abs=0.02)
    for n in w.exchange.nodes.values():
        n.act("reset", {})


def test_a_clock_set_back_costs_a_node_none_of_its_seconds(tmp_path):
    from hpc_bridge.ledger import Ledger

    led, sid = Ledger.open(tmp_path / "state"), "swm-0000000000aa"
    led.add_swarm_nodes(sid, job_row(led, "4242"), 1)
    set_node(led, sid, 0, state="free", acct_at=1_000.0)
    for now in (1_050.0, 1_100.0, 1_040.0, 1_090.0, 1_140.0):                 # 100 s, set back by 60 s, 100 s more
        led.accrue_swarm(sid, now)
    assert led.swarm_slices(sid)[0]["free_s"] == 200.0


def test_a_swarms_accounting_is_one_transaction_whatever_its_size(tmp_path):
    """Each tick accounts every node on the event loop: with a transaction a node, and one more for a held node's
    handle, 200 nodes took 400. The buckets are those of a node at a time."""
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    kinds = [(s, r, at) for s in ("starting", "free", "assigned", "draining", "lost", "refused", "ended")
             for r in (0, 2) for at in (1_000.0, 1_030.5, None)]
    bucket = {"free": "free_s", "starting": "starting_s", "lost": "lost_s", "refused": "lost_s"}
    led, sid = Ledger.open(tmp_path / "state"), "swm-000000000200"
    led.add_swarm_nodes(sid, job_row(led, "4242"), 200)
    led.add_swarm_nodes("swm-other", job_row(led, "4243"), 1)
    set_node(led, "swm-other", 0, state="free", acct_at=1_000.0)
    for i in range(200):
        state, running, at = kinds[i % len(kinds)]
        # five nodes in a row share a handle, so each handle holds busy nodes and idle ones; one node names none
        handle = f"hnd-{i // 5:012x}" if state in ("assigned", "draining") and i != 6 else None
        set_node(led, sid, i, state=state, running=running, acct_at=at, handle=handle, busy_s=float(i),
                              held_s=None if i % 2 else 1.5)
        led._con.execute("insert or ignore into swarm_handle (handle, swarm_id, idx, worker, assigned_at, busy_s) "
                         "values (?,?,?,'w',0,7)", (f"hnd-{i // 5:012x}", sid, i))
    nodes = {n["slice_id"]: n for n in led.swarm_slices(sid)}
    handles = {h["handle"]: h for h in led.swarm_handles(sid)}
    now = 1_060.0
    for n in nodes.values():
        if n["acct_at"] is None or n["state"] == "ended":
            continue
        dt = now - n["acct_at"]
        key = bucket.get(n["state"]) or ("busy_s" if n["running"] else "held_s")
        n.update({"acct_at": now, key: (n[key] or 0.0) + dt})
        if n["handle"]:
            handles[n["handle"]][key] = (handles[n["handle"]][key] or 0.0) + dt
    said: list[str] = []
    led._con.set_trace_callback(said.append)
    swarm_nodes.accrue(led, sid, now)
    led._con.set_trace_callback(None)
    assert [s for s in said if s.startswith(("begin", "commit"))] == ["begin immediate", "commit"]
    assert {n["slice_id"]: n for n in led.swarm_slices(sid)} == nodes
    assert {h["handle"]: h for h in led.swarm_handles(sid)} == handles
    assert len({n["handle"] for n in nodes.values()}) > 10 and led.swarm_slices("swm-other")[0]["free_s"] == 0
    # nothing to account: nothing written
    led.add_swarm_nodes("swm-queued", job_row(led, "4244"), 4)
    set_node(led, "swm-queued", 0, state="ended", acct_at=1_000.0)
    before = led._con.total_changes
    swarm_nodes.accrue(led, "swm-queued", now)
    assert led._con.total_changes == before


@pytest.mark.slow
async def test_a_node_whose_counterpart_never_came_up_or_went_silent_is_still_billed_in_full(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    for mod in (swarm_sched, swarm_nodes):   # each call to the silent node waits out its timeout in real time (30 ticks)
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 0.05)
    _node_env(w, monkeypatch)
    out = await _open(w, g)
    sid = out.swarm.swarm_id
    w.exchange.start(w, skip=(3,))                                             # node 3's counterpart never comes up
    await swarm_nodes.tick(w.app)
    w.exchange.dead.add(w.exchange.by_node(2).id)                              # node 2's goes silent
    for i in range(30):                                                        # 30 minutes, a tick a minute
        w.clock.advance(60)
        if i % 10 == 0:
            await _as(w.app, COORD, "status", id=sid)
        w.exchange.tick()
        await swarm_nodes.tick(w.app)
    st = (await _as(w.app, COORD, "status", id=sid)).swarm
    by = {n.node: n for n in st.nodes}
    assert by[3].state == "starting" and by[3].starting_node_hours == pytest.approx(0.5, abs=0.02)
    assert by[2].state == "lost" and by[2].lost_node_hours > 0.4
    assert st.billed_node_hours == pytest.approx(2.0, abs=0.05)                # from the scheduler's stime
    assert sum(_buckets(n) for n in st.nodes) == pytest.approx(st.billed_node_hours, abs=0.05)


async def test_a_worker_sees_only_its_own_node(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h1 = (await _assign(w, sid, "w1")).handle
    await _on(w, W1, h1, "echo bind")
    await _assign(w, sid, "w2")
    mine = await _as(w.app, W1, "status", id=sid)
    assert [n.handle for n in mine.swarm.nodes] == [h1], mine.swarm.nodes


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
# 9. While its swarm is open, the coordinator's other billed paths are refused (the user's ruling, 2026-12-02)
# ================================================================================================================

_SPEND = [
    ("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True}),
    ("submit_job", {"command": "echo hi", "walltime": "00:10:00", "partition": "capacity", "confirm_spend": True,
                    "envelope": {"deadline_hours": 1, "cap": 100}}),
    ("run_batch", {"command": "echo {n}", "rows": [{"n": 1}], "task_walltime_s": 60, "confirm_spend": True}),
    ("open_campaign", {"pool": {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300,
                                "partition": "capacity", "whole_node": True},
                       "envelope": {"deadline_hours": 1, "cap": 100}, "confirm_spend": True}),
    ("run_shell", {"command": "qsub job.sh", "shape": "login", "confirm_spend": True}),
]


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


async def test_while_its_swarm_is_open_the_coordinators_free_login_commands_still_run(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    got = await _as(w.app, COORD, "run_shell", command="echo free; qstat -Q >/dev/null 2>&1; true", shape="login")
    assert got.phase == "complete" and "free" in got.stdout, got
    assert len(_qsubs(w)) == 1
