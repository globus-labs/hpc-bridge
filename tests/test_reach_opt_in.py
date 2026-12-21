"""The reach tools that START reach work are opt-in: HPC_BRIDGE_REACH=1, read once when the server starts (the user's
decisions of 2026-12-03 and 2026-12-04, from the 2026-12 code review and its review).

Off, the default: the server does not register the tools that start a batch, a job, a campaign, a handoff or a swarm
(run_batch, submit_job, export_handoff, open_campaign, open_swarm, assign_node), and run_shell takes neither a swarm's
`node` nor an envelope's `confirm_spend` — a call that names one is refused, saying why. The tools that MANAGE reach work
stay, so any session can see and end what bills: status, cancel, and the stop's and teardown's jobs= / handoffs= /
campaigns= / swarms= answers. Reach work another session left open is named by connect_facility, stop_endpoint and
teardown_endpoint, with those tools. On, every tool is as before.

The unit tier's own `server.mcp` starts with reach on (conftest.py); these tests build servers of their own.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import config, handoff, server, swarm
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import Owner
from hpc_bridge.models import ShellOutcome
from tests.test_batch_phase2a import _confirmed, _new_session, world  # noqa: F401 - `world` is a fixture
from tests.test_restart_block_record import MEP_UUID, _connect, _mep_server, _server, _Slurm
from tests.test_server import _Ctx

REPL = {"ensure_endpoint_up", "authenticate", "complete_login", "complete_preauth", "list_facilities",
        "connect_facility", "stop_endpoint", "teardown_endpoint", "login_shell", "run_shell", "poll_task",
        "reset_session"}
MANAGE = {"status", "cancel"}                          # see and end reach work: always there
REPORT = {"report_issue"}                              # drafts a bug report for hpc-bridge itself: always there
START = {"run_batch", "submit_job", "export_handoff", "open_campaign", "open_swarm", "assign_node"}
HIDDEN_ARGS = {"confirm_spend", "node"}                # run_shell's: an envelope's yes, a swarm's node
_FLAG = "HPC_BRIDGE_REACH=1"


async def _tools(reach: bool) -> dict:
    srv = FastMCP("endpoint")
    server._register_tools(srv, reach=reach)
    return {t.name: t for t in await srv.list_tools()}


def _mcp(app, reach: bool) -> FastMCP:
    """A server as `hpc-bridge` starts one, bound to `app`: an agent's calls go through the MCP layer."""
    @asynccontextmanager
    async def life(_s):
        yield app

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=reach)
    return srv


# ---- the tool surface --------------------------------------------------------------------------------------------


async def test_reach_off_registers_the_repl_tools_and_the_tools_that_manage_reach_work():
    assert set(await _tools(False)) == REPL | MANAGE | REPORT


async def test_reach_on_registers_every_tool():
    assert set(await _tools(True)) == REPL | MANAGE | REPORT | START


async def test_reach_off_run_shell_takes_no_node_and_no_confirm_spend_nor_says_them():
    off, on = await _tools(False), await _tools(True)
    assert not set(off["run_shell"].inputSchema["properties"]) & HIDDEN_ARGS, off["run_shell"].inputSchema
    assert set(on["run_shell"].inputSchema["properties"]) >= HIDDEN_ARGS, on["run_shell"].inputSchema
    for word in ("`node`", "confirm_spend", "swarm", "envelope", "assign_node"):   # ("node" alone: the login node)
        assert word not in (off["run_shell"].description or ""), word


async def test_reach_off_leaves_every_other_tool_as_it_is():
    off, on = await _tools(False), await _tools(True)
    for name in set(off) - {"run_shell"}:
        assert off[name].model_dump() == on[name].model_dump(), name
    stop = set(off["stop_endpoint"].inputSchema["properties"])
    assert {"jobs", "handoffs", "campaigns", "swarms"} <= stop, stop   # a stop's answers about reach work: always


async def test_reach_off_saves_most_of_the_reach_tools_words():
    def chars(tools: dict) -> int:
        return sum(len(t.description or "") + len(json.dumps(t.inputSchema)) for t in tools.values())

    off, on = chars(await _tools(False)), chars(await _tools(True))
    assert on - off > 25_000, (off, on)   # the six starting tools alone came to ~28K (measured 2026-12-04)


# ---- the flag ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "on", " 1 "])
def test_a_truthy_flag_turns_reach_on(monkeypatch, capsys, value):
    monkeypatch.setenv("HPC_BRIDGE_REACH", value)
    assert config.reach() is True
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("value", [None, "", "0", "false", "no", "off", "OFF"])
def test_unset_or_falsy_leaves_reach_off_quietly(monkeypatch, capsys, value):
    if value is None:
        monkeypatch.delenv("HPC_BRIDGE_REACH", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_REACH", value)
    assert config.reach() is False
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("value", ["2", "maybe", "enabled"])
def test_an_invalid_flag_falls_back_to_off_and_says_so(monkeypatch, capsys, value):
    monkeypatch.setenv("HPC_BRIDGE_REACH", value)
    assert config.reach() is False
    err = capsys.readouterr().err
    assert "HPC_BRIDGE_REACH" in err and repr(value) in err and "off" in err, err


@pytest.mark.slow
@pytest.mark.parametrize(("value", "count", "said"), [(None, 15, False), ("1", 21, False), ("maybe", 15, True)])
def test_the_server_reads_the_flag_once_when_it_starts(value, count, said):
    """The real start: a fresh interpreter imports the server, as `hpc-bridge` does, and lists its tools."""
    env = {k: v for k, v in os.environ.items() if k != "HPC_BRIDGE_REACH"}
    if value is not None:
        env["HPC_BRIDGE_REACH"] = value
    env["PYTHONPATH"] = str(Path(server.__file__).resolve().parents[1])   # this tree's code, not another checkout's
    code = ("import asyncio; from hpc_bridge import server; "
            "print(len(asyncio.run(server.mcp.list_tools())))")
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode == 0, p.stderr
    assert int(p.stdout.strip().splitlines()[-1]) == count, p.stdout
    assert ("HPC_BRIDGE_REACH" in p.stderr) is said, p.stderr


# ---- what a reach-off server refuses, saying why ------------------------------------------------------------------


@pytest.mark.parametrize("args", [{"node": "hnd-0123456789ab"}, {"confirm_spend": True},
                                  {"node": "hnd-0123456789ab", "confirm_spend": True}])
async def test_reach_off_run_shell_refuses_node_and_confirm_spend_and_runs_nothing(monkeypatch, world, args):  # noqa: F811
    ran = []

    async def fake(command, ctx, session_id="default", shape="compute", confirm_spend=False, node=None):
        ran.append(command)
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0)

    monkeypatch.setattr(server, "run_shell_reach", fake)
    async with create_connected_server_and_client_session(_mcp(world.app, False)._mcp_server) as client:
        refused = await client.call_tool("run_shell", {"command": "nvidia-smi", **args})
        plain = await client.call_tool("run_shell", {"command": "hostname", "confirm_spend": False, "node": None})
    text = " ".join(getattr(c, "text", "") for c in refused.content)
    assert refused.isError and _FLAG in text and "Nothing ran" in text, text
    assert all(f"{a}=" in text for a in args), text
    assert not plain.isError and ran == ["hostname"], ran   # a default given explicitly is no reach use: it runs


async def test_reach_off_a_starting_tool_called_anyway_is_refused_naming_the_flag(world):  # noqa: F811
    async with create_connected_server_and_client_session(_mcp(world.app, False)._mcp_server) as client:
        r = await client.call_tool("submit_job", {"command": "sleep 60", "walltime": "00:10:00"})
    text = " ".join(getattr(c, "text", "") for c in r.content)
    assert r.isError and _FLAG in text and "submit_job" in text, text


# ---- reach work another session left open, with reach off -------------------------------------------------------


def _stale_pbs_job_elsewhere(app) -> str:
    """An earlier session's Jobs-mode job on ANOTHER facility, which no reach-off server reads again."""
    led = server.batch.ledger_of(app)
    led.add_envelope("env-0000000000bb", facility="polaris", account=None, unit="node-hours", cap=10.0,
                     deadline=time.time() + 3600, approved_by="an-earlier-session", owner=Owner.here())
    led.reserve_job("env-0000000000bb", "job-0000000000bb", session="an-earlier-session", worst_case=1.0,
                    native_id="4242.polaris-pbs", state="running")
    led.update_job("job-0000000000bb", scheduler="pbs", deadline=time.time() - 30 * 86400, walltime_s=3600)
    return "job-0000000000bb"


def _released(w) -> bool:
    return any("-O" in c for c in w.sched.calls("squeue"))


@pytest.mark.slow
async def test_reach_off_stop_keeps_another_facilitys_job_and_releases_this_sessions_block(world):  # noqa: F811
    """The review's wedge: a stop with a job it can never end from here. It asks nothing about it — there is nothing to
    choose (the stop-path branch's review round 2: it had offered jobs="cancel", which no call here can send) — and
    releases this session's block, naming the job and how it ends; jobs="keep" is still taken."""
    app = world.app
    assert app.reach is False
    jid = _stale_pbs_job_elsewhere(app)
    async with create_connected_server_and_client_session(_mcp(app, False)._mcp_server) as client:
        first = await client.call_tool("stop_endpoint", {})
        kept = await client.call_tool("stop_endpoint", {"jobs": "keep"})
    for out in (first, kept):
        st = out.structuredContent
        assert not out.isError and _released(world), st                  # this session's block: released
        # the job: named apart, still counted (#368: another facility's job no longer holds this stop from `down`)
        assert st["status"] == "down" and st["spend_stopped"] is True and st["jobs"] == [], st
        assert [j["job_id"] for j in st["jobs_elsewhere"]] == [jid] and "still counted" in st["notice"], st
        assert jid in st["notice"] and "connect_facility to polaris" in st["notice"], st


@pytest.mark.slow
async def test_reach_off_stop_names_open_reach_work_with_the_tools_that_manage_it(world):  # noqa: F811
    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    later = _new_session(world)                       # a new chat, its server started without reach
    st = await server.stop_endpoint(_Ctx(later))
    notice = st.notice or ""
    assert st.status == "needs_confirmation" and world.sched.calls("scancel") == [], st   # asks, changes nothing
    assert out.job.job_id in notice and out.job.native_id in notice, notice
    assert "status()" in notice and "cancel(" in notice, notice                 # the tools it has
    assert "only to start" in notice and _FLAG in notice, notice                # a restart: only to START new work


@pytest.mark.slow
async def test_reach_on_stop_answers_as_before(world):  # noqa: F811
    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    later = _new_session(world)
    later.reach = True
    st = await server.stop_endpoint(_Ctx(later))
    assert st.status == "needs_confirmation" and 'jobs="cancel"' in (st.notice or ""), st
    assert "REACH" not in (st.notice or ""), st.notice


async def test_reach_off_stop_with_no_reach_work_says_nothing_of_reach(world):  # noqa: F811
    st = await server.stop_endpoint(_Ctx(world.app))
    assert st.status == "down", st
    assert "REACH" not in (st.notice or ""), st.notice


@pytest.mark.slow
async def test_reach_off_teardown_names_open_reach_work_too(world, monkeypatch):  # noqa: F811
    await _confirmed(world.app, command="sleep 3600")
    later = _new_session(world)

    async def torn(app, *a, **k):
        return server.EndpointStatus(status="down", block_state="cold", notice="Torn down.")

    monkeypatch.setattr(server, "_teardown_endpoint", torn)
    st = await server.teardown_endpoint(_Ctx(later))
    assert st.notice.startswith("Torn down.") and "job-" in st.notice and "status()" in st.notice, st.notice


def _open_job(app, *, facility: str = "mine") -> str:
    """A running Jobs-mode job another session of a reach-on server left in the ledger."""
    led = app.ledger
    led.add_envelope("env-0000000000aa", facility=facility, account=None, unit="SU", cap=10.0,
                     deadline=time.time() + 3600, approved_by="an-earlier-session", owner=Owner.here())
    led.reserve_job("env-0000000000aa", "job-0000000000aa", session="an-earlier-session", worst_case=1.0,
                    native_id="77", state="running")
    return "job-0000000000aa"


async def test_reach_off_connect_names_open_reach_work_and_never_says_nothing_is_billed(monkeypatch):
    app = _server(monkeypatch, _Slurm())
    job = _open_job(app)
    res, _ = await _connect(app)
    assert res.phase == "needs_account", res
    assert job in res.notice and "status()" in res.notice and "only to start" in res.notice, res.notice
    assert "Nothing is started or billed yet" not in res.notice, res.notice


async def test_reach_on_connect_answers_as_before(monkeypatch):
    app = _server(monkeypatch, _Slurm())
    app.reach = True
    _open_job(app)
    res, _ = await _connect(app)
    assert res.phase == "needs_account" and "REACH" not in res.notice, res.notice


async def test_reach_off_connect_with_no_reach_work_says_nothing_of_reach(monkeypatch):
    res, _ = await _connect(_server(monkeypatch, _Slurm()))
    assert res.phase == "needs_account" and "REACH" not in res.notice, res.notice
    assert "Nothing is started or billed yet" in res.notice


async def test_reach_off_connect_to_a_facility_endpoint_names_its_handoff(monkeypatch):
    """The note is read once the facility endpoint is bound: a handoff is the bound endpoint's (handoff.live)."""
    seen = []

    def live(app, now=None):
        seen.append(app.state.endpoint_id)
        if app.state.endpoint_id != MEP_UUID:
            return []
        return [SimpleNamespace(ref=SimpleNamespace(handoff_id="hoff-0123456789ab", state="exported"))]

    monkeypatch.setattr(handoff, "live", live)
    app = _mep_server(monkeypatch)
    res = await server._connect_facility(app, "globus1")
    assert res.phase == "needs_account" and MEP_UUID in seen, (res, seen)
    assert "hoff-0123456789ab" in res.notice and "Nothing is started or billed yet" not in res.notice, res.notice


# ---- a swarm's coordinator, refused a billed start, with reach off ------------------------------------------------


def _open_swarm_of(app, coordinator: str) -> str:
    led = server.batch.ledger_of(app)
    sid = "swm-0000000000aa"
    led.ask_swarm(sid, facility="polaris", endpoint_id=None, root_id=None, coordinator=coordinator, identity="me",
                  terms={"coordinator": coordinator}, digest="d", owner=Owner.here())
    led.open_swarm(sid)
    return sid


@pytest.mark.parametrize("reach", [False, True])
def test_a_coordinators_refusal_names_only_the_tools_it_has(world, reach):  # noqa: F811
    world.app.reach = reach
    sid = _open_swarm_of(world.app, "ag-coordinator")
    got = swarm.spend_refusal(world.app, Agent(id="ag-coordinator"))
    assert got is not None and got[0] == "swarm_open", got
    assert sid in got[1] and f'cancel("{sid}")' in got[1], got
    if reach:
        assert "assign_node" in got[1] and "run_shell(node=" in got[1], got
    else:
        assert "assign_node" not in got[1] and "node=" not in got[1], got
        assert f"hpc-bridge close {sid}" in got[1] and _FLAG in got[1], got
