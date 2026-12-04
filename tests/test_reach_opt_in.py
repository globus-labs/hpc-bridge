"""The reach tools are opt-in: HPC_BRIDGE_REACH=1, read once when the server starts (the user's decision of 2026-12-03,
from the 2026-12 code review).

Off, the default: the server registers the REPL tools alone, and run_shell, stop_endpoint and teardown_endpoint take
none of their reach-only parameters. Reach work another session left open (a batch, job, envelope, campaign, swarm or
handoff) is still named by connect_facility, stop_endpoint and teardown_endpoint, with how to manage it: restart with
HPC_BRIDGE_REACH=1. On, every tool is as before.

The unit tier's own `server.mcp` starts with reach on (conftest.py); these tests build servers of their own.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP

from hpc_bridge import config, server
from hpc_bridge.ledger import Owner
from tests.test_batch_phase2a import _confirmed, _new_session, world  # noqa: F401 - `world` is a fixture
from tests.test_restart_block_record import _connect, _server, _Slurm
from tests.test_server import _Ctx

REPL = {"ensure_endpoint_up", "authenticate", "complete_login", "complete_preauth", "list_facilities",
        "connect_facility", "stop_endpoint", "teardown_endpoint", "login_shell", "run_shell", "poll_task",
        "reset_session"}
REACH = {"run_batch", "submit_job", "status", "cancel", "export_handoff", "open_campaign", "open_swarm", "assign_node"}
# the REPL tools' reach-only parameters: a swarm's node and an envelope's yes; a stop's choices about reach work
REACH_PARAMS = {"run_shell": {"node", "confirm_spend"},
                "stop_endpoint": {"jobs", "handoffs", "campaigns", "swarms"},
                "teardown_endpoint": {"handoffs", "campaigns", "swarms"}}
_RESTART = "HPC_BRIDGE_REACH=1"


async def _tools(reach: bool) -> dict:
    srv = FastMCP("endpoint")
    server._register_tools(srv, reach=reach)
    return {t.name: t for t in await srv.list_tools()}


# ---- the tool surface --------------------------------------------------------------------------------------------


async def test_reach_off_registers_the_repl_tools_alone():
    assert set(await _tools(False)) == REPL


async def test_reach_on_registers_every_tool():
    assert set(await _tools(True)) == REPL | REACH


async def test_reach_off_hides_the_repl_tools_reach_only_parameters_and_their_words():
    off, on = await _tools(False), await _tools(True)
    for name, params in REACH_PARAMS.items():
        assert not params & set(off[name].inputSchema["properties"]), (name, off[name].inputSchema)
        assert params <= set(on[name].inputSchema["properties"]), (name, on[name].inputSchema)
    for t in off.values():   # an agent is never told of a tool it does not have
        for word in ("run_batch", "submit_job", "export_handoff", "open_campaign", "open_swarm", "assign_node",
                     "swarm", "envelope", "campaign"):
            assert word not in (t.description or ""), (t.name, word)


async def test_reach_off_leaves_the_other_repl_tools_as_they_are():
    off, on = await _tools(False), await _tools(True)
    for name in REPL - set(REACH_PARAMS):
        assert off[name].model_dump() == on[name].model_dump(), name


async def test_reach_off_saves_most_of_the_reach_tools_words():
    def chars(tools: dict) -> int:
        return sum(len(t.description or "") + len(str(t.inputSchema)) for t in tools.values())

    off, on = chars(await _tools(False)), chars(await _tools(True))
    assert on - off > 30_000, (off, on)   # the eight reach tools alone came to ~32K (measured 2026-12-04)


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


@pytest.mark.parametrize(("value", "count", "said"), [(None, 12, False), ("1", 20, False), ("maybe", 12, True)])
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


# ---- reach work another session left open, with reach off ----------------------------------------------------------


async def test_reach_off_stop_names_an_earlier_sessions_billing_job_and_how_to_manage_it(world):  # noqa: F811
    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    later = _new_session(world)                       # a new chat, its server started without reach
    assert later.reach is False
    st = await server.stop_endpoint(_Ctx(later))
    notice = st.notice or ""
    assert st.status == "needs_confirmation", st      # the stop still asks first and changes nothing …
    assert world.sched.calls("scancel") == []
    assert out.job.job_id in notice and out.job.native_id in notice, notice   # … names the job …
    assert _RESTART in notice and "restart" in notice, notice                 # … and how to manage it


async def test_reach_on_stop_answers_as_before(world):  # noqa: F811
    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    later = _new_session(world)
    later.reach = True
    st = await server.stop_endpoint_reach(_Ctx(later))
    assert st.status == "needs_confirmation" and 'jobs="cancel"' in (st.notice or ""), st
    assert _RESTART not in (st.notice or ""), st.notice


async def test_reach_off_stop_with_no_reach_work_says_nothing_of_reach(world):  # noqa: F811
    st = await server.stop_endpoint(_Ctx(world.app))
    assert st.status == "down", st
    assert "REACH" not in (st.notice or ""), st.notice


async def test_reach_off_teardown_names_open_reach_work_too(world, monkeypatch):  # noqa: F811
    await _confirmed(world.app, command="sleep 3600")
    later = _new_session(world)

    async def torn(app, *a, **k):
        return server.EndpointStatus(status="down", block_state="cold", notice="Torn down.")

    monkeypatch.setattr(server, "_teardown_endpoint", torn)
    st = await server.teardown_endpoint(_Ctx(later))
    assert st.notice.startswith("Torn down.") and _RESTART in st.notice and "job-" in st.notice, st.notice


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
    assert job in res.notice and _RESTART in res.notice, res.notice
    assert "Nothing is started or billed yet" not in res.notice, res.notice


async def test_reach_on_connect_answers_as_before(monkeypatch):
    app = _server(monkeypatch, _Slurm())
    app.reach = True
    _open_job(app)
    res, _ = await _connect(app)
    assert res.phase == "needs_account" and _RESTART not in res.notice, res.notice


async def test_reach_off_connect_with_no_reach_work_says_nothing_of_reach(monkeypatch):
    res, _ = await _connect(_server(monkeypatch, _Slurm()))
    assert res.phase == "needs_account" and "REACH" not in res.notice, res.notice
    assert "Nothing is started or billed yet" in res.notice
