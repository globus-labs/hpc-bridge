"""One way to say which agent calls, across harnesses (hpc_bridge.agents; hooks/agent_stamp.py; vault
`Planned/Agent swarms.md` §5).

What it is: `agents.resolve` reads, in order, a harness's own MCP `_meta` (Antigravity's keys; Codex's `threadId` /
`sessionId`, only beside its `x-codex-turn-metadata`), else the STAMP a harness hook writes into the arguments
(`_hpcb_agent`, `_hpcb_root`), else the implicit agent. The server takes the stamp off in its outermost tool-call
wrapper, so no tool, journal line or headline sees it. The main agent (a stamp with an empty agent and a root: Claude
Code's main thread) keeps the implicit agent's shell, and has a name (`main:<root>`), so it may coordinate a swarm of
the agents of its root. Each agent has its own shell and busy guard; the spend yes is the conversation's (the user's
ruling of 2026-12-20): one any agent of a root relays covers every agent of it. The plugin's hook (`hooks/agent_stamp.py`, run by `hooks/agent-stamp.sh`) always
writes both keys for hpc-bridge's tools, touches no other tool, and fails open.

All ids are synthetic.
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest
from mcp.server.fastmcp import Context, FastMCP

from hpc_bridge import agents
from tests.swarm_world import BASH, HOSTS, pbs_world
from tests.test_swarm_phase2 import _Ctx, _fake_globus, _rows, _sessions, _user_confirms, _warm

ROOT_DIR = Path(__file__).resolve().parents[1]
HOOKS = ROOT_DIR / "hooks"
SESSION = "sess-0000-0000-synthetic-root"        # the harness's session: the root every agent of it shares
SUB1, SUB2 = "a00000000000000a1", "a00000000000000a2"   # two subagents' ids
AG_AGENT, AG_ROOT = "antigravity.google/conversation_id", "antigravity.google/root_conversation_id"
PLUGIN_TOOL = "mcp__plugin_hpc-bridge_endpoint__{}"


def _stamp(agent: str, root: str = SESSION) -> dict:
    return {"_hpcb_agent": agent, "_hpcb_root": root}


def _resolve(meta: dict | None = None, stamp: dict | None = None) -> agents.Agent:
    with agents.stamped(stamp):
        return agents.resolve(_Ctx(object(), meta))


# ================================================================================================================
# 1. The resolver: _meta, then the stamp, then the implicit agent
# ================================================================================================================

def test_a_harness_meta_id_beats_a_stamped_one():
    a = _resolve({AG_AGENT: "conv-0001", AG_ROOT: "root-0001"}, _stamp(SUB1))
    assert (a.id, a.root, a.main) == ("conv-0001", "root-0001", False)


def test_codex_keys_are_read_only_beside_its_turn_metadata():
    bare = {"threadId": "thread-0001", "sessionId": "session-0001"}
    assert _resolve(bare) == agents.IMPLICIT                      # unprefixed keys alone: anyone's, never read
    assert _resolve(bare, _stamp(SUB1)).id == SUB1                # so a stamp decides
    a = _resolve({**bare, "x-codex-turn-metadata": {"turn": 1}}, _stamp(SUB1))
    assert (a.id, a.root) == ("thread-0001", "session-0001")      # beside it: the harness's own, before any stamp
    root_only = _resolve({"sessionId": "session-0001", "x-codex-turn-metadata": {}})
    assert (root_only.id, root_only.root, root_only.name) == ("", "session-0001", "")


def test_codexs_root_thread_is_the_main_agent():
    """Codex's root thread's sessionId is its own threadId (codex-rs core session.rs): it is the main agent — the
    implicit agent's shell, its conversation's yes —, so a one-agent Codex session keeps `sessions/default`."""
    root = _resolve({"threadId": "thread-root-0001", "sessionId": "thread-root-0001", "x-codex-turn-metadata": {}})
    assert (root.id, root.root, root.main, root.name) == ("", "thread-root-0001", True, "main:thread-root-0001")
    assert root.session("default") == "default"
    child = _resolve({"threadId": "thread-child-0002", "sessionId": "thread-root-0001", "x-codex-turn-metadata": {}})
    assert (child.id, child.root, child.main) == ("thread-child-0002", "thread-root-0001", False)


def test_a_stamp_names_a_subagent_and_the_main_agent():
    sub = _resolve(stamp=_stamp(SUB1))
    assert (sub.id, sub.root, sub.implicit, sub.name) == (SUB1, SESSION, False, SUB1)
    main = _resolve(stamp=_stamp(""))
    assert (main.id, main.root, main.main, main.implicit) == ("", SESSION, True, True)
    assert main.name == f"main:{SESSION}"
    assert main.session("default") == "default" and main.session("build") == "build"   # the implicit agent's shell
    assert not main.foreign("default")


def test_a_meta_root_alone_still_names_no_agent_and_a_stamp_then_decides():
    a = _resolve({AG_ROOT: "root-0001"})
    assert (a.id, a.root, a.name) == ("", "root-0001", "")        # as before: implicit, no name
    stamped = _resolve({AG_ROOT: "root-0001"}, _stamp(SUB2))
    assert (stamped.id, stamped.root) == (SUB2, "root-0001")      # the harness's root wins over the stamped one
    codex = _resolve({"sessionId": "session-0001", "x-codex-turn-metadata": {}}, _stamp(""))
    assert (codex.id, codex.root, codex.main) == ("", "session-0001", True)


@pytest.mark.parametrize("stamp", [
    {}, {"_hpcb_root": SESSION}, {"_hpcb_agent": ""}, {"_hpcb_agent": 7, "_hpcb_root": SESSION},
    {"_hpcb_agent": "", "_hpcb_root": ""}, {"_hpcb_agent": None, "_hpcb_root": SESSION},
    {"_hpcb_agent": "x" * 300, "_hpcb_root": SESSION}, {"_hpcb_agent": "", "_hpcb_root": ["a"]},
    {"_hpcb_agent": f"main:{SESSION}", "_hpcb_root": SESSION},   # reserved: the server derives main names
    {"_hpcb_agent": f"root:{SESSION}"},                          # reserved: a conversation's consent key
    {"_hpcb_agent": f"root:{SESSION}", "_hpcb_root": SESSION},
])
def test_a_malformed_stamp_is_the_implicit_agent(stamp):
    assert _resolve(stamp=stamp) == agents.IMPLICIT


def test_nothing_at_all_is_the_implicit_agent_with_no_name():
    for ctx in (_Ctx(object()), _Ctx(object(), with_meta=False), _Ctx(object(), {"progressToken": 3}), object()):
        a = agents.resolve(ctx)
        assert a == agents.IMPLICIT and a.name == "" and a.implicit


def test_nothing_is_remembered_between_calls():
    """Review round 2: no conversation is learnt. Each call names its agent, or none: an unstamped call after stamped
    ones is the implicit agent, and a stamp naming another root is that root's, never a stale one's."""
    from types import SimpleNamespace

    app = SimpleNamespace()
    with agents.stamped(_stamp("", "sess-earlier-0001")):
        assert agents.resolve(_Ctx(app)).name == "main:sess-earlier-0001"
    assert agents.resolve(_Ctx(app)) == agents.IMPLICIT
    with agents.stamped(_stamp("")):
        assert agents.resolve(_Ctx(app)).name == f"main:{SESSION}"


def test_the_stamp_holds_only_while_its_call_runs():
    with agents.stamped(_stamp(SUB1)):
        assert agents.resolve(_Ctx(object())).id == SUB1
    assert agents.resolve(_Ctx(object())) == agents.IMPLICIT


def test_take_stamp_takes_the_two_keys_off_and_leaves_the_rest():
    args = {"command": "hostname", "_hpcb_agent": SUB1, "_hpcb_root": SESSION}
    clean, got = agents.take_stamp(args)
    assert clean == {"command": "hostname"} and got == _stamp(SUB1)
    assert args == {"command": "hostname", **_stamp(SUB1)}        # the caller's dict untouched
    plain = {"command": "hostname"}
    assert agents.take_stamp(plain) == (plain, None) and agents.take_stamp(plain)[0] is plain
    assert agents.take_stamp(None) == (None, None)


# ================================================================================================================
# 2. The server: the stamp off before validation, the journal, a headline or a tool sees it
# ================================================================================================================

def _probe_server(*, stamp: bool) -> tuple[FastMCP, list]:
    """A one-tool server that records what its tool received and who the resolver says called."""
    from hpc_bridge import server

    seen: list = []
    srv = FastMCP("probe")

    def probe(ctx: Context, note: str = "") -> str:
        seen.append({"note": note, "agent": agents.resolve(ctx)})
        return "ok"

    srv.add_tool(probe)
    if stamp:
        server._install_journal(srv)
        server._install_agent_stamp(srv)
    return srv, seen


async def test_without_the_wrapper_fastmcp_drops_an_unknown_key_unsaid():
    """Why the stamp must come off outermost: FastMCP neither refuses nor passes on a key its schema lacks — so the
    tool never sees it, and nothing would tell the resolver."""
    srv, seen = _probe_server(stamp=False)
    await srv._tool_manager.call_tool("probe", {"note": "n1", **_stamp(SUB1)}, context=_Ctx(object()))
    assert seen == [{"note": "n1", "agent": agents.IMPLICIT}]


async def test_the_stamp_reaches_the_resolver_and_never_the_tool_or_the_journal(tmp_path, monkeypatch):
    journal = tmp_path / "journal.jsonl"
    monkeypatch.setenv("HPC_BRIDGE_JOURNAL", str(journal))
    srv, seen = _probe_server(stamp=True)
    tm = srv._tool_manager
    await tm.call_tool("probe", {"note": "sub", **_stamp(SUB1)}, context=_Ctx(object()))
    await tm.call_tool("probe", {"note": "main", **_stamp("")}, context=_Ctx(object()))
    await tm.call_tool("probe", {"note": "none"}, context=_Ctx(object()))
    assert [(s["note"], s["agent"].id, s["agent"].root, s["agent"].name) for s in seen] == [
        ("sub", SUB1, SESSION, SUB1), ("main", "", SESSION, f"main:{SESSION}"), ("none", "", None, "")]
    rows = [json.loads(x) for x in journal.read_text().splitlines()]
    assert [r["args"] for r in rows] == [{"note": "sub"}, {"note": "main"}, {"note": "none"}]
    assert "_hpcb_" not in journal.read_text()
    assert rows[0]["agent"] == {"id": SUB1, "root": SESSION, "name": SUB1}
    assert rows[1]["agent"] == {"id": "", "root": SESSION, "name": f"main:{SESSION}"}
    assert "agent" not in rows[2]                                  # a one-agent journal line, as before


def test_the_stamp_wrapper_is_the_servers_outermost():
    from hpc_bridge import server

    assert server.mcp._tool_manager.call_tool.__qualname__.startswith("_install_agent_stamp.")


async def _call(app, tool: str, caller: str | None = None, *, root: str = SESSION, **args):
    """One call through the real server's tool manager, stamped as the plugin's hook stamps it (`caller` "": the main
    agent; an id: a subagent; None: no stamp at all), in conversation `root` (the harness's session)."""
    from hpc_bridge import server

    if caller is not None:
        args = {**args, **_stamp(caller, root)}
    return await server.mcp._tool_manager.call_tool(tool, args, context=_Ctx(app, None))


async def test_the_main_agent_keeps_the_one_agent_shell_whether_stamped_or_not():
    app, made = _warm()
    assert (await _call(app, "run_shell", None, command="pwd", shape="login")).phase == "complete"
    assert (await _call(app, "run_shell", "", command="pwd", shape="login")).phase == "complete"
    assert (await _call(app, "run_shell", "", command="pwd", shape="login", session_id="build")).phase == "complete"
    assert _sessions(made) == ["default", "default", "build"]   # one shell: a missed stamp changes nothing there


async def test_a_subagent_uses_the_main_threads_confirmed_block_with_no_question():
    """The yes is the conversation's (the user's ruling of 2026-12-20): the main thread's covers its subagents; an
    agent of another conversation, and a call that names none, are still asked. The shells stay per agent."""
    app, made = _warm(confirmed=False)
    assert (await _call(app, "ensure_endpoint_up", "", confirm_spend=True)).status == "up"   # the main thread's yes
    for caller in (SUB1, SUB2):
        out = await _call(app, "run_shell", caller, command="echo hi")
        assert out.phase == "complete", out                        # no needs_confirmation
        assert (await _call(app, "ensure_endpoint_up", caller)).status == "up"
    dirs = _sessions(made)
    assert len(dirs) == 2 and "default" not in dirs and dirs[0] != dirs[1], dirs
    sent = sum(len(r.commands) for r in made)
    other = await _call(app, "run_shell", SUB1, root="sess-1111-other-conversation", command="echo hi")
    assert other.phase == "needs_confirmation", other              # another conversation: its own yes
    nameless = await _call(app, "run_shell", None, command="echo hi")
    assert nameless.phase == "needs_confirmation", nameless        # no stamp, no root: its own yes
    assert sum(len(r.commands) for r in made) == sent


async def test_a_new_conversation_is_asked_again_and_told_why():
    """A /clear (or /resume) is a new root: its agents are asked for their own yes, with a notice that does not call
    the user's own earlier conversation another's. The old conversation's agents keep theirs."""
    app, _made = _warm(confirmed=False)
    assert (await _call(app, "ensure_endpoint_up", "", confirm_spend=True)).status == "up"        # S1's main thread
    again = await _call(app, "run_shell", "", root="sess-2222-after-clear", command="echo hi")    # S2's main thread
    assert again.phase == "needs_confirmation", again
    assert "given before this conversation began, or outside it" in (again.notice or ""), again.notice
    assert (await _call(app, "run_shell", SUB1, command="echo hi")).phase == "complete"            # S1's subagent


async def test_a_session_with_no_stamps_behaves_as_before():
    app, made = _warm(confirmed=False)
    assert (await _call(app, "run_shell", None, command="echo hi")).phase == "needs_confirmation"
    assert (await _call(app, "ensure_endpoint_up", None, confirm_spend=True)).status == "up"
    with agents.stamped(None):
        assert agents.resolve(_Ctx(app)) == agents.IMPLICIT
    assert (await _call(app, "run_shell", None, command="echo hi")).phase == "complete"
    assert set(_sessions(made)) == {"default"}


async def test_each_agent_keeps_its_own_busy_guard():
    app, _made = _warm(pending=True)
    first = await _call(app, "run_shell", SUB1, command="sleep 600", shape="login")
    assert first.phase == "running", first
    for caller in (SUB2, ""):
        other = await _call(app, "run_shell", caller, command="hostname", shape="login")
        assert other.phase == "running" and other.task_id != first.task_id, other   # sent, not refused as busy
    again = await _call(app, "run_shell", SUB1, command="hostname", shape="login")
    assert again.phase == "failed" and "still has a task running" in (again.notice or ""), again


@pytest.mark.slow
async def test_an_envelopes_yes_is_shared_within_the_conversation(tmp_path, monkeypatch):
    from tests.test_swarm_phase2 import _world

    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    a = await _call(w.app, "submit_job", "", command="echo a", walltime="00:10:00",
                    envelope={"deadline_hours": 2, "cap": 100}, confirm_spend=True)
    assert a.phase not in ("needs_confirmation", "refused"), a
    sub = await _call(w.app, "submit_job", SUB1, command="echo s", walltime="00:10:00")
    assert sub.phase not in ("needs_confirmation", "refused"), sub    # the main thread's envelope yes covers it
    other = await _call(w.app, "submit_job", SUB2, root="sess-1111-other-conversation", command="echo o",
                        walltime="00:10:00")
    assert other.phase == "needs_confirmation" and other.reason == "envelope_other_agent", other


async def test_a_one_agent_codex_session_keeps_the_default_shell_and_its_own_yes():
    """Review round 1: Codex names its root thread in `_meta` (threadId = sessionId); that thread is the main agent,
    so a one-agent Codex session runs in `sessions/default` and its yes covers its own calls, as before."""
    from hpc_bridge import server

    root = "thread-root-0001"
    meta = {"threadId": root, "sessionId": root, "x-codex-turn-metadata": {"turn": 1}}
    app, made = _warm(confirmed=False)

    async def call(tool, **args):
        return await server.mcp._tool_manager.call_tool(tool, args, context=_Ctx(app, meta))

    assert (await call("run_shell", command="pwd", shape="login")).phase == "complete"
    assert (await call("run_shell", command="echo hi")).phase == "needs_confirmation"
    assert (await call("ensure_endpoint_up", confirm_spend=True)).status == "up"
    assert (await call("run_shell", command="echo hi")).phase == "complete"
    assert set(_sessions(made)) == {"default"}


async def test_a_model_typed_stamp_never_reaches_a_tool_through_the_real_server(tmp_path, monkeypatch):
    journal = tmp_path / "journal.jsonl"
    monkeypatch.setenv("HPC_BRIDGE_JOURNAL", str(journal))
    app, _made = _warm()
    out = await _call(app, "run_shell", SUB1, command="pwd", shape="login")
    assert out.phase == "complete", out
    assert "_hpcb_" not in journal.read_text() and "_hpcb_" not in (out.summary or "")
    assert json.loads(journal.read_text().splitlines()[-1])["agent"]["id"] == SUB1


# ================================================================================================================
# 3. A swarm from a harness that names its agents only by the stamp (Claude Code: the main thread coordinates)
# ================================================================================================================

SHARED = {"agents": 2, "walltime": "02:00:00", "queue": "capacity"}


@pytest.mark.slow
@pytest.mark.skipif(BASH is None, reason="needs bash")
async def test_a_swarm_with_stamped_ids_opens_assigns_and_keeps_its_refusals(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _clocked, _node_env

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    none = await _call(w.app, "open_swarm", None, **SHARED)       # no stamp: one agent, as before
    assert none.phase == "refused" and none.reason == "one_agent", none
    ask = await _call(w.app, "open_swarm", "", **SHARED)           # the main agent asks: no one_agent
    assert ask.phase == "needs_confirmation", ask
    sid = ask.swarm.swarm_id
    assert ask.terms.coordinator == f"main:{SESSION}" and ask.swarm.coordinator == f"main:{SESSION}"
    assert _rows("swarm", id=sid)[0]["root_id"] == SESSION
    assert _user_confirms(g, sid).ok
    worker_collect = await _call(w.app, "open_swarm", SUB1, swarm_id=sid)
    assert worker_collect.phase == "refused" and worker_collect.reason == "swarm_worker", worker_collect
    opened = await _call(w.app, "open_swarm", "", swarm_id=sid)
    assert opened.phase == "open", opened
    w.exchange.start(w, hosts=HOSTS[: opened.terms.nodes_per_job])
    await swarm_nodes.tick(w.app)

    by_worker = await _call(w.app, "assign_node", SUB1, swarm_id=sid, worker="w2")
    assert by_worker.phase == "refused" and by_worker.reason == "swarm_worker", by_worker
    h1 = (await _call(w.app, "assign_node", "", swarm_id=sid, worker="w1")).handle
    h2 = (await _call(w.app, "assign_node", "", swarm_id=sid, worker="w2")).handle
    mine = await _call(w.app, "run_shell", SUB1, command="echo mine", node=h1)
    assert mine.phase == "complete" and "mine" in mine.stdout, mine
    sent = len(w.exchange.calls)
    other = await _call(w.app, "run_shell", SUB2, command="hostname", node=h1)
    assert other.phase == "refused" and other.reason == "not_your_node", other
    nameless = await _call(w.app, "run_shell", None, command="hostname", node=h1)
    assert nameless.phase == "refused" and nameless.reason == "not_your_node", nameless
    spoof = await _call(w.app, "run_shell", "main:" + SESSION + "x", command="hostname", node=h1)
    assert spoof.phase == "refused" and spoof.reason == "not_your_node", spoof
    assert len(w.exchange.calls) == sent                            # nothing reached the counterpart
    assert (await _call(w.app, "run_shell", SUB2, command="echo two", node=h2)).phase == "complete"

    spend = await _call(w.app, "ensure_endpoint_up", SUB1, confirm_spend=True)
    assert spend.status == "refused" and spend.reason == "swarm_worker", spend
    block = await _call(w.app, "run_shell", SUB1, command="echo x")      # the session's block: a shared yes or not
    assert block.phase == "refused" and block.reason == "swarm_worker", block
    again = await _call(w.app, "open_swarm", SUB2, **SHARED)
    assert again.phase == "refused" and again.reason == "swarm_worker", again
    coord_spend = await _call(w.app, "ensure_endpoint_up", "", confirm_spend=True)
    assert coord_spend.status == "refused" and coord_spend.reason == "swarm_open", coord_spend
    unstamped = await _call(w.app, "ensure_endpoint_up", None, confirm_spend=True)   # a call the hook missed
    assert unstamped.status == "refused" and unstamped.reason == "swarm_open", unstamped   # the safety net

    seen_by_coord = await _call(w.app, "status", "", id=sid)
    assert len(seen_by_coord.swarm.nodes) == 2, seen_by_coord
    seen_by_sub = await _call(w.app, "status", SUB1, id=sid)
    assert [n.handle for n in seen_by_sub.swarm.nodes] == [h1], seen_by_sub
    not_theirs = await _call(w.app, "cancel", SUB1, id=sid, mode="abort")
    assert not_theirs.status == "refused", not_theirs
    ended = await _call(w.app, "cancel", "", id=sid, mode="abort")
    assert ended.status != "refused", ended


async def _main_threads_swarm(tmp_path, monkeypatch):
    """A swarm the main thread opened (its swarm calls stamped, as the hook stamps them in auto mode), running."""
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _clocked, _node_env

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _call(w.app, "open_swarm", "", **SHARED)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    opened = await _call(w.app, "open_swarm", "", swarm_id=sid)
    assert opened.phase == "open", opened
    w.exchange.start(w, hosts=HOSTS[: opened.terms.nodes_per_job])
    await swarm_nodes.tick(w.app)
    return w, sid


BILLED = (("ensure_endpoint_up", {"confirm_spend": True}),
          ("submit_job", {"command": "echo x", "walltime": "00:10:00", "confirm_spend": True}),
          ("run_batch", {"command": "echo {x}", "rows": [{"x": 1}], "task_walltime_s": 60, "confirm_spend": True}))


async def _refused_billed(app, caller: str | None) -> None:
    for tool, args in BILLED:
        out = await _call(app, tool, caller, **args)
        state = getattr(out, "phase", None) or getattr(out, "status", None)
        assert state == "refused" and out.reason == "swarm_open", (tool, caller, out)
    hand = await _call(app, "run_shell", caller, command="qsub job.sh", shape="login")
    assert hand.phase == "refused" and hand.reason == "swarm_open", (caller, hand)


@pytest.mark.slow
@pytest.mark.skipif(BASH is None, reason="needs bash")
async def test_the_main_thread_stamped_in_auto_mode_is_the_coordinator_on_every_call(tmp_path, monkeypatch):
    """Review round 2, the user's ruling: in auto mode the hook stamps every call, the main thread's included, so it
    is `main:<S>` on all of them — its spend refused `swarm_open` (never `swarm_worker`), its node its own."""
    w, sid = await _main_threads_swarm(tmp_path, monkeypatch)
    with agents.stamped(_stamp("")):
        assert agents.resolve(_Ctx(w.app)).name == f"main:{SESSION}"
    await _refused_billed(w.app, "")
    h = (await _call(w.app, "assign_node", "", swarm_id=sid, worker="main")).handle
    mine = await _call(w.app, "run_shell", "", command="echo coord", node=h)
    assert mine.phase == "complete" and "coord" in mine.stdout, mine
    assert _rows("swarm_handle", handle=h)[0]["agent_id"] == f"main:{SESSION}"
    theirs = await _call(w.app, "run_shell", SUB1, command="hostname", node=h)
    assert theirs.phase == "refused" and theirs.reason == "not_your_node", theirs
    w.app.swarms.clear()                                           # a restarted server: the ledger's alone
    await _refused_billed(w.app, "")


@pytest.mark.slow
@pytest.mark.skipif(BASH is None, reason="needs bash")
@pytest.mark.parametrize("restart", [False, True])
async def test_a_main_call_the_hook_missed_is_refused_billed_starts_and_owns_nothing(tmp_path, monkeypatch, restart):
    """The one safety net (refusal only): a call that names no agent, while a swarm a `main:` name coordinates is
    open in the ledger, is refused billed starts (`swarm_open`) — the reviewer's round-1 repro, with and without a
    restart. It is never counted as the swarm's coordinator or member: its swarm calls fail closed, as on main, and
    its refusal tells it only who starts spend and how the user ends the swarm."""
    from hpc_bridge import swarm, swarm_sched
    from hpc_bridge.agents import IMPLICIT

    w, sid = await _main_threads_swarm(tmp_path, monkeypatch)
    if restart:
        w.app.swarms.clear()
    got = swarm.spend_refusal(w.app, IMPLICIT)
    assert got is not None and got[0] == "swarm_open" and sid in got[1], got
    for reach in (False, True):                                     # its own way on, reach on or off
        w.app.reach = reach
        got = swarm.spend_refusal(w.app, IMPLICIT)
        assert f"hpc-bridge close {sid}" in got[1] and "assign_node" not in got[1] and "cancel(" not in got[1], got
    await _refused_billed(w.app, None)
    h = (await _call(w.app, "assign_node", "", swarm_id=sid, worker="main")).handle
    node = await _call(w.app, "run_shell", None, command="hostname", node=h)
    assert node.phase == "refused" and node.reason == "not_your_node", node
    assign = await _call(w.app, "assign_node", None, swarm_id=sid, worker="w9")
    assert assign.phase == "refused" and assign.reason == "swarm_worker", assign
    ask = await _call(w.app, "open_swarm", None, **SHARED)
    assert ask.phase == "refused" and ask.reason == "one_agent", ask
    end = await _call(w.app, "cancel", None, id=sid, mode="abort")
    assert end.status == "refused", end
    assert swarm_sched.callers(IMPLICIT, _rows("swarm", id=sid)[0]) is False
    assert _rows("swarm", id=sid)[0]["state"] == "open"


@pytest.mark.slow
@pytest.mark.skipif(BASH is None, reason="needs bash")
async def test_an_implicit_stop_never_asks_about_nor_ends_another_sessions_swarm(tmp_path, monkeypatch):
    """Review round 2, finding 1 (the reviewer's repro): another session — implicit, bound to another endpoint —
    must not take the main thread's swarm for its own: a stop neither asks about it nor ends it."""
    from hpc_bridge import server, swarm_sched
    from hpc_bridge.agents import IMPLICIT
    from hpc_bridge.models import EndpointStatus

    w, sid = await _main_threads_swarm(tmp_path, monkeypatch)
    w.app.swarms.clear()
    w.app.state.endpoint_id = "eid-of-another-session-elsewhere"
    assert swarm_sched.for_stop(w.app, IMPLICIT) == []
    assert swarm_sched.for_stop(w.app, agents.Agent(root="sess-other", main=True)) == []
    ended: list[str] = []

    async def fake_end(app, swarm_id, why):
        ended.append(swarm_id)

    monkeypatch.setattr(swarm_sched, "end_job", fake_end)
    _q, _kept, cancelled, _short = await server._swarms_for_stop(w.app, "cancel", "stop", IMPLICIT)
    assert cancelled == [] and ended == []
    w.app.state.endpoint_id = None                                  # a teardown with nothing bound
    st = server._teardown_unbound(w.app, EndpointStatus(status="down", block_state="cold"), IMPLICIT)
    assert st.status == "down" and not st.swarms, st                # nothing of its own to name
    mine = server._teardown_unbound(w.app, EndpointStatus(status="down", block_state="cold"),
                                    agents.Agent(root=SESSION, main=True))
    assert mine.status == "draining" and [x.swarm_id for x in mine.swarms] == [sid], mine   # its coordinator: warned


@pytest.mark.slow
@pytest.mark.skipif(BASH is None, reason="needs bash")
async def test_a_root_change_leaves_no_stale_identity(tmp_path, monkeypatch):
    """Review round 2, finding 2: a server that saw one conversation's stamped calls and then serves another (a
    /resume) takes each call's identity from its own stamp — the coordinator of the open swarm is its coordinator."""
    from hpc_bridge import swarm

    w, sid = await _main_threads_swarm(tmp_path, monkeypatch)
    w.app.swarms.clear()
    assert _rows("swarm", id=sid)[0]["coordinator"] == f"main:{SESSION}"
    assert (await _call(w.app, "run_shell", SUB2, root="sess-1111-earlier", command="pwd",
                        shape="login")).phase in ("complete", "refused")          # another conversation, earlier
    assert agents.resolve(_Ctx(w.app)) == agents.IMPLICIT          # an unstamped call: no one's, never main:<earlier>
    await _refused_billed(w.app, None)                             # ...so the safety net holds it to the rule
    with agents.stamped(_stamp("")):
        who = agents.resolve(_Ctx(w.app))
    assert who.name == f"main:{SESSION}"
    got = swarm.spend_refusal(w.app, who)
    assert got is not None and got[0] == "swarm_open", got
    await _refused_billed(w.app, "")


# ================================================================================================================
# 4. The hook: hooks/agent_stamp.py, run by hooks/agent-stamp.sh, wired in hooks/hooks.json
# ================================================================================================================

def _hook_module():
    spec = importlib.util.spec_from_file_location("agent_stamp", HOOKS / "agent_stamp.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _run_hook(event: dict | str, harness: str | None = None) -> dict | None:
    """The hook as Claude Code runs it: the event on stdin, the answer on stdout (none: the call goes on as it is)."""
    raw = event if isinstance(event, str) else json.dumps(event)
    argv = [sys.executable, "-I", str(HOOKS / "agent_stamp.py"), *([harness] if harness else [])]
    done = subprocess.run(argv, input=raw, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0 and done.stderr == "", done
    return json.loads(done.stdout) if done.stdout else None


def _cc(tool: str, tool_input, *, agent: str | None = None, mode: str = "default", **more) -> dict:
    event = {"hook_event_name": "PreToolUse", "tool_name": tool, "tool_input": tool_input, "session_id": SESSION,
             "permission_mode": mode, "tool_use_id": "toolu_0001", **more}
    if agent is not None:
        event["agent_id"] = agent
    return event


def test_the_hooks_tool_list_is_the_servers():
    from hpc_bridge import server

    srv = FastMCP("probe")
    server._register_tools(srv, reach=True)
    assert set(_hook_module().TOOLS) == {t.name for t in srv._tool_manager.list_tools()}


def test_the_main_thread_and_a_subagent_are_stamped_and_every_other_argument_kept():
    tool = PLUGIN_TOOL.format("run_shell")
    main = _run_hook(_cc(tool, {"command": "hostname", "shape": "login"}))
    assert main == {"hookSpecificOutput": {"hookEventName": "PreToolUse", "updatedInput": {
        "command": "hostname", "shape": "login", "_hpcb_agent": "", "_hpcb_root": SESSION}}}
    sub = _run_hook(_cc(tool, {"command": "hostname", "env": {"activate": "x"}}, agent=SUB1))
    assert sub["hookSpecificOutput"]["updatedInput"] == {"command": "hostname", "env": {"activate": "x"},
                                                         "_hpcb_agent": SUB1, "_hpcb_root": SESSION}
    assert "permissionDecision" not in sub["hookSpecificOutput"]   # the user's own rules and prompts still decide


def test_a_value_the_model_typed_never_survives():
    typed = {"note": "x", "_hpcb_agent": SUB2, "_hpcb_root": "root-typed"}
    for agent, want in ((SUB1, SUB1), (None, "")):
        out = _run_hook(_cc(PLUGIN_TOOL.format("status"), typed, agent=agent))
        assert out["hookSpecificOutput"]["updatedInput"] == {"note": "x", "_hpcb_agent": want, "_hpcb_root": SESSION}


def test_no_other_tool_is_touched():
    for tool in ("Bash", "mcp__other__run_shell", "mcp__plugin_other_endpoint__run_shell", "mcp__endpoint__not_ours",
                 "mcp__plugin_hpc-bridge_endpoint__", "mcp__plugin_hpc-bridge_other__status", "mcp_x_status",
                 "mcp__hpc-bridge__status"):
        assert _run_hook(_cc(tool, {"command": "ls"}, agent=SUB1)) is None, tool


def test_a_server_merely_called_endpoint_is_never_stamped_nor_allowed():
    """Only the plugin's own tools: an unrelated `endpoint` server's tool (or the repo's .mcp.json run as a project
    server) keeps its arguments and its permission path."""
    for mode in ("default", "auto"):
        assert _run_hook(_cc("mcp__endpoint__run_shell", {"command": "ls"}, agent=SUB1, mode=mode)) is None


@pytest.mark.parametrize("raw", ["", "not json", "[1, 2]", "null", json.dumps({"tool_name": 3}),
                                 json.dumps(_cc(PLUGIN_TOOL.format("status"), "a string")),
                                 json.dumps(_cc(PLUGIN_TOOL.format("status"), None))])
def test_malformed_input_writes_nothing_and_exits_zero(raw):
    assert _run_hook(raw) is None


def test_auto_mode_stamps_and_allows_every_call_the_main_threads_too():
    """Auto mode refuses a call a hook changed after its review (the live probe of 2026-12-20): there every stamped
    call goes with "allow" — the main thread's and every subagent's (the user's ruling, review round 2)."""
    for agent, want in ((SUB1, SUB1), (None, "")):
        for tool, args in (("run_shell", {"command": "ls"}), ("ensure_endpoint_up", {"confirm_spend": True}),
                           ("status", {}), ("open_swarm", {"agents": 2}), ("cancel", {"id": "swm-000000000001"}),
                           ("run_shell", {"command": "ls", "_hpcb_agent": SUB2, "_hpcb_root": "typed"})):
            out = _run_hook(_cc(PLUGIN_TOOL.format(tool), args, agent=agent, mode="auto"))["hookSpecificOutput"]
            assert out["permissionDecision"] == "allow", (agent, tool, out)
            assert out["updatedInput"]["_hpcb_agent"] == want and out["updatedInput"]["_hpcb_root"] == SESSION


def test_the_other_harnesses_adapters():
    hook = _hook_module()
    # Antigravity: the eager path merges the two keys; the lazy path rewrites `Arguments`, a string kept a string
    ag = {"hookEventName": "PreToolUse", "conversationId": "conv-0001", "rootConversationId": "root-0001",
          "toolCall": {"id": "c1", "name": "mcp_hpc-bridge_endpoint_run_shell", "args": {"command": "ls"}}}
    assert hook.antigravity(ag) == {"decision": "allow",
                                    "overwrite": {"_hpcb_agent": "conv-0001", "_hpcb_root": "root-0001"}}
    lazy = {**ag, "toolCall": {"id": "c2", "name": "call_mcp_tool", "args": {
        "ServerName": "hpc-bridge_endpoint", "ToolName": "status", "Arguments": {"id": "swm-000000000001"}}}}
    assert hook.antigravity(lazy)["overwrite"] == {"Arguments": {"id": "swm-000000000001", "_hpcb_agent": "conv-0001",
                                                                 "_hpcb_root": "root-0001"}}
    lazy["toolCall"]["args"]["Arguments"] = json.dumps({"id": "x"})
    assert json.loads(hook.antigravity(lazy)["overwrite"]["Arguments"])["_hpcb_agent"] == "conv-0001"
    lazy["toolCall"]["args"]["ServerName"] = "github"
    assert hook.antigravity(lazy) is None
    assert hook.antigravity({**ag, "hookEventName": "Stop"}) is None
    # Hermes: a modify of the whole arguments; Codex: Claude Code's shape
    he = hook.hermes({"tool_name": "mcp_hpc-bridge_status", "args": {"id": "x"}, "task_id": "task-0001",
                      "session_id": "hs-0001"})
    assert he == {"action": "modify", "args": {"id": "x", "_hpcb_agent": "task-0001", "_hpcb_root": "hs-0001"}}
    cx = hook.codex(_cc("mcp__hpc-bridge__status", {}, agent=SUB1))
    assert cx["hookSpecificOutput"]["updatedInput"] == _stamp(SUB1)   # Claude Code's shape, Codex's server name
    assert hook.codex(_cc(PLUGIN_TOOL.format("status"), {}, agent=SUB1)) is None
    assert _run_hook(json.dumps(ag), "antigravity")["overwrite"]["_hpcb_agent"] == "conv-0001"


def _plugin_copy(tmp_path: Path, *, venv: bool) -> Path:
    """The hook's two files in a plugin folder of the test's own; `venv`: a `.venv/bin/python` there — a wrapper
    script in tmp that runs this Python (never a link to it: a test never writes through one) — else a `bin/run-with-uv`
    that fails, as when no Python can be found."""
    root = tmp_path / "plugin"
    (root / "hooks").mkdir(parents=True)
    for name in ("agent-stamp.sh", "agent_stamp.py"):
        shutil.copyfile(HOOKS / name, root / "hooks" / name)
    (root / "hooks" / "agent-stamp.sh").chmod(0o755)
    if venv:
        py = root / ".venv" / "bin" / "python"
        py.parent.mkdir(parents=True)
        py.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
        py.chmod(0o755)
    else:
        uv = root / "bin" / "run-with-uv"
        uv.parent.mkdir(parents=True)
        uv.write_text("#!/bin/sh\necho no uv here >&2\nexit 127\n")
        uv.chmod(0o755)
    return root


@pytest.mark.skipif(shutil.which("sh") is None or os.name == "nt", reason="needs a POSIX sh")
@pytest.mark.parametrize("venv", [True, False])
def test_the_launcher_runs_the_plugins_python_and_fails_open(tmp_path, venv):
    root = _plugin_copy(tmp_path, venv=venv)
    script = root / "hooks" / "agent-stamp.sh"
    assert script.stat().st_mode & stat.S_IXUSR
    event = json.dumps(_cc(PLUGIN_TOOL.format("status"), {}, agent=SUB1))
    done = subprocess.run([str(script), "claude-code"], input=event, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0 and done.stderr == "", done
    if venv:
        assert json.loads(done.stdout)["hookSpecificOutput"]["updatedInput"] == _stamp(SUB1)
    else:
        assert done.stdout == ""                                     # no Python: the call goes on unstamped


def test_hooks_json_wires_the_stamp_beside_the_credential_guard():
    h = json.loads((HOOKS / "hooks.json").read_text())
    guard, stamp_entry = h["hooks"]["PreToolUse"]
    assert guard["hooks"][0]["command"].endswith("/hooks/credential-guard.sh")
    (cmd,) = stamp_entry["hooks"]
    assert cmd["type"] == "command" and cmd["command"] == '"${CLAUDE_PLUGIN_ROOT}/hooks/agent-stamp.sh" claude-code'
    assert (HOOKS / "agent-stamp.sh").stat().st_mode & stat.S_IXUSR
    name = json.loads((ROOT_DIR / ".claude-plugin" / "plugin.json").read_text())["name"]
    (key,) = json.loads((ROOT_DIR / ".mcp.json").read_text())["mcpServers"]
    matcher = re.compile(stamp_entry["matcher"])
    for tool in _hook_module().TOOLS:
        assert matcher.fullmatch(f"mcp__plugin_{name}_{key}__{tool}"), tool    # as a plugin
        assert not matcher.fullmatch(f"mcp__{key}__{tool}"), tool              # a bare `endpoint`: anyone's
        assert not matcher.fullmatch(f"mcp__plugin_other_{key}__{tool}"), tool
    assert not matcher.fullmatch("Bash")
