"""What a token lets the agent that connects with it do (hpc_bridge.grants; vault `Modules/grants.md`).

What a grant is made from (`mint`), what every call is held to (`standing`, `covered`, through the server's gate), and
what the rest of the server takes from it (`Agent.grant`). That a client with a token is held to it over the daemon's
sockets, whatever it says of itself, is tests/test_daemon.py's.

The world is tests/swarm_world.py: real counterparts, a fake PBS, a fake exchange."""
from __future__ import annotations

import threading
import time
from typing import Any

import pytest
from mcp.server.fastmcp.exceptions import ToolError

from hpc_bridge import grants, sched_jobs, server, swarm, swarm_nodes, swarm_sched, telemetry, waits
from hpc_bridge.agents import Agent
from hpc_bridge.core import Core
from hpc_bridge.grants import TTL_MAX_S, Grant, Grants, NotGranted, mint
from hpc_bridge.ledger import Ledger, LedgerError
from tests.support.swarm_rows import another_swarm
from tests.swarm_world import BASH, new_server
from tests.test_swarm_jobs import _acts, _add, _given, _qdels, _row, _swarm
from tests.test_swarm_lead import _delegate, _ended
from tests.test_swarm_phase2 import COORD, ROOT, W1, W2, _Ctx, _ledger, _meta
from tests.test_swarm_phase3 import _as, _assign, _on
from tests.test_swarm_telemetry import _on_telemetry

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")

ME = "agent-with-a-token"


async def _with(w, grant: Grant, tool: str, **args: Any) -> Any:
    """One call from the client that has this grant; its `_meta` says it is the coordinator."""
    srv = server.build_server(Core(w.app), grant=grant)
    return await srv._tool_manager.call_tool(tool, args, context=_Ctx(w.app, _meta(COORD)))


def _gate(w, grant: Grant) -> tuple[Any, list[tuple[str, dict]]]:
    """The gate alone, before tools that do nothing: a call through it, and what it has let through."""
    srv, through = server.build_server(Core(w.app), reach=True), []

    async def tool(name: str, arguments: dict, *_a: Any, **_kw: Any) -> str:
        through.append((name, arguments))
        return "ran"

    server._call_through(srv, tool)
    server._install_grant(srv, grant)

    async def call(name: str, args: dict) -> str:
        return await srv._tool_manager.call_tool(name, args, context=_Ctx(w.app))

    return call, through


# ---- the tokens ------------------------------------------------------------------------------------------------------

def _grant(**over: Any) -> Grant:
    return Grant(**{"role": "worker", "agent": ME, "root": None, "swarm_id": "swm-00000000000a",
                    "expires_at": time.time() + 60, **over})


def test_a_token_leads_to_its_grant_until_it_is_over_and_is_not_kept():
    held, one, other = Grants(), _grant(), _grant()
    a, b = held.add(one), held.add(other)
    assert a != b and len(a) > 30 and held.of(a) is one and held.of(b) is other
    assert a not in repr(vars(held)) and a.partition("-")[2] not in repr(vars(held))
    for none in (None, "", "hpcbt-", 5, [a], a + "x", a[:-1]):
        assert held.of(none) is None and held.revoke(none) is False
    assert held.revoke(a) is True and one.over() and not other.over()
    other.expires_at = time.time()
    assert other.over()
    c = held.add(_grant())   # (those that are over are let go of here)
    assert held.of(a) is held.of(b) is None and held.of(c) is not None


# ---- minting ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("asked", "why"), [
    ({"role": "coordinator"}, "role is swarm_lead or worker"), ({"role": None}, "role is"),
    ({"swarm_id": "swm-ffffffffffff"}, "no swarm that is open"), ({"swarm_id": "swm-x"}, "no swarm that is open"),
    ({"swarm_id": None}, "no swarm that is open"),
    *(({"agent": name}, "cannot be an agent's name") for name in (
        "", "  ", None, 5, "x" * 257, "two\nlines", "\x1b[31mred", "main:root", f"root:{ROOT}", "client:1")),
    ({"agent": COORD}, "coordinates a swarm"), ({"root": "elsewhere"}, "is another conversation's"),
    ({"root": ""}, "cannot be a conversation's id"),
    *(({"ttl_s": t}, "a number of seconds above 0") for t in (0, -1, float("nan"), float("inf"), "60", True)),
    ({"handles": "hnd-000000000000"}, "a list of their handles"), ({"handles": ["hnd-000000000000"]}, "no node of swarm"),
    ({"handles": [None]}, "no node of swarm"), ({"handles": ["W2's"]}, "is another agent's already"),
    ({"handles": ["given back"]}, "no node of swarm"),
    ({"role": "swarm_lead"}, "has named no lead"), ({"role": "swarm_lead", "handles": ["W2's"]}, "are a worker's")],
    ids=str)
async def test_a_token_is_minted_for_no_agent_that_could_not_be_what_it_says(tmp_path, monkeypatch, asked, why):
    nodes = asked.get("handles") in (["W2's"], ["given back"])
    w, sid = await _swarm(tmp_path, monkeypatch, start=nodes)
    if nodes:
        held = {"W2's": (await _given(w, sid, W2))[W2], "given back": (await _assign(w, sid, "w")).handle}
        assert (await _as(w.app, COORD, "cancel", id=held["given back"])).status != "refused"
        asked = {**asked, "handles": [held[h] for h in asked["handles"]]}
    row = _row(sid)
    with pytest.raises(NotGranted, match=why) as said:
        mint(w.app, **{"role": "worker", "swarm_id": sid, "agent": ME, **asked})
    assert not str(said.value).endswith(".") and {**_row(sid), "heartbeat": 0} == {**row, "heartbeat": 0}


async def test_a_workers_token_is_for_the_swarms_conversation_and_at_most_47_hours(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    now, handle = time.time(), (await _assign(w, sid, "me")).handle
    for ttl, good_for in ((None, 47 * 3600), (90, 90), (1e12, 47 * 3600)):
        g = mint(w.app, role="worker", swarm_id=sid, agent=ME, ttl_s=ttl, handles=[handle])
        assert g.expires_at - now == pytest.approx(good_for, abs=30) and good_for <= TTL_MAX_S
    assert (g.bearer.id, g.bearer.root, g.bearer.grant, g.handles, g.lead_gen) == (ME, ROOT, g, {handle}, None)
    assert mint(w.app, role="worker", swarm_id=sid, agent=ME, root=ROOT).root == ROOT
    with _ledger()._tx(immediate=True) as c:   # (a harness that names its agents and no conversation)
        c.execute("update swarm set root_id = null")
    assert mint(w.app, role="worker", swarm_id=sid, agent=ME).root is None
    assert mint(w.app, role="worker", swarm_id=sid, agent=ME, root="mine").root == "mine"


async def _four_nodes(tmp_path, monkeypatch) -> tuple[Any, str]:
    """A swarm of two agents that may hold two nodes each, all four up."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, nodes_per_agent=2, start=False)
    w.exchange.start(w, hosts=("n0", "n1", "n2", "n3"))
    await swarm_nodes.tick(w.app)
    return w, sid


def _whose(*handles: str) -> list[str | None]:
    return [_ledger().swarm_handle(h)["agent_id"] for h in handles]


async def test_the_nodes_a_workers_token_names_are_its_own_before_its_first_command(tmp_path, monkeypatch):
    """A command there, of the lead that had the token made or of the coordinator, takes none of them."""
    w, sid = await _four_nodes(tmp_path, monkeypatch)
    await _delegate(w, sid, "the-lead")
    lead = mint(w.app, role="swarm_lead", swarm_id=sid, agent="the-lead")
    one, other = [(await _assign(w, sid, "w1", by="the-lead")).handle for _ in range(2)]
    asked = {"role": "worker", "swarm_id": sid, "agent": ME, "handles": [one, other]}
    first = mint(w.app, **asked)
    assert _whose(one, other) == [ME, ME]
    for node in (one, other):
        for out in (await _with(w, lead, "run_shell", command="id", node=node),
                    *[await _on(w, who, node, "id") for who in ("the-lead", COORD, W1)]):
            assert (out.phase, out.reason) == ("refused", "not_your_node"), out
    assert (await _with(w, first, "run_shell", command="echo mine", node=one)).stdout == "mine\n"
    again = mint(w.app, **asked)   # (its program starts it anew: one node it has used, one not)
    assert again.handles == {one, other} and _whose(one, other) == [ME, ME]
    assert (await _with(w, again, "run_shell", command="echo still", node=other)).stdout == "still\n"
    assert (await _with(w, lead, "cancel", id=one)).status == "down"   # the lead may still take it back
    with pytest.raises(NotGranted, match=f"'{one}' is no node of swarm"):
        mint(w.app, **asked)


@pytest.mark.parametrize("who", ["the-lead", COORD, W2])
async def test_no_token_names_a_node_that_another_agent_has_and_the_others_it_names_stay_free(
        tmp_path, monkeypatch, who):
    w, sid = await _four_nodes(tmp_path, monkeypatch)
    await _delegate(w, sid, "the-lead")
    mint(w.app, role="swarm_lead", swarm_id=sid, agent="the-lead")
    free, theirs, back = [(await _assign(w, sid, name)).handle for name in ("w1", "w1", "w2")]
    assert (await _on(w, who, theirs, "true")).exit_code == 0
    assert (await _as(w.app, COORD, "cancel", id=back)).status == "down"
    sibling = another_swarm(_ledger(), sid, coordinator=COORD, root="elsewhere", serves="model", now=w.clock.t)
    assert _ledger().assign_swarm_slice(sibling, "w", "hnd-51b11e000000", per_agent=1, agents=9, now=w.clock.t)[1]
    asked, before = {"role": "worker", "swarm_id": sid, "agent": ME}, _ledger().swarm_handles(sid)
    for bad, why in ((theirs, "is another agent's already"), (back, "is no node of swarm"),
                     ("hnd-51b11e000000", "is no node of swarm"), ("hnd-000000000000", "is no node of swarm")):
        for handles in ([free, bad], [bad, free]):
            with pytest.raises(NotGranted, match=f"{bad}'? {why}") as said:
                mint(w.app, **asked, handles=handles)
            assert (f'cancel("{bad}")' in str(said.value)) is (bad == theirs)
            assert _ledger().swarm_handles(sid) == before, "none of them was changed"
    assert (await _as(w.app, COORD, "cancel", id=theirs)).status == "down"   # what the refusal says to do
    another = (await _assign(w, sid, "w1")).handle
    mint(w.app, **asked, handles=[free, another])
    assert _whose(free, another) == [ME, ME]


async def test_a_token_names_no_more_nodes_than_one_agent_may_hold(tmp_path, monkeypatch):
    """The swarm's yes says how many: its agents would else hold more by tokens than by commands."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    one, other = (await _assign(w, sid, "w1")).handle, (await _assign(w, sid, "w2")).handle
    asked = {"role": "worker", "swarm_id": sid, "agent": ME}
    with pytest.raises(NotGranted, match=f"may hold 1 node.* and {other} would be one more"):
        mint(w.app, **asked, handles=[one, other])
    assert _whose(one, other) == [None, None]
    assert mint(w.app, **asked, handles=[one, one]).handles == {one}   # (one node, named twice)
    with pytest.raises(NotGranted, match="would be one more"):
        mint(w.app, **asked, handles=[other])
    assert _whose(one, other) == [ME, None]
    assert (await _as(w.app, COORD, "cancel", id=one)).status == "down"
    mint(w.app, **asked, handles=[other])
    assert _whose(other) == [ME]


async def test_a_token_that_names_no_node_leaves_each_to_its_first_user(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    one, other = (await _assign(w, sid, "w1")).handle, (await _assign(w, sid, "w2")).handle
    g = mint(w.app, role="worker", swarm_id=sid, agent=ME, handles=[])
    assert _whose(one, other) == [None, None]
    assert (await _on(w, COORD, other, "true")).exit_code == 0
    assert (await _with(w, g, "run_shell", command="true", node=one)).exit_code == 0
    assert _whose(one, other) == [ME, COORD]


async def test_a_token_and_another_agents_first_command_at_the_same_moment_never_share_the_nodes(tmp_path, monkeypatch):
    """The token gets all of its nodes, or the command gets its own and the token none."""
    w, sid = await _four_nodes(tmp_path, monkeypatch)
    one, other = [(await _assign(w, sid, "w1")).handle for _ in range(2)]
    start, got = threading.Barrier(2), {}

    def at_once(name: str, bind: Any) -> None:
        led = Ledger.open()
        start.wait(10)
        got[name] = bind(led)

    for _ in range(25):
        both = [threading.Thread(target=at_once, args=a) for a in (
            ("token", lambda led: led.bind_handles(sid, [one, other], ME, per_agent=2)),
            ("command", lambda led: led.bind_handle(other, W2, per_agent=2)))]
        for t in both:
            t.start()
        for t in both:
            t.join(30)
        assert (got["token"], got["command"], _whose(one, other)) in (
            (("ok", ""), "other", [ME, ME]), (("other", other), "ok", [None, W2]))
        for handle in (one, other):
            _ledger().update_swarm_handle(handle, agent_id=None)


async def test_a_leads_token_takes_the_role_the_coordinator_gave_out_and_ends_with_it(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    for name in ("another", "", "gpu-lead"):
        await _delegate(w, sid, name)
    g = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    row = _row(sid)
    assert (row["lead_id"], row["lead_gen"]) == (ME, g.lead_gen) and g.lead_gen > 0 and grants.standing(w.app, g)
    again = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    assert again.lead_gen == g.lead_gen
    with pytest.raises(NotGranted, match="another agent has claimed"):
        mint(w.app, role="swarm_lead", swarm_id=sid, agent="another")
    await _delegate(w, sid)   # to somebody new: whoever had it has it no more
    for old in (g, again):
        with pytest.raises(NotGranted, match="took the lead's role back"):
            grants.standing(w.app, old)


async def test_a_token_is_minted_by_the_server_that_looks_after_the_swarm(tmp_path, monkeypatch):
    """Another one's calls would each be a stranger's: its own swarms, waits and accounting are in that process."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    other = new_server(w, first_gone=False)
    with pytest.raises(NotGranted, match=r"another hpc-bridge process .* looks after swarm"):
        mint(other.app, role="worker", swarm_id=sid, agent=ME)
    gone = new_server(w)
    assert mint(gone.app, role="worker", swarm_id=sid, agent=ME).swarm_id == sid


# ---- every call ------------------------------------------------------------------------------------------------------

async def test_the_gate_lets_through_what_the_role_covers_and_nothing_else(tmp_path, monkeypatch):
    """The arguments as the tool would get them: a list that a client sends as text is the list it is."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    job = _row(sid)["job_id"]
    theirs, free = (await _given(w, sid, W2))[W2], (await _assign(w, sid, "me")).handle
    await _delegate(w, sid)
    here = w.app.facility_manager.facilities[_row(sid)["facility"]].key
    worker = mint(w.app, role="worker", swarm_id=sid, agent=ME, handles=[free])
    lead = mint(w.app, role="swarm_lead", swarm_id=sid, agent="the-lead")
    no_such = "hnd-ffffffffffff"
    # (the tool, its arguments, whether a worker with the one node `free` may, whether the swarm's lead may)
    calls: list[tuple[str, dict, bool, bool]] = [
        ("run_shell", {"command": "id", "node": free}, True, True),
        ("run_shell", {"command": "id", "node": free, "facility": here}, True, True),
        ("run_shell", {"command": "id", "node": free, "facility": "elsewhere"}, False, False),
        ("run_shell", {"command": "id", "node": theirs}, False, True),   # (the tool says whose it is)
        ("run_shell", {"command": "id", "node": no_such}, False, False),
        *(("run_shell", {"command": "id", "node": n, **more}, False, False) for n in ("", " ", "n0", f"{free}.1")
          for more in ({}, {"shape": "login"})),
        ("run_shell", {"command": "id"}, False, False),
        ("run_shell", {"command": "id", "shape": "compute"}, False, False),
        ("run_shell", {"command": "id", "shape": "login"}, True, False),
        ("run_shell", {"command": "id", "shape": "login", "confirm_spend": True}, False, False),
        ("run_shell", {"command": "id", "shape": "login", "node": None, "facility": "elsewhere"}, False, False),
        ("poll_task", {"task_id": f"{free}.1"}, True, True),
        ("poll_task", {"task_id": f"{theirs}.1"}, False, True),
        ("poll_task", {"task_id": "login-1"}, True, False),
        ("cancel", {"id": free}, True, True), ("cancel", {"id": theirs}, False, True),
        ("cancel", {"id": job}, False, True), ("cancel", {"id": "job-000000000000"}, False, False),
        *(("cancel", {"id": i}, False, False) for i in (sid, f"env-{sid[4:]}", "batch-x", "", " " + free, "HND-x")),
        ("status", {}, True, True), ("status", {"id": sid}, True, True), ("status", {"id": "batch-x"}, True, True),
        ("status", {"id": free}, True, True), ("status", {"id": theirs}, False, True),
        ("status", {"id": f" {theirs} "}, False, True),
        ("status", {"id": "swm-ffffffffffff", "detail": "services"}, True, True),
        ("node_telemetry", {"id": free}, True, True), ("node_telemetry", {"id": theirs}, False, True),
        ("node_telemetry", {"facility": "elsewhere"}, False, False),
        ("wait_for", {"ids": [sid, f"{free}.1"]}, True, True), ("wait_for", {"ids": [f"{theirs}.1"]}, False, True),
        ("wait_for", {"ids": f'["{theirs}.1"]'}, False, True),
        ("assign_node", {"swarm_id": sid, "worker": "w"}, False, True),
        ("assign_node", {"swarm_id": "swm-ffffffffffff", "worker": "w"}, False, False),
        ("open_swarm", {"swarm_id": sid, "add_nodes": 2}, False, True),
        ("open_swarm", {"swarm_id": sid, "add_nodes": 2, "nodes_per_agent": 1, "delegate": None}, False, True),
        ("open_swarm", {"swarm_id": sid, "add_nodes": 2, "facility": here}, False, True),
        ("open_swarm", {"swarm_id": sid, "add_nodes": 2, "facility": "elsewhere"}, False, False),
        *(("open_swarm", args, False, False) for args in (
            {}, {"swarm_id": sid}, {"swarm_id": sid, "facility": here}, {"agents": 2, "walltime": "01:00:00"}, {"add_nodes": 2},
            {"swarm_id": "swm-ffffffffffff", "add_nodes": 2}, {"swarm_id": sid, "add_nodes": 2, "delegate": "x"},
            {"swarm_id": sid, "add_nodes": 2, "delegate": ""}, {"swarm_id": sid, "delegate": "x"},
            {"swarm_id": sid, "lead": "lead-000000000000"}, {"swarm_id": sid, "add_nodes": 2, "cap": 1000})),
        ("submit_job", {"command": "id"}, False, False), ("list_facilities", {}, False, False),
        ("report_issue", {"summary": "x"}, False, False), ("no_such_tool", {}, False, False)]
    for grant, column in ((worker, 2), (lead, 3)):
        call, through = _gate(w, grant)
        for case in calls:
            tool, args = case[0], case[1]
            through.clear()
            if case[column]:
                assert await call(tool, args) == "ran", (grant.role, case)
                on_login = tool == "run_shell" and "node" not in args
                assert through == [(tool, {**args, "facility": here} if on_login else args)], (grant.role, case)
            else:
                with pytest.raises(ToolError, match=rf"^Refused \({grant.reason}\)\. Nothing ran: .*[^.]\.$"):
                    await call(tool, args)
                assert through == [], (grant.role, case)
    with pytest.raises(ToolError, match="Error executing tool run_shell"):   # (as the tool itself words it)
        await _gate(w, worker)[0]("run_shell", {})


async def test_a_grant_whose_swarm_or_ledger_is_gone_covers_nothing(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    call, through = _gate(w, mint(w.app, role="worker", swarm_id=sid, agent=ME))
    led = _ledger()
    led.update_swarm(sid, state="closing")
    assert await call("status", {"id": sid}) == "ran"   # what runs is still its own to see and to give back
    with monkeypatch.context() as m:
        def unreadable(_app: Any) -> Any:
            raise LedgerError("it is damaged")

        m.setattr(grants.ledger_session, "ledger_of", unreadable)
        with pytest.raises(ToolError, match=r"could not be read \(LedgerError: it is damaged\)\. Call again"):
            await call("status", {"id": sid})
    led.update_swarm(sid, state="closed", job_id=None)
    with pytest.raises(ToolError, match=f"swarm {sid} is closed"):
        await call("status", {"id": sid})
    assert len(through) == 1


async def test_a_worker_with_a_token_works_on_the_login_node_of_its_swarm_and_submits_nothing(tmp_path, monkeypatch):
    """Its client connected to no facility: the swarm's is the one."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    g = mint(w.app, role="worker", swarm_id=sid, agent=ME)
    out = await _with(w, g, "run_shell", command="echo free", shape="login")
    assert (out.phase, out.stdout) == ("complete", "free\n"), out
    out = await _with(w, g, "run_shell", command="qsub job.sh", shape="login")
    assert (out.phase, out.reason) == ("refused", "swarm_worker") and len(w.sched.calls("qsub")) == 1, out


async def test_a_token_for_one_node_shows_and_opens_that_one_alone(tmp_path, monkeypatch):
    """The agent holds another node too, by the word of a client without a token."""
    w, sid = await _four_nodes(tmp_path, monkeypatch)
    held, other = (await _given(w, sid, W1))[W1], (await _assign(w, sid, "more")).handle
    g = mint(w.app, role="worker", swarm_id=sid, agent=W1, handles=[other])
    seen = await _with(w, g, "status", id=sid)
    assert held not in seen.model_dump_json() and [x.worker for x in seen.swarm.workers] == ["more"], seen
    with pytest.raises(ToolError, match="no node that this agent's token lets it use"):
        await _with(w, g, "run_shell", command="id", node=held)
    everything = mint(w.app, role="worker", swarm_id=sid, agent=W1)
    assert held in (await _with(w, everything, "status", id=sid)).model_dump_json()
    assert (await _with(w, everything, "run_shell", command="echo mine", node=held)).stdout == "mine\n"


async def test_a_worker_with_a_token_is_not_shown_the_swarms_budget(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    own = await _with(w, mint(w.app, role="worker", swarm_id=sid, agent=ME), "status", id=sid)
    assert (own.phase, own.envelope, own.swarm.swarm_id) == ("open", None, sid), own


async def _two_nodes(tmp_path, monkeypatch) -> tuple[Any, str, str, str]:
    """A swarm of four nodes, two of which W1 has used, a command that ended with 7 the last (`.2`) on each."""
    w, sid = await _four_nodes(tmp_path, monkeypatch)
    _on_telemetry(w)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    one, other = [(await _given(w, sid, W1))[W1] for _ in range(2)]
    for handle in (one, other):
        assert (await _on(w, W1, handle, "exit 7")).exit_code == 7
    return w, sid, one, other


async def test_a_token_for_one_of_its_agents_two_nodes_is_for_that_one_in_every_tool(tmp_path, monkeypatch):
    w, sid, one, other = await _two_nodes(tmp_path, monkeypatch)
    for handles, nodes in (([], 2), ([one], 1)):
        g = mint(w.app, role="worker", swarm_id=sid, agent=W1, handles=handles)
        assert [h.nodes_held for h in (await _with(w, g, "node_telemetry")).holders] == [nodes]
    for tool, args in (("node_telemetry", {"id": other}), ("poll_task", {"task_id": f"{other}.2"}),
                       ("wait_for", {"ids": [f"{one}.2", f"{other}.2"]}), ("cancel", {"id": other})):
        with pytest.raises(ToolError, match=f"'{other}' is no node that this agent's token lets it use"):
            await _with(w, g, tool, **args)
    assert (await _with(w, g, "node_telemetry", id=one)).phase == "shown"
    assert "exit code 7" in (await _with(w, g, "wait_for", ids=[f"{one}.2"], wait_s=0)).model_dump_json()
    assert (await _with(w, g, "poll_task", task_id=f"{one}.2")).exit_code == 7
    assert (await _with(w, g, "cancel", id=one)).status == "down"
    assert [h["handle"] for h in _ledger().swarm_handles(sid, live=True)] == [other]


async def test_below_the_gate_too_a_token_opens_no_node_but_its_own(tmp_path, monkeypatch):
    """What each tool asks for itself, where the gate let a call through that it should not have: of a node that is the
    agent's own by the word of a client without a token, and of one that nobody has used yet."""
    w, sid, one, other = await _two_nodes(tmp_path, monkeypatch)
    unused, led = (await _assign(w, sid, "whoever")).handle, _ledger()
    me = mint(w.app, role="worker", swarm_id=sid, agent=W1, handles=[one]).bearer
    call, before = Core(w.app).call(me), {h: led.swarm_handle(h) for h in (other, unused)}
    w.clock.t += 5
    for handle in before:
        for out in (await call.run_shell("id", node=handle), await call.poll_task(f"{handle}.2")):
            assert (out.phase, out.reason) == ("refused", "not_your_node"), out
        for back in (await call.cancel(handle), await swarm_nodes.release(w.app, me, handle, "abort")):
            assert back.status == "refused", back
        swarm_nodes.heard(w.app, me, handle)
        assert "exit code" not in (await call.wait_for([f"{handle}.2"], wait_s=0)).model_dump_json()
        assert led.swarm_handle(handle) == before[handle], "it is as it was"
    assert (await _as(w.app, COORD, "cancel", id=other)).status == "down"
    for handle in before:   # (of one that was its own it would say that it was given back)
        assert (await call.node_telemetry(id=handle)).reason == "unknown_id"
    led.update_swarm(sid, state="closing")   # its own last command there may still be read: not with this token
    assert swarm_nodes._sent_while_closing(led, Agent(id=W1, root=ROOT), other, "2") is None   # (it was read)
    with led._tx(immediate=True) as c:
        c.execute("update swarm_request set returned = 0")
    assert swarm_nodes._sent_while_closing(led, Agent(id=W1, root=ROOT), other, "2") is not None
    assert swarm_nodes._sent_while_closing(led, me, other, "2") is None
    assert (await call.poll_task(f"{other}.2")).phase == "refused"


async def test_a_lead_with_a_token_manages_its_swarm_as_any_lead(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _delegate(w, sid)
    g = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    given = await _with(w, g, "assign_node", swarm_id=sid, worker="w1")
    assert given.phase == "assigned" and (await _on(w, W1, given.handle, "echo hi")).stdout == "hi\n"
    grown = await _with(w, g, "open_swarm", swarm_id=sid, add_nodes=2, facility=_row(sid)["facility"])
    assert grown.phase == "open" and len(_ledger().swarm_jobs(sid)) == 2, grown
    added = next(j["id"] for j in _ledger().swarm_jobs(sid) if j["id"] != _row(sid)["job_id"])
    assert (await _with(w, g, "cancel", id=added, mode="abort")).status != "refused" and len(_qdels(w)) == 1
    assert (await _with(w, g, "cancel", id=given.handle)).status != "refused"
    for mode in ("drain", "abort"):   # the last job is the swarm, which only its coordinator ends
        last = await _with(w, g, "cancel", id=_row(sid)["job_id"], mode=mode)
        assert last.status == "refused" and "only its coordinator ends it" in last.notice, last
    assert _row(sid)["state"] == "open" and len(_qdels(w)) == 1


def _ends(w, sid: str, grant: Grant, how: str) -> None:
    """A lead's token is good for nothing any more, in the middle of a call of its own."""
    if how == "revoked":
        grant.revoked = True
    elif how == "expired":
        grant.expires_at = time.time()
    else:   # the coordinator gives the role out anew, and the same agent has it again, with another token
        assert _ledger().set_swarm_lead(sid, "lead-00000000aaaa", "gpu-lead", now=w.clock.t)
        assert mint(w.app, role="swarm_lead", swarm_id=sid, agent=grant.agent).lead_gen != grant.lead_gen


@pytest.mark.parametrize("how", ["revoked", "expired"])
@pytest.mark.parametrize("step", ["the counterpart is laid down", "the job's script is written"])
async def test_a_lead_whose_token_ends_while_its_job_is_made_ready_submits_none(tmp_path, monkeypatch, step, how):
    """The login node's part can take minutes, and the job it is for is billed."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _delegate(w, sid)
    g = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    at = (swarm_sched, "lay_down") if step == "the counterpart is laid down" else (sched_jobs, "write_job_script")
    real = getattr(*at)

    async def meanwhile(*a: Any, **kw: Any) -> Any:
        done = await real(*a, **kw)
        _ends(w, sid, g, how)
        return done

    monkeypatch.setattr(*at, meanwhile)
    out = await _with(w, g, "open_swarm", swarm_id=sid, add_nodes=2)
    assert g.over() and out.reason == "not_a_lead" and "token" in out.notice, out
    assert len(w.sched.calls("qsub")) == 1 and len(_ledger().swarm_jobs(sid, left=True)) == 1


@pytest.mark.parametrize("how", ["revoked", "expired", "given anew"])
async def test_a_lead_whose_token_ends_while_a_node_is_asked_ends_nothing_there(tmp_path, monkeypatch, how):
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _delegate(w, sid)
    g = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    held = (await _given(w, sid, W1))[W1]
    ran = await _on(w, W1, held, "sleep 30", wait_s=0)
    real, before = swarm_nodes._ask, len(_acts(w))

    async def meanwhile(*a: Any, **kw: Any) -> Any:
        got = await real(*a, **kw)
        _ends(w, sid, g, how)
        return got

    monkeypatch.setattr(swarm_nodes, "_ask", meanwhile)
    out = await _with(w, g, "cancel", id=held)
    monkeypatch.setattr(swarm_nodes, "_ask", real)
    why = "took the lead's role back" if how == "given anew" else "the lead's token was revoked or expired"
    assert out.status == "refused" and why in out.notice and "nothing was ended" in out.notice, out
    assert not [a for a, _args in _acts(w)[before:] if a in ("signal", "reset")]
    assert (await _as(w.app, W1, "poll_task", task_id=ran.task_id)).phase == "running"


@pytest.mark.parametrize("how", ["revoked", "expired", "given anew"])
async def test_a_lead_whose_token_ends_while_it_waits_hears_no_more_of_its_workers(tmp_path, monkeypatch, how):
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _delegate(w, sid)
    g = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    held = (await _given(w, sid, W1))[W1]
    assert (await _on(w, W1, held, "exit 7")).exit_code == 7
    assert "exit code 7" in (await _with(w, g, "wait_for", ids=[f"{held}.2"], wait_s=0)).model_dump_json()
    real = swarm_nodes.look_at

    async def meanwhile(*a: Any, **kw: Any) -> Any:
        got = await real(*a, **kw)
        _ends(w, sid, g, how)
        return got

    monkeypatch.setattr(swarm_nodes, "look_at", meanwhile)
    got = await _with(w, g, "wait_for", ids=[f"{held}.2"], wait_s=5)
    assert "exit code 7" not in got.model_dump_json() and "no longer manages its swarm" in got.model_dump_json(), got


# ---- what the rest of the server takes from it -----------------------------------------------------------------------

async def test_an_agents_role_is_its_tokens_whatever_else_goes_by_its_name(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _add(w, sid)
    await _given(w, sid, W1)
    await _delegate(w, sid)
    lead = mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)
    as_worker = mint(w.app, role="worker", swarm_id=sid, agent=ME)   # the same agent, with a token for less
    row = _row(sid)
    assert swarm._role(w.app, Agent(id=ME, root=ROOT)) == swarm._role(w.app, lead.bearer) == ("swarm_lead", sid)
    assert swarm.manages(lead.bearer, row)
    for other in ({"id": "swm-ffffffffffff"}, {"lead_gen": row["lead_gen"] + 1}):
        assert not swarm.manages(lead.bearer, {**row, **other}), other
    for over in ({"revoked": True}, {"expires_at": time.time()}):
        ended = _grant(role="swarm_lead", swarm_id=sid, lead_gen=row["lead_gen"], **over)
        assert not swarm.manages(ended.bearer, row), over
    assert swarm._role(w.app, as_worker.bearer) == ("swarm_worker", sid) and not swarm.manages(as_worker.bearer, row)
    assert swarm.worker_in(w.app, as_worker.bearer) == {sid}
    with pytest.raises(ToolError, match="a worker of swarm"):
        await _with(w, as_worker, "assign_node", swarm_id=sid, worker="w9")
    named_as_the_coordinator = _grant(agent=COORD, swarm_id=sid).bearer   # (none is minted: `mint`)
    assert swarm._role(w.app, named_as_the_coordinator) == ("swarm_worker", sid)
    assert not swarm.manages(named_as_the_coordinator, row)


async def test_two_agents_of_one_name_in_two_swarms_are_two_agents(tmp_path, monkeypatch):
    """Whoever starts them names them, and `worker-1` is a name for many. Neither has the other's shell, nor the results
    of its commands."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    one = mint(w.app, role="worker", swarm_id=sid, agent=ME)
    other = _grant(swarm_id=another_swarm(_ledger(), sid, coordinator="conv-x", root="elsewhere"), root="elsewhere")
    out = await _with(w, one, "run_shell", command="export WHOSE=the-first-ones; cd /usr", shape="login")
    assert out.phase == "complete", out
    out = await _with(w, other, "run_shell", command='echo "[$WHOSE] $(pwd)"', shape="login")
    assert out.phase == "complete" and out.stdout.startswith("[] ") and out.stdout != "[] /usr\n", out
    sent = _ended(w, one.bearer)
    assert (await _with(w, other, "poll_task", task_id=sent)).phase == "refused"
    waited = (await _with(w, other, "wait_for", ids=[sent, "login-99"], wait_s=0)).items
    assert waited[0].model_copy(update={"id": "login-99"}) == waited[1]   # (as for one that does not exist)
    for harness_gave in (ME, f"{sid} {ME}"):   # an agent without a token, by the very name or what it is kept by
        namesake = Core(w.app).call(Agent(id=harness_gave, root="elsewhere"))
        assert not waits._sent(namesake.app, namesake.agent, sent)
        assert namesake.agent.session("") != one.bearer.session("")
    assert (await _with(w, one, "poll_task", task_id=sent)).stdout == "for its own agent\n"
    again = mint(w.app, role="worker", swarm_id=sid, agent=ME)   # the same agent, started again
    out = await _with(w, again, "run_shell", command='echo "[$WHOSE] $(pwd)"', shape="login")
    assert out.stdout == "[the-first-ones] /usr\n", out


async def test_a_wait_hears_of_the_nodes_that_the_token_is_for_alone(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    held = await _given(w, sid, ME, W2)
    await _delegate(w, sid)
    assert mint(w.app, role="swarm_lead", swarm_id=sid, agent=ME)   # it is the lead as well, by another token
    whole = mint(w.app, role="worker", swarm_id=sid, agent=ME)
    none = _grant(swarm_id=sid, root=ROOT, handles=frozenset({"hnd-000000000000"}))
    for grant, said in ((whole, "1 of 1 of your nodes ready"), (none, "0 of 0 of your nodes ready")):
        got = await _with(w, grant, "wait_for", ids=[sid], wait_s=0)
        assert said in got.model_dump_json(), got
    assert (await _on(w, W2, held[W2], "exit 7")).exit_code == 7
    got = await Core(w.app).call(whole.bearer).wait_for([f"{held[W2]}.2"], wait_s=0)
    assert "exit code 7" not in got.model_dump_json(), got
    got = await Core(w.app).call(Agent(id=ME, root=ROOT)).wait_for([f"{held[W2]}.2"], wait_s=0)   # as the lead it is
    assert "exit code 7" in got.model_dump_json(), got
