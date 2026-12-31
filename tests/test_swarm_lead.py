"""The lead of a swarm: an agent that manages it for its coordinator (Wave 3C-2c, D8; vault `Modules/swarm.md`).

What it is: the coordinator names one agent (`open_swarm(swarm_id, delegate="…")`) and gives it the handle that comes
back; the first agent to claim it (`open_swarm(swarm_id, lead="lead-…")`) gives the swarm's nodes out, adds and ends its
jobs and reads it, inside what the user confirmed. It ends no swarm, names no other lead, and starts, connects and
stops nothing else. The coordinator takes the role back at any time, at once.

The world is tests/swarm_world.py: real counterparts, a fake PBS, a fake exchange. Every call goes through FastMCP.
"""
from __future__ import annotations

import asyncio
import re
from typing import Any

import pytest

from hpc_bridge import node_job, swarm, swarm_nodes, telemetry
from hpc_bridge.agents import Agent
from tests.support.swarm_rows import another_swarm
from tests.swarm_world import BASH, new_server
from tests.test_swarm_jobs import _acts, _add, _given, _grow, _native, _qdels, _row, _swarm
from tests.test_swarm_phase2 import COORD, W1, W2, _ledger
from tests.test_swarm_phase3 import W3, _as, _as_agent, _assign, _on
from tests.test_swarm_telemetry import BUSY, _advertise, _asked, _names, _on_telemetry, _post, _services

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")

LEAD, OTHER = "conv-lead-0001", "conv-lead-0002"
HANDLE = re.compile(r"^lead-[0-9a-f]{12}$")


async def _delegate(w, sid: str, name: str = "gpu-lead", by: str = COORD) -> Any:
    return await _as(w.app, by, "open_swarm", swarm_id=sid, delegate=name)


async def _claim(w, sid: str, handle: str, by: str = LEAD) -> Any:
    return await _as(w.app, by, "open_swarm", swarm_id=sid, lead=handle)


async def _led(tmp_path, monkeypatch, **asked: Any) -> tuple[Any, str]:
    """A swarm of one running job that may grow, and its lead."""
    w, sid = await _swarm(tmp_path, monkeypatch, **asked)
    out = await _claim(w, sid, (await _delegate(w, sid)).lead_handle)
    assert out.phase == "open", out
    return w, sid


# ---- the role: named, claimed once, taken back -----------------------------------------------------------------------

async def test_the_coordinator_names_a_lead_and_the_first_agent_to_claim_it_has_the_role(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    signed = _row(sid)
    out = await _delegate(w, sid)
    assert out.phase == "open" and HANDLE.match(out.lead_handle) and out.swarm.lead == "gpu-lead", out
    assert out.lead_handle in out.notice and "cannot end the swarm" in out.notice, out.notice
    got = await _claim(w, sid, out.lead_handle)
    assert (got.phase, got.reason, got.lead_handle) == ("open", None, None) and got.terms.max_nodes == 4, got
    assert (await _claim(w, sid, out.lead_handle)).phase == "open"       # its own call again: it has it already
    late = await _claim(w, sid, out.lead_handle, by=OTHER)
    assert (late.phase, late.reason) == ("refused", "lead_taken") and "nothing was changed" in late.notice, late
    row = _row(sid)
    assert (row["lead_id"], row["lead_label"], row["lead_gen"]) == (LEAD, "gpu-lead", 0), row
    assert (row["terms"], row["digest"], row["coordinator"]) == (signed["terms"], signed["digest"], COORD), row
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.lead == "gpu-lead" and out.lead_handle not in st.model_dump_json(), st


@pytest.mark.parametrize("who, said", [
    ("the coordinator", "is the coordinator of swarm"), ("another conversation", "is another conversation's"),
    ("no name", "does not name its agents"), ("a wrong handle", "has no such handle"), ("no handle", "has no such handle"),
    ("no swarm", "has no such handle")])
async def test_a_claim_that_is_not_the_leads_to_make_is_refused_and_leaves_the_handle_good(
        tmp_path, monkeypatch, who, said):
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    handle = (await _delegate(w, sid)).lead_handle
    if who == "the coordinator":
        out = await _claim(w, sid, handle, by=COORD)
    elif who == "another conversation":
        out = await _as_agent(w.app, Agent(id=LEAD, root="conv-elsewhere"), "open_swarm", swarm_id=sid, lead=handle)
    elif who == "no name":
        out = await _as(w.app, None, "open_swarm", swarm_id=sid, lead=handle)
    elif who == "no swarm":
        out = await _claim(w, "swm-ffffffffffff", handle)
    else:
        out = await _claim(w, sid, "lead-ffffffffffff" if who == "a wrong handle" else "")
    assert out.phase == "refused" and said in out.notice and handle not in out.notice, out
    assert _row(sid)["lead_id"] is None and (await _claim(w, sid, handle)).phase == "open"


async def test_the_coordinator_takes_the_role_back_at_once_and_a_new_handle_ends_the_old(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    first = (await _delegate(w, sid)).lead_handle
    second = await _delegate(w, sid, "another")                          # never claimed: replaced all the same
    assert second.lead_handle != first and _row(sid)["lead_gen"] == 1
    assert (await _claim(w, sid, first)).reason == "unknown_lead"
    assert (await _claim(w, sid, second.lead_handle)).phase == "open"
    assert (await _assign(w, sid, "w1", by=LEAD)).phase == "assigned"
    out = await _delegate(w, sid, "")
    assert out.phase == "open" and (out.swarm.lead, out.lead_handle) == (None, None), out
    assert '"another" manages it no more' in out.notice, out.notice
    row = _row(sid)
    assert [row[k] for k in ("lead_handle", "lead_id", "lead_label", "lead_gen")] == [None, None, None, 2], row
    for got in (await _assign(w, sid, "w2", by=LEAD), await _grow(w, sid, 1, by=LEAD), await _claim(
            w, sid, second.lead_handle)):
        assert got.phase == "refused", got
    assert len(_ledger().swarm_handles(sid, live=True)) == 1             # what it gave out stays its worker's
    again = await _delegate(w, sid, "")
    assert again.phase == "open" and "It had none" in again.notice and _row(sid)["lead_gen"] == 2, again


async def test_one_agent_leads_one_swarm_and_none_beside_a_swarm_of_its_own(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch, start=False)
    theirs = another_swarm(_ledger(), sid, coordinator=OTHER, root=_row(sid)["root_id"])
    handle = (await _delegate(w, theirs, by=OTHER)).lead_handle
    out = await _claim(w, theirs, handle)
    assert (out.phase, out.reason) == ("refused", "not_a_lead") and f"manages swarm {sid}" in out.notice, out
    out = await _claim(w, theirs, handle, by=COORD)                      # nor the coordinator of another
    assert (out.phase, out.reason) == ("refused", "not_a_lead") and f"manages swarm {sid}" in out.notice, out


# ---- what a lead does ------------------------------------------------------------------------------------------------

async def test_a_lead_runs_the_swarm_from_a_job_added_to_a_job_ended(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    out = await _grow(w, sid, 2, by=LEAD)
    assert out.phase == "open" and "no new sign-in" in out.notice, out
    j2 = out.job.job_id
    w.exchange.start(w, hosts=("m0", "m1"), native=_native(j2).split(".")[0])
    await swarm_nodes.tick(w.app)
    held = {}
    for who in (W1, W2, W3):
        got = await _assign(w, sid, who, by=LEAD)
        assert got.phase == "assigned", got
        held[who] = got.handle
        assert (await _on(w, who, got.handle, "hostname")).phase == "complete"
    st = await _as(w.app, LEAD, "status", id=sid)
    assert (len(st.swarm.nodes), st.swarm.busy, st.swarm.nodes_omitted, len(st.swarm.workers)) == (4, 3, 0, 3), st
    assert (await _as(w.app, LEAD, "status", id=sid, detail="nodes", limit=3)).next_offset == 3
    back = await _as(w.app, LEAD, "cancel", id=held[W1], mode="abort")
    assert back.status == "down" and (await _on(w, W1, held[W1], "true")).reason == "node_released", back
    end = await _as(w.app, LEAD, "cancel", id=j2, mode="abort")
    assert end.status in ("down", "draining"), end
    await swarm_nodes.tick(w.app)
    assert _qdels(w) == [_native(j2)] and _row(sid)["state"] == "open"
    # the last job is the swarm: only the coordinator, or the user, ends that
    for mode in ("abort", "drain"):
        no = await _as(w.app, LEAD, "cancel", id=j1, mode=mode)
        assert no.status == "refused" and "coordinator" in no.notice and sid in no.notice, no
    assert _qdels(w) == [_native(j2)] and _row(sid)["state"] == "open"
    assert (await _on(w, W2, held[W2], "hostname")).phase == "complete"


@pytest.mark.parametrize("other", ["its submit had no answer", "being ended"])
async def test_a_job_beside_one_that_may_never_run_is_the_last_one(tmp_path, monkeypatch, other):
    w, sid = await _led(tmp_path, monkeypatch)
    j2 = await _add(w, sid, start=False)
    if other == "being ended":
        w.sched.knob(cancel_lag=50)
        await _as(w.app, COORD, "cancel", id=j2, mode="abort")
    else:
        _ledger().update_job(j2, native_id=None, state="submit_unknown")
    no = await _as(w.app, LEAD, "cancel", id=_row(sid)["job_id"], mode="abort")
    assert no.status == "refused" and _row(sid)["state"] == "open", no


async def test_a_swarm_that_its_lead_manages_is_not_ended_for_want_of_a_coordinator(tmp_path, monkeypatch):
    """D14: 15 minutes with no call of the coordinator's end a swarm that nobody works on; its lead's calls count."""
    w, sid = await _led(tmp_path, monkeypatch)
    for _ in range(4):
        w.clock.advance(swarm_nodes.COORDINATOR_LAPSE_S * 0.6)
        await _as(w.app, LEAD, "status", id=sid)
        await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "open"
    await _delegate(w, sid, "")
    for _ in range(4):                                                   # taken back, its calls count for nothing
        w.clock.advance(swarm_nodes.COORDINATOR_LAPSE_S * 0.6)
        await _as(w.app, LEAD, "status", id=sid)
        await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] != "open"


@pytest.mark.parametrize("who", [COORD, LEAD])
async def test_a_login_that_cannot_be_read_refuses_the_nodes_and_ends_nothing(tmp_path, monkeypatch, who):
    """The sign-in is checked again before a job is added. A login that cannot be read just then does not verify, and
    that closed the swarm: a request for one more node ended what ran, a lead's too."""
    w, sid = await _led(tmp_path, monkeypatch)
    known = swarm.login_identity
    monkeypatch.setattr(swarm, "login_identity", lambda app: None)
    out = await _grow(w, sid, 1, by=who)
    assert (out.phase, out.reason) == ("refused", "confirmation_invalid") and "jobs go on" in out.notice, out
    await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "open" and _qdels(w) == [] and len(w.sched.calls("qsub")) == 1
    monkeypatch.setattr(swarm, "login_identity", known)
    assert (await _grow(w, sid, 1, by=who)).phase == "open"


async def test_a_role_taken_back_while_the_sign_in_is_checked_adds_nothing(tmp_path, monkeypatch):
    """Another process of the coordinator's can take it back while the check waits for Globus's keys."""
    w, sid = await _led(tmp_path, monkeypatch)
    real = swarm._consent

    def then(*a: Any) -> Any:
        _ledger().set_swarm_lead(sid, None, None, now=w.clock.t)
        return real(*a)

    monkeypatch.setattr(swarm, "_consent", then)
    out = await _grow(w, sid, 1, by=LEAD)
    assert (out.phase, out.reason) == ("refused", "not_a_lead"), out
    assert len(w.sched.calls("qsub")) == 1


async def test_a_role_taken_back_while_a_node_is_asked_signals_nothing_there(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    held = await _given(w, sid, W1)
    ran = await _on(w, W1, held[W1], "sleep 30", wait_s=0)
    real, before = swarm_nodes._ask, len(_acts(w))

    async def then(app: Any, node: Any, action: str, **kw: Any) -> Any:
        got = await real(app, node, action, **kw)
        await _delegate(w, sid, "")
        return got

    monkeypatch.setattr(swarm_nodes, "_ask", then)
    out = await _as(w.app, LEAD, "cancel", id=held[W1])
    assert out.status == "refused" and "took the lead's role back" in out.notice, out
    monkeypatch.setattr(swarm_nodes, "_ask", real)
    assert not [a for a, _args in _acts(w)[before:] if a in ("signal", "reset")]
    assert (await _as(w.app, W1, "poll_task", task_id=ran.task_id)).phase == "running"


async def test_nodes_a_lead_asked_for_are_not_sent_once_the_role_is_taken_back(tmp_path, monkeypatch):
    """Taken back, and given to the same agent again, between the job's reservation and its submit: the last look
    before the submit reads who has the role and which time it was given."""
    w, sid = await _led(tmp_path, monkeypatch)
    real = node_job.submit

    async def then(app: Any, job: Any, **kw: Any) -> Any:
        assert (await _claim(w, sid, (await _delegate(w, sid)).lead_handle)).phase == "open"
        return await real(app, job, **kw)

    monkeypatch.setattr(node_job, "submit", then)
    out = await _grow(w, sid, 1, by=LEAD)
    assert (out.phase, out.reason) == ("refused", "not_a_lead") and "Nothing was submitted" in out.notice, out
    assert len(w.sched.calls("qsub")) == 1


async def test_a_lead_after_a_restart_with_nothing_connected_is_told_whom_to_ask(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    w2 = new_server(w)
    w2.app.machine, w2.app.state.endpoint_id = "another", "00000000-0000-4000-8000-000000000001"
    out = await _grow(w2, sid, 1, by=LEAD)
    assert (out.phase, out.reason) == ("refused", "facility_not_connected"), out
    assert "Ask its coordinator to connect there again (connect_facility)" in out.notice, out.notice
    assert len(w.sched.calls("qsub")) == 1 and _row(sid)["state"] == "open"


# ---- what a lead does not do -----------------------------------------------------------------------------------------

DENIED = [
    ("open_swarm", {"agents": 1, "walltime": "01:00:00"}), ("submit_job", {"command": "true", "confirm_spend": True}),
    ("run_batch", {"command": "echo {x}", "rows": [{"x": 1}], "confirm_spend": True}),
    ("open_campaign", {"pool": {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 60}, "confirm_spend": True}),
    ("ensure_endpoint_up", {"confirm_spend": True}), ("ensure_endpoint_up", {"shape": "login"}),
    ("run_shell", {"command": "true", "confirm_spend": True}), ("run_shell", {"command": "true", "shape": "login"}),
    ("reset_session", {}), ("reset_session", {"shape": "login"}),
    ("login_shell", {"command": "true"}), ("connect_facility", {"facility": "aurora"}),
    ("stop_endpoint", {}), ("stop_endpoint", {"swarms": "keep"}), ("stop_endpoint", {"swarms": "cancel"}),
    ("teardown_endpoint", {}), ("teardown_endpoint", {"swarms": "cancel"}),
    ("transfer_file", {"direction": "get", "local_path": "/tmp/x", "remote_path": "/tmp/y"}),
    ("authenticate", {}), ("complete_login", {"code": "x"}), ("complete_preauth", {"code": "x"}),
]


@pytest.mark.parametrize("tool, args", DENIED, ids=[f"{t}-{'-'.join(map(str, a.values()))[:24]}" for t, a in DENIED])
async def test_a_lead_starts_connects_stops_and_moves_nothing_else(tmp_path, monkeypatch, tool, args):
    w, sid = await _led(tmp_path, monkeypatch)
    sent, subs = len(w.login.commands), len(w.sched.calls("qsub"))
    before = (_row(sid), len(_ledger().swarm_jobs(sid)))
    out = await _as(w.app, LEAD, tool, **args)
    phase = getattr(out, "phase", None) or getattr(out, "status", None)
    assert phase in ("refused", "failed") or (tool == "login_shell" and out.exit_code == 1 and not out.stdout), out
    assert "Refused" in out.notice and "coordinator" in out.notice and sid in out.notice, out.notice
    if hasattr(out, "reason"):
        assert out.reason == "swarm_lead", out
    assert len(w.login.commands) == sent and len(w.sched.calls("qsub")) == subs and _qdels(w) == []
    assert (_row(sid)["state"], len(_ledger().swarm_jobs(sid))) == ("open", before[1])


@pytest.mark.parametrize("ident", ["the swarm", "a job elsewhere", "another swarm's job", "a batch", "none"])
@pytest.mark.parametrize("mode", ["abort", "drain"])
async def test_a_lead_ends_neither_the_swarm_nor_what_is_not_of_it(tmp_path, monkeypatch, ident, mode):
    w, sid = await _led(tmp_path, monkeypatch)
    await _add(w, sid)
    led = _ledger()
    env = str(_row(sid)["envelope_id"])
    if ident == "a job elsewhere":
        led.reserve_job(env, "job-0000000000aa", session=sid, worst_case=1.0, partition="capacity", state="running",
                        native_id="777.pbsserver", ignore_owner=True)
    led.close()
    of = {"the swarm": sid, "a job elsewhere": "job-0000000000aa", "another swarm's job": "job-0000000000bb",
          "a batch": "batch-0000000000aa", "none": "hnd-0000000000aa"}[ident]
    out = await _as(w.app, LEAD, "cancel", id=of, mode=mode)
    assert out.status == "refused" and "ends nothing else" in out.notice and sid in out.notice, out
    assert _qdels(w) == [] and _row(sid)["state"] == "open"


async def test_a_lead_names_no_lead_and_takes_no_role_back(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch, start=False)
    for name in ("deputy", ""):
        out = await _delegate(w, sid, name, by=LEAD)
        assert (out.phase, out.reason, out.lead_handle) == ("refused", "swarm_lead", None), out
    for who in (W1, OTHER):
        out = await _delegate(w, sid, "deputy", by=who)
        assert out.phase == "refused" and out.lead_handle is None, out
    assert (_row(sid)["lead_id"], _row(sid)["lead_gen"]) == (LEAD, 0)


@pytest.mark.parametrize("tool", ["stop_endpoint", "teardown_endpoint"])
@pytest.mark.parametrize("who", [W1, LEAD, None, "another conversation"])
async def test_nobody_but_its_coordinator_ends_a_swarm_with_the_endpoint(tmp_path, monkeypatch, tool, who):
    """`swarms="cancel"` ended whatever swarm was on the endpoint, whoever asked. In a server of its own, where it
    holds nothing of the swarm, another agent is no worker of it, and is refused for the swarm itself."""
    w, sid = await _led(tmp_path, monkeypatch)
    await _given(w, sid, W1)
    if who == "another conversation":
        w = new_server(w, first_gone=False)
        out = await _as_agent(w.app, Agent(id="conv-x", root="conv-elsewhere"), tool, swarms="cancel")
    else:
        out = await _as(w.app, who, tool, swarms="cancel")
    assert out.status == "refused" and f"hpc-bridge close {sid}" in out.notice, out
    assert _qdels(w) == [] and _row(sid)["state"] == "open"
    assert w.app.state.endpoint_id is not None


# ---- what a lead sees ------------------------------------------------------------------------------------------------

async def test_a_lead_reads_its_whole_swarm_and_nothing_else(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    _on_telemetry(w)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    held = await _given(w, sid, W1)
    j1 = _row(sid)["job_id"]
    w.clock.advance(20)
    for node in w.exchange.nodes.values():
        _post(w, node, BUSY)
        _advertise(w, node, f"on-{node.host}")
    await telemetry.read_once(w.app)
    w.clock.advance(5)
    for ident in (None, sid, j1, held[W1]):
        page = await _asked(w, LEAD, id=ident)
        assert page["phase"] == "shown", (ident, page)
        assert page["nodes_shown"] == (1 if ident == held[W1] else 2), (ident, page)
        assert _names(await _services(w, LEAD, id=ident)), ident
    assert sorted(_names(await _services(w, LEAD))) == ["on-n0", "on-n1"]
    for ident in ("job-0000000000aa", "block", "camp-0000000000aa", "swm-0000000000aa", "hnd-0000000000aa"):
        page = await _asked(w, LEAD, id=ident)
        assert (page["phase"], page["reason"]) == ("refused", "unknown_id") and sid in page["notice"], page
        assert (await _services(w, LEAD, id=ident))["reason"] == "unknown_id", ident
        if ident != "block":
            st = await _as(w.app, LEAD, "status", id=ident)
            assert (st.phase, st.reason) == ("refused", "unknown_id"), st
    listed = await _as(w.app, LEAD, "status")
    assert {e.id for e in listed.entries} == {sid}, listed


async def test_a_lead_waits_for_its_swarm_and_for_any_command_on_it(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    held = await _given(w, sid, W1)
    ran = await _on(w, W1, held[W1], "sleep 30", wait_s=0)
    assert ran.phase == "running", ran
    out = await _as(w.app, LEAD, "wait_for", ids=[sid, ran.task_id, "job-0000000000aa", "hnd-0000000000aa.1"], wait_s=0)
    items = {i.id: i for i in out.items}
    assert (items[sid].done, items[ran.task_id].done) == (False, False), out
    for unknown in ("job-0000000000aa", "hnd-0000000000aa.1"):
        assert items[unknown].state == "unknown", items[unknown]
    # to wait is not to hold: what it says is the worker's, not the lead's
    poll = await _as(w.app, LEAD, "poll_task", task_id=ran.task_id)
    assert poll.phase == "refused", poll


async def test_a_wait_under_way_says_no_more_of_the_swarm_once_the_role_is_taken_back(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    held = await _given(w, sid, W1)
    ran = await _on(w, W1, held[W1], "sleep 1.5", wait_s=0)
    waiting = asyncio.create_task(_as(w.app, LEAD, "wait_for", ids=[sid, ran.task_id], wait_s=5))
    await asyncio.sleep(0.3)
    await _delegate(w, sid, "")
    items = {i.id: i for i in (await waiting).items}
    assert "0 of 0 of your nodes" in items[sid].note, items[sid]
    assert items[ran.task_id].state == "unknown" and "exit code" not in items[ran.task_id].note, items


async def test_a_lead_that_holds_a_node_works_on_it_as_any_worker(tmp_path, monkeypatch):
    w, sid = await _led(tmp_path, monkeypatch)
    h = (await _assign(w, sid, "itself", by=LEAD)).handle
    assert (await _on(w, LEAD, h, "echo mine")).stdout.strip() == "mine"
    assert swarm._role(w.app, Agent(id=LEAD, root=_row(sid)["root_id"])) == ("swarm_lead", sid)
    assert (await _as(w.app, LEAD, "cancel", id=h, mode="abort")).status == "down"
