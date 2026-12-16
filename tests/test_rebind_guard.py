"""The re-bind guard (approved by the user 2026-12-16): connect_facility and teardown_endpoint re-bind the session, and
while another counted tool call is still in flight they answer busy, reason call_in_flight, and change nothing; while
one of them is under way — or waiting, refused for a call in flight — a counted call that starts answers the same. The
call-scoped endpoint (jobs.CALL_ENDPOINT, tests/test_followups_1216.py) stays as the backstop.

Counted: submit_job, open_campaign and a stop for their whole call; the bound entries of status, cancel and a block's
admission. Not counted: a nested entry of a call already counted, the re-bind tool's own call, and background tasks
(`jobs.detached_context`). An entry older than jobs.IN_FLIGHT_MAX_S is presumed stuck and blocks nothing — a re-bind
holding app.lock excepted. Review round 1 of #380: the busy words of a re-bind name where it takes the session, the
prologue of a tool call counts, a refused re-bind holds new calls off, a teardown's confirmation is never busy.
"""
from __future__ import annotations

import asyncio
import shutil
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import config, connect, earlier, jobs, meter, pool, server, stewards, swarm_nodes, warmth
from hpc_bridge.agents import Agent
from hpc_bridge.models import ConnectFacilityResult, EndpointStatus
from tests.test_batch_phase2a import _confirmed, _submit
from tests.test_followups_1216 import _facility_b
from tests.test_loaded_login_node import slurm  # noqa: F401 - fixture

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


@pytest.fixture
def connects(monkeypatch):
    """connect_facility's flow (connect._connect_facility) replaced by a recorder: the guard in server._connect_facility
    runs for real, and a call that reached the flow is in `calls`. `hold`: the flow waits for `go` (connect deciding);
    `then`: what it does once let go (a re-bind)."""
    c = SimpleNamespace(calls=[], hold=False, entered=asyncio.Event(), go=asyncio.Event(), then=None)

    async def flow(app, facility, *_a, **_kw):
        c.calls.append(facility)
        c.entered.set()
        if c.hold:
            await c.go.wait()
        if c.then is not None:
            c.then()
        return ConnectFacilityResult(phase="needs_account", facility=facility)

    async def nothing(*_a, **_kw):
        return None

    monkeypatch.setattr(connect, "_connect_facility", flow)
    monkeypatch.setattr(swarm_nodes, "ensure_loop", lambda app: None)
    monkeypatch.setattr(stewards, "close_ended", nothing)
    monkeypatch.setattr(stewards, "ensure_rotation", lambda app: None)
    return c


def _hold(monkeypatch, marker: str):
    """The first login-channel command carrying `marker` waits until `go`: the tool call that sent it stays in flight."""
    real, sent, go = jobs._login, asyncio.Event(), asyncio.Event()

    async def login(app, cmd):
        if marker in cmd and not sent.is_set():
            sent.set()
            await go.wait()
        return await real(app, cmd)

    monkeypatch.setattr(jobs, "_login", login)
    return sent, go


def _binding(app):
    return app.facility, app.machine, app.state.endpoint_id


async def _in_flight(coro, sent: asyncio.Event) -> asyncio.Task:
    task = asyncio.ensure_future(coro)
    await asyncio.wait_for(sent.wait(), 30)
    return task


# ---- connect during an in-flight submit_job; teardown during an in-flight cancel ---------------------------------------

async def test_connect_during_an_in_flight_submit_job_answers_busy_and_changes_nothing(slurm, monkeypatch, connects):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    before = _binding(slurm.app)
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    res = await server._connect_facility(slurm.app, "otherhpc")
    words = res.notice or ""
    assert res.phase == "busy" and res.reason == "call_in_flight", res
    assert "a call on " in words and "(submit_job, started " in words and "call again when it ends" in words, words
    assert "echo second" not in words                                  # the call's tool, never its content
    assert connects.calls == [] and _binding(slurm.app) == before      # nothing was changed
    go.set()
    assert (await job).phase in ("queued", "running")                  # the call in flight ends as it would have
    assert slurm.app.calls_in_flight == {}
    again = await server._connect_facility(slurm.app, "otherhpc")      # once it ended, the connect goes ahead
    assert again.phase == "needs_account" and connects.calls == ["otherhpc"], again


async def test_teardown_during_an_in_flight_cancel_answers_busy_and_changes_nothing(slurm, monkeypatch):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    reached: list[int] = []

    async def teardown_once(*_a, **_kw):
        reached.append(1)
        raise AssertionError("the teardown went ahead")

    monkeypatch.setattr(server, "_teardown_once", teardown_once)
    before = _binding(slurm.app)
    sent, go = _hold(monkeypatch, "HPCB_CANCEL_END")
    cancel = await _in_flight(server._cancel(slurm.app, first.job.job_id, "abort"), sent)
    st = await server._teardown_endpoint(slurm.app)
    words = st.notice or ""
    assert st.status == "busy" and st.reason == "call_in_flight", st
    assert words.startswith("Nothing was torn down: a call on ") and "(cancel, started " in words, words
    assert reached == [] and _binding(slurm.app) == before and slurm.app.teardown_task is None
    go.set()
    await cancel
    assert slurm.sched.calls("scancel"), "the cancel in flight went on to its end"


# ---- what does not count ------------------------------------------------------------------------------------------------

async def test_nested_entries_of_one_call_count_once_and_never_block_it(slurm):  # noqa: F811
    app = slurm.app
    # a nested entry (the outer one stands), and a tick inside the call
    with jobs.bound_call(app, tool="submit_job"), jobs.bound_call(app, tool="status"), jobs.bound_call(app):
        assert [c.tool for c in app.calls_in_flight.values()] == ["submit_job"]
    assert app.calls_in_flight == {}
    with jobs.rebind_guard(app, "teardown_endpoint", "") as other:   # the re-bind tool's own call
        assert other is None
        with jobs.bound_call(app, tool="cancel"):        # its own cancel step: neither refused nor counted
            with jobs.rebind_guard(app, "teardown_endpoint", "") as inner:
                assert inner is None
            assert [c.tool for c in app.calls_in_flight.values()] == ["teardown_endpoint"]
    assert app.calls_in_flight == {}


async def test_a_real_call_in_flight_counts_once_whatever_it_enters_inside(slurm, monkeypatch):  # noqa: F811
    """submit_job's first reading binds a tick inside it: still ONE call in flight."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert [c.tool for c in slurm.app.calls_in_flight.values()] == ["submit_job"]
    go.set()
    await job


async def test_the_teardowns_own_cancel_is_not_refused_by_its_own_rebind(slurm, monkeypatch):  # noqa: F811
    """A bound tool entry the re-bind tool's own call reaches (here a cancel) runs: the teardown is not "another call"."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    got = []

    async def teardown_once(app, *_a, **_kw):
        got.append(await jobs.cancel(app, first.job.job_id, "abort"))
        return server.EndpointStatus(status="down", block_state="cold")

    monkeypatch.setattr(server, "_teardown_once", teardown_once)
    st = await server._teardown_endpoint(slurm.app)
    assert st.status == "down", st
    assert got and got[0].status != "refused" and slurm.sched.calls("scancel"), got


async def test_background_loops_do_not_block_a_connect(slurm, monkeypatch, connects):  # noqa: F811
    """A background task's bound entries (batch, campaign and swarm loops, a teardown's ops: `detached_context`) are
    not counted: they are long-lived and would block a connect for good."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, meter.END_MARK)
    loop = asyncio.get_running_loop().create_task(jobs.status(slurm.app, first.job.job_id),
                                                  context=jobs.detached_context())
    await asyncio.wait_for(sent.wait(), 30)
    assert slurm.app.calls_in_flight == {}
    res = await server._connect_facility(slurm.app, "otherhpc")
    assert res.phase == "needs_account" and connects.calls == ["otherhpc"], res
    go.set()
    await loop


# ---- the race: a call that starts while connect is deciding ---------------------------------------------------------------

@pytest.mark.parametrize("tool", ["submit_job", "status", "cancel", "stop_endpoint"])
async def test_a_call_starting_while_connect_is_deciding_is_refused_and_sends_nothing(slurm, monkeypatch, connects,  # noqa: F811
                                                                                     tool):
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    job, eid = first.job.job_id, first.envelope.envelope_id
    _sched_b, _theirs, rebind = _facility_b(slurm)
    connects.hold, connects.then = True, rebind
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)          # past its check, deciding
    rows = len(jobs._ledger(slurm.app).jobs(envelope_id=eid))
    sent_before = {c: len(slurm.sched.calls(c)) for c in ("sbatch", "scancel", "squeue", "sacct")}
    if tool == "submit_job":
        out = await _submit(slurm.app, command="echo second")
        assert out.phase == "busy" and out.reason == "call_in_flight", out
        words = out.notice or ""
    elif tool == "status":
        out = await server._status(slurm.app, job)
        assert out.phase == "refused" and out.reason == "call_in_flight", out
        words = out.notice or ""
    elif tool == "cancel":
        out = await server._cancel(slurm.app, job, "abort")
        assert out.status == "refused" and "nothing was cancelled" in (out.notice or ""), out
        words = out.notice or ""
    else:
        out = await server._stop_endpoint(slurm.app)
        assert out.status == "busy" and out.reason == "call_in_flight" and out.spend_stopped is False, out
        words = out.notice or ""
    # where the re-bind takes the session, and that a call for the facility it leaves is not simply repeated
    assert "a connect_facility to otherhpc, moving the session from fakehpc (endpoint fake-eid), is under way" in words
    assert "check which facility the session is bound to before repeating this call: it was for fakehpc" in words
    assert "it blocks for at most " in words and "call again when it ends" not in words, words
    assert {c: len(slurm.sched.calls(c)) for c in sent_before} == sent_before        # nothing was sent
    assert len(jobs._ledger(slurm.app).jobs(envelope_id=eid)) == rows                # nothing was written
    connects.go.set()
    assert (await pending).phase == "needs_account"
    assert slurm.app.calls_in_flight == {}


async def test_two_rebinds_are_left_to_their_own_ordering(slurm, monkeypatch, connects):  # noqa: F811
    """The guard sets bound calls and re-binds apart, not two re-binds: a connect queued behind another resolves again
    under app.lock, and a teardown's ops refuse a connect, as before (tests/test_failed_details.py,
    tests/test_plugin_review_fixes.py)."""
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    second = asyncio.ensure_future(server._connect_facility(slurm.app, "thirdhpc"))
    for _ in range(50):
        if len(connects.calls) == 2:
            break
        await asyncio.sleep(0.01)
    assert connects.calls == ["otherhpc", "thirdhpc"]                  # not busy: it went on to the flow
    assert [c.tool for c in slurm.app.calls_in_flight.values()] == ["connect_facility", "connect_facility"]
    connects.go.set()
    assert (await pending).phase == (await second).phase == "needs_account"
    assert slurm.app.calls_in_flight == {}


# ---- a stuck call --------------------------------------------------------------------------------------------------------

async def test_a_stuck_call_stops_blocking_after_the_bound(slurm, monkeypatch, connects):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert (await server._connect_facility(slurm.app, "otherhpc")).phase == "busy"
    assert jobs.IN_FLIGHT_MAX_S >= 300.0 + jobs.SYNC_WAIT_S                     # the longest legitimate call, and more
    monkeypatch.setattr(jobs, "IN_FLIGHT_MAX_S", 0.0)                           # …past it: presumed stuck
    res = await server._connect_facility(slurm.app, "otherhpc")
    assert res.phase == "needs_account" and connects.calls == ["otherhpc"], res
    go.set()
    await job


async def test_a_stuck_rebind_stops_refusing_calls_after_the_bound(slurm, monkeypatch, connects):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    assert (await server._status(slurm.app, first.job.job_id)).reason == "call_in_flight"
    monkeypatch.setattr(jobs, "IN_FLIGHT_MAX_S", 0.0)
    out = await server._status(slurm.app, first.job.job_id)
    assert out.reason != "call_in_flight" and out.kind == "job", out
    connects.go.set()
    await pending


# ---- several agents share one server, and one binding ---------------------------------------------------------------------

async def test_one_agents_call_in_flight_blocks_another_agents_connect(slurm, monkeypatch, connects):  # noqa: F811
    x, y = Agent("ag-x"), Agent("ag-y")
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20}, agent=x)
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo private-to-x", agent=x), sent)
    res = await server._connect_facility(slurm.app, "otherhpc")                 # agent Y's connect
    words = res.notice or ""
    assert res.phase == "busy" and "(submit_job, started " in words, res
    assert "private-to-x" not in words and "ag-x" not in words, words           # the tool, never the content
    assert connects.calls == []
    go.set()
    await job
    # …and Y's call is refused while X's connect is under way
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    out = await _submit(slurm.app, command="echo from-y", agent=y)
    assert out.phase == "busy" and out.reason == "call_in_flight", out
    connects.go.set()
    await pending


# ==== review round 1 of #380 =================================================================================================

def _rebind_entry(app, tool="connect_facility", target="otherhpc", **kw):
    """A re-bind under way, as `rebind_guard` records one (for the answers no stubbed connect reaches)."""
    key = object()
    app.calls_in_flight[key] = jobs.InFlight(tool, "fakehpc", "fake-eid", time.monotonic(), rebind=True,
                                             target=target, **kw)
    return key


# ---- 1. a call held off by a connect to another facility is not simply repeated there ------------------------------------

async def test_a_block_yes_held_off_by_a_connect_to_another_facility_is_asked_again_there(slurm, monkeypatch, connects):  # noqa: F811
    """BEFORE: "call again when it ends" — the agent's yes, given for A's block, started B's block on the retry. The
    backstop's rule holds here too: B's terms are stated before a yes counts there (`ask_again_on`, via `yes_for`)."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    _sched_b, _theirs, rebind = _facility_b(slurm)
    connects.hold, connects.then = True, rebind
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    held = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                            walltime="01:00:00")
    words = held.notice or ""
    assert held.status == "busy" and held.reason == "call_in_flight", held
    assert "moving the session from fakehpc" in words and "the user gave for it" in words, words
    assert slurm.app.yes_for == {"": "fakehpc"}
    connects.go.set()
    await pending                                                    # the session is on otherhpc now
    again = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                             walltime="01:00:00")
    assert "for another facility" in (again.notice or ""), again   # B's terms first: the yes was for A
    rt = slurm.app.shapes.get("compute")
    assert again.status not in ("up", "provisioning") and not (rt is not None and rt.spend_confirmed), again
    assert slurm.app.yes_for == {}


async def test_a_block_yes_held_off_by_a_reconnect_to_the_same_facility_counts(slurm, monkeypatch, connects):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    held = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                            walltime="01:00:00")
    assert held.reason == "call_in_flight" and "renewing the session's binding" in (held.notice or ""), held
    connects.go.set()
    await pending                                                    # still fakehpc: the yes was for it
    again = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                             walltime="01:00:00")
    assert "for another facility" not in (again.notice or "") and slurm.app.ask_again_on == {}, again


async def test_a_submit_held_off_by_a_teardown_says_connect_first(slurm, monkeypatch):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _rebind_entry(slurm.app, tool="teardown_endpoint", target="")
    out = await _submit(slurm.app, command="echo second")
    words = out.notice or ""
    assert out.phase == "busy" and out.reason == "call_in_flight", out
    assert "a teardown_endpoint of fakehpc (endpoint fake-eid) is under way" in words, words
    assert "this call needs connect_facility to fakehpc first" in words, words


# ---- 2. two busy answers that said what was not so -------------------------------------------------------------------------

async def test_a_teardowns_confirmation_awaits_it_and_is_never_busy(slurm, monkeypatch):  # noqa: F811
    """BEFORE: the second teardown_endpoint — the "call again to confirm down" — was refused for a status in flight,
    though it only awaits the teardown under way and starts nothing."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    app, go = slurm.app, asyncio.Event()

    async def run(ap, fac, machine, eid):   # the SSH teardown's task: its state-clearing re-bind comes last
        await go.wait()
        async with ap.lock:
            if ap.state.endpoint_id in (eid, None):
                warmth._drop_all_shapes(ap, bank=True)
        return EndpointStatus(status="down", block_state="cold", endpoint_id=eid, notice="torn down")

    async def no_question(*_a, **_kw):
        return None

    monkeypatch.setattr(server, "_run_teardown", run)
    monkeypatch.setattr(server, "_stop_question", no_question)
    monkeypatch.setattr(config, "teardown_wait_s", lambda: 0.0)
    assert (await server._teardown_endpoint(app, jobs="keep")).status == "tearing_down"
    assert app.calls_in_flight == {}                     # its ops go on in the background, outside the guard
    sent, release = _hold(monkeypatch, "HPCB_")
    call = asyncio.ensure_future(server._status(app, first.job.job_id))
    await asyncio.wait_for(sent.wait(), 30)
    confirm = await server._teardown_endpoint(app, jobs="keep")
    assert confirm.status == "tearing_down" and confirm.reason is None, confirm     # awaited, not busy
    go.set()
    done = await server._teardown_endpoint(app, jobs="keep")
    assert done.status in ("down", "draining") and done.reason is None, done     # its result ("keep": draining)
    assert app.state.endpoint_id is None
    release.set()
    await call


async def test_a_held_off_admission_says_the_block_as_it_stands(slurm, monkeypatch):  # noqa: F811
    """BEFORE: block_state "cold" for a warm block, and a warm block's poll was refused though it sends nothing."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    app = slurm.app
    rt = server._shape_runtime(app, "compute")
    rt.spend_confirmed = True
    rt.block.warm_confirmed_at = time.monotonic()
    _rebind_entry(app, tool="teardown_endpoint", target="")
    assert await jobs.block_admission(app, "compute", partition=None) is None   # a poll: its early answer, sent nothing
    eu = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, partition="main", walltime="01:00:00")
    assert eu.status == "busy" and eu.reason == "call_in_flight" and eu.block_state == "warm", eu


# ---- the busy answers no other test reaches ------------------------------------------------------------------------------

async def test_open_campaign_cancel_campaign_and_a_blocks_admission_answer_busy(slurm, monkeypatch):  # noqa: F811
    app = slurm.app
    await _confirmed(app, command="sleep 3600", envelope={"cap": 400})
    _rebind_entry(app)
    oc = await server._open_campaign(app, pool={"max_blocks": 1}, confirm_spend=True)
    assert oc.phase == "busy" and oc.reason == "call_in_flight", oc
    assert (oc.notice or "").startswith("Not opened, and not refused: a connect_facility to otherhpc"), oc
    cc = await pool.cancel_campaign(app, "camp-000000000000", "abort")
    assert cc.status == "refused" and cc.mode == "abort", cc
    assert (cc.notice or "").startswith("camp-000000000000: nothing was cancelled — a connect_facility"), cc
    ba = await jobs.block_admission(app, "compute", partition="main",
                                    sizing={"walltime": "01:00:00", "whole_node": True})
    assert ba is not None and ba.status == "busy" and ba.reason == "call_in_flight", ba
    assert (ba.notice or "").startswith("Nothing was started: a connect_facility"), ba


# ---- 3. a tool call's prologue counts --------------------------------------------------------------------------------------

@pytest.mark.parametrize("tool", ["submit_job", "open_campaign"])
async def test_a_connect_during_a_tool_calls_prologue_answers_busy(slurm, monkeypatch, connects, tool):  # noqa: F811
    """BEFORE: the earlier-blocks read before submit_job's (or open_campaign's) bound entry was not counted, and a
    connect re-bound under it."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _sched_b, _theirs, rebind = _facility_b(slurm)
    connects.then = rebind
    before = _binding(slurm.app)
    entered, go = asyncio.Event(), asyncio.Event()
    real = earlier.refresh

    async def refresh(app, eid, run_login, **kw):   # the prologue's read (server._submit_job, server._open_campaign)
        entered.set()
        await go.wait()
        return await real(app, eid, run_login, **kw)

    monkeypatch.setattr(earlier, "refresh", refresh)
    call = (_submit(slurm.app, command="echo meant-for-A") if tool == "submit_job" else
            server._open_campaign(slurm.app, pool={"max_blocks": 1}))
    task = asyncio.ensure_future(call)
    await asyncio.wait_for(entered.wait(), 30)
    assert [c.tool for c in slurm.app.calls_in_flight.values()] == [tool]
    res = await server._connect_facility(slurm.app, "otherhpc")
    assert res.phase == "busy" and f"({tool}, started " in (res.notice or ""), res
    assert connects.calls == [] and _binding(slurm.app) == before
    go.set()
    await task
    assert slurm.app.calls_in_flight == {}


# ---- 4. a re-bind is not starved by overlapping calls ----------------------------------------------------------------------

async def test_a_refused_rebind_holds_new_calls_off_until_it_runs(slurm, monkeypatch, connects):  # noqa: F811
    """BEFORE: two agents' overlapping calls could keep a connect out for ever — each new call started before the last
    ended. Now a refused re-bind holds NEW counted calls off (REBIND_WAIT_S); the calls already running finish."""
    x, y = Agent("ag-x"), Agent("ag-y")
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20}, agent=x)
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    xs = await _in_flight(_submit(slurm.app, command="echo from-x", agent=x), sent)
    assert (await server._connect_facility(slurm.app, "otherhpc")).phase == "busy"     # Z's connect, refused
    out = await server._status(slurm.app, first.job.job_id, agent=y)                    # Y's NEW call: held off
    words = out.notice or ""
    assert out.reason == "call_in_flight", out
    assert "a connect_facility to otherhpc, moving the session from fakehpc (endpoint fake-eid), is waiting" in words
    assert "it holds new calls for at most " in words, words
    go.set()
    assert (await xs).phase in ("queued", "running")                                   # X's call ran to its end
    res = await server._connect_facility(slurm.app, "otherhpc")                        # Z again: it goes ahead
    assert res.phase == "needs_account" and slurm.app.rebind_waiting is None, res


async def test_a_waiting_rebind_stops_holding_calls_off_after_its_wait(slurm, monkeypatch, connects):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert (await server._connect_facility(slurm.app, "otherhpc")).phase == "busy"
    assert jobs.REBIND_WAIT_S == 60.0
    monkeypatch.setattr(jobs, "REBIND_WAIT_S", 0.0)                 # never retried: past its wait
    go.set()
    await job
    out = await server._status(slurm.app, first.job.job_id)
    assert out.reason != "call_in_flight" and out.kind == "job", out


# ---- 5. a re-bind holding app.lock is never presumed stuck -----------------------------------------------------------------

async def test_a_rebind_holding_app_lock_is_never_presumed_stuck(slurm, monkeypatch):  # noqa: F811
    """BEFORE: a first SSH bootstrap (steps of up to 900 s under app.lock) outlived IN_FLIGHT_MAX_S, and calls started
    under it. Held while it holds the lock (no call could send meanwhile); the bound again once it lets go."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    app = slurm.app
    monkeypatch.setattr(jobs, "IN_FLIGHT_MAX_S", 0.0)
    with jobs.rebind_guard(app, "connect_facility", "otherhpc"):
        async with jobs.rebind_holds_lock(app):
            entry = next(iter(app.calls_in_flight.values()))
            assert entry.holds_lock
            assert "until its bring-up ends" in jobs.in_flight_words(entry)
            ctx = __import__("contextvars").copy_context()
            ctx.run(jobs.REBINDING.set, None)                    # another tool call's context
            blocked = await asyncio.get_running_loop().create_task(server._status(app, first.job.job_id),
                                                                   context=ctx)
            assert blocked.reason == "call_in_flight", blocked
        assert not next(iter(app.calls_in_flight.values())).holds_lock
    assert app.calls_in_flight == {}


async def test_real_connects_keep_their_order_and_the_lock_holder_still_blocks(monkeypatch):
    """Not stubbed: two connects, the second queued behind the first's bring-up under app.lock, resolve as before
    (tests/test_failed_details.py); while the first holds the lock its entry blocks past IN_FLIGHT_MAX_S."""
    from tests.test_failed_details import HOST, World, _app, _details, _held

    w, app = World(monkeypatch), _app()
    inside = _held(monkeypatch, w, app)
    seen = {}

    async def second():
        await inside.wait()   # the first holds app.lock, bringing its config up
        seen["entries"] = [(c.tool, c.target, c.holds_lock) for c in app.calls_in_flight.values()]
        monkeypatch.setattr(jobs, "IN_FLIGHT_MAX_S", 0.0)
        seen["blocks"] = jobs._blocking(app, rebind=True)
        return await server._connect_facility(app, "lmodfac", ssh_host=HOST)

    first, other = await asyncio.gather(server._connect_facility(app, "lmodfac", ssh_host=HOST, details=_details()),
                                        second())
    assert seen["entries"] == [("connect_facility", "lmodfac", True)]
    assert seen["blocks"] is not None and seen["blocks"].holds_lock
    assert first.phase == "failed" and other.phase == "proposed_facility_details"   # their order, as before
    assert app.calls_in_flight == {} and app.rebind_waiting is None


# ---- leaks: a cancel or an exception leaves nothing behind -----------------------------------------------------------------

async def test_a_cancelled_call_leaves_no_entry(slurm, monkeypatch):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, _go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert len(slurm.app.calls_in_flight) == 1
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    assert slurm.app.calls_in_flight == {} and jobs.COUNTED.get() is None


async def test_a_cancelled_connect_leaves_no_entry(slurm, monkeypatch, connects):  # noqa: F811
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    assert [c.rebind for c in slurm.app.calls_in_flight.values()] == [True]
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert slurm.app.calls_in_flight == {} and jobs.REBINDING.get() is None


async def test_a_raising_call_or_connect_leaves_no_entry(slurm, monkeypatch, connects):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})

    async def boom(*_a, **_kw):
        raise RuntimeError("boom")

    monkeypatch.setattr(jobs, "_login", boom)
    try:
        await _submit(slurm.app, command="echo second")
    except RuntimeError:
        pass
    assert slurm.app.calls_in_flight == {}
    monkeypatch.setattr(connect, "_connect_facility", boom)
    with pytest.raises(RuntimeError):
        await server._connect_facility(slurm.app, "otherhpc")
    assert slurm.app.calls_in_flight == {} and jobs.REBINDING.get() is None
