"""The re-bind guard (approved by the user 2026-12-16): connect_facility and teardown_endpoint re-bind the session, and
while another bound tool call is still in flight they answer busy, reason call_in_flight, and change nothing; while one
of them is under way, a bound tool call that starts answers the same. The call-scoped endpoint (jobs.CALL_ENDPOINT,
tests/test_followups_1216.py) stays as the backstop.

Not counted: a nested entry of a call already counted, the re-bind tool's own call, and background tasks
(`jobs.detached_context`). An entry older than jobs.IN_FLIGHT_MAX_S is presumed stuck and blocks nothing.
"""
from __future__ import annotations

import asyncio
import shutil
from types import SimpleNamespace

import pytest

from hpc_bridge import connect, jobs, meter, server, stewards, swarm_nodes
from hpc_bridge.agents import Agent
from hpc_bridge.models import ConnectFacilityResult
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
    with jobs.rebind_guard(app, "teardown_endpoint") as other:   # the re-bind tool's own call
        assert other is None
        with jobs.bound_call(app, tool="cancel"):        # its own cancel step: neither refused nor counted
            with jobs.rebind_guard(app, "teardown_endpoint") as inner:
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
    assert "(connect_facility, started " in words and "call again when it ends" in words, words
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
