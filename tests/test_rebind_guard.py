"""The re-bind guard (approved by the user 2026-12-16): connect_facility and teardown_endpoint re-bind a facility of the
session, and while another counted tool call is still in flight ON IT they answer busy, reason call_in_flight, and
change nothing; while one of them is under way — or waiting, refused for a call in flight — a counted call that starts
there answers the same. Each facility has its own guard (consolidation Stage 7): a connect to another one goes ahead. The
call-scoped endpoint (sched_channel.CALL_ENDPOINT, tests/test_followups_1216.py) stays as the backstop.

Counted: submit_job, open_campaign and a stop for their whole call; the bound entries of status, cancel and a block's
admission. Not counted: a nested entry of a call already counted, the re-bind tool's own call, and background tasks
(`sched_channel.detached_context`). An entry older than sched_channel.IN_FLIGHT_MAX_S is presumed stuck and blocks nothing — a re-bind
holding app.lock excepted. Review round 1 of #380: the busy words of a re-bind name where it takes the session, the
prologue of a tool call counts, a refused re-bind holds new calls off, a teardown's confirmation is never busy.
"""
from __future__ import annotations

import asyncio
import re
import shutil
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    config,
    connect,
    earlier,
    governance,
    meter,
    sched_channel,
    sched_jobs,
    server,
    stewards,
    swarm_nodes,
    work_queue,
)
from hpc_bridge.agents import Agent
from hpc_bridge.models import ConnectFacilityResult, EndpointStatus
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.test_batch_phase2a import _confirmed, _submit
from tests.test_followups_1216 import _facility_b
from tests.test_loaded_login_node import slurm  # noqa: F401 - fixture

pytestmark = [pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash"),
              pytest.mark.usefixtures("node_jobs")]
_real_target_key = connect.target_key   # before any fixture stubs it


@pytest.fixture
def connects(monkeypatch):
    """connect_facility's flow (connect._connect_facility) replaced by a recorder: the guard in server._connect_facility
    runs for real, and a call that reached the flow is in `calls`. `hold`: the flow waits for `go` (connect deciding);
    `then`: what it does once let go (a re-bind); `block`: the block terms its answer states; `rebinds`: what
    connect.target_key says of a connect the guard refused (the registry is off-limits here)."""
    c = SimpleNamespace(calls=[], hold=False, entered=asyncio.Event(), go=asyncio.Event(), then=None, block=None,
                        rebinds=True)

    async def flow(app, facility, *_a, **_kw):
        c.calls.append(facility)
        c.entered.set()
        if c.hold:
            await c.go.wait()
        if c.then is not None:
            c.then()
        return ConnectFacilityResult(phase="needs_account", facility=facility, block=c.block)

    async def nothing(*_a, **_kw):
        return None

    def target_key(_app, facility, *_a, **_kw):
        return facility if c.rebinds else None

    monkeypatch.setattr(connect, "_connect_facility", flow)
    monkeypatch.setattr(connect, "target_key", target_key)
    monkeypatch.setattr(swarm_nodes, "ensure_loop", lambda app: None)
    monkeypatch.setattr(stewards, "close_ended", nothing)
    monkeypatch.setattr(stewards, "ensure_rotation", lambda app: None)
    return c


def _hold(monkeypatch, marker: str):
    """The first login-channel command carrying `marker` waits until `go`: the tool call that sent it stays in flight."""
    real, sent, go = sched_channel._login, asyncio.Event(), asyncio.Event()

    async def login(app, cmd):
        if marker in cmd and not sent.is_set():
            sent.set()
            await go.wait()
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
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
    res = await server._connect_facility(slurm.app, "fakehpc")
    words = res.notice or ""
    assert res.phase == "busy" and res.reason == "call_in_flight", res
    assert "a call on " in words and "(submit_job, started " in words and "call again when it ends" in words, words
    assert "echo second" not in words                                  # the call's tool, never its content
    assert connects.calls == [] and _binding(slurm.app) == before      # nothing was changed
    other = await server._connect_facility(slurm.app, "otherhpc")      # another facility: no call is in its way…
    assert other.phase == "needs_account" and connects.calls == ["otherhpc"], other
    assert not any(c.rebind for c in slurm.app.calls_in_flight.values())   # …nor is it in the way of one here
    connects.calls.clear()
    go.set()
    assert (await job).phase in ("queued", "running")                  # the call in flight ends as it would have
    assert slurm.app.calls_in_flight == {}
    again = await server._connect_facility(slurm.app, "fakehpc")      # once it ended, the connect goes ahead
    assert again.phase == "needs_account" and connects.calls == ["fakehpc"], again


async def test_teardown_during_an_in_flight_cancel_answers_busy_and_changes_nothing(slurm, monkeypatch):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    reached: list[int] = []

    async def teardown_once(*_a, **_kw):
        reached.append(1)
        raise AssertionError("the teardown went ahead")

    monkeypatch.setattr("hpc_bridge.stopping._teardown_once", teardown_once)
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
    with sched_channel.bound_call(app, tool="submit_job"), sched_channel.bound_call(app, tool="status"), sched_channel.bound_call(app):
        assert [c.tool for c in app.calls_in_flight.values()] == ["submit_job"]
    assert app.calls_in_flight == {}
    with sched_channel.rebind_guard(app, "teardown_endpoint", "") as other:   # the re-bind tool's own call
        assert other is None
        with sched_channel.bound_call(app, tool="cancel"):        # its own cancel step: neither refused nor counted
            with sched_channel.rebind_guard(app, "teardown_endpoint", "") as inner:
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
        got.append(await sched_jobs.cancel(app, first.job.job_id, "abort"))
        return server.EndpointStatus(status="down", block_state="cold")

    monkeypatch.setattr("hpc_bridge.stopping._teardown_once", teardown_once)
    st = await server._teardown_endpoint(slurm.app)
    assert st.status == "down", st
    assert got and got[0].status != "refused" and slurm.sched.calls("scancel"), got


async def test_background_loops_do_not_block_a_connect(slurm, monkeypatch, connects):  # noqa: F811
    """A background task's bound entries (batch, campaign and swarm loops, a teardown's ops: `detached_context`) are
    not counted: they are long-lived and would block a connect for good."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, meter.END_MARK)
    loop = asyncio.get_running_loop().create_task(sched_jobs.status(slurm.app, first.job.job_id),
                                                  context=sched_channel.detached_context())
    await asyncio.wait_for(sent.wait(), 30)
    assert slurm.app.calls_in_flight == {}
    res = await server._connect_facility(slurm.app, "fakehpc")
    assert res.phase == "needs_account" and connects.calls == ["fakehpc"], res
    go.set()
    await loop


# ---- the race: a call that starts while connect is deciding ---------------------------------------------------------------

@pytest.mark.parametrize("tool", ["submit_job", "status", "cancel", "stop_endpoint"])
async def test_a_call_starting_while_connect_is_deciding_is_refused_and_sends_nothing(slurm, monkeypatch, connects,  # noqa: F811
                                                                                     tool):
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    job, eid = first.job.job_id, first.envelope.envelope_id
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)          # past its check, deciding
    rows = len(governance._ledger(slurm.app).jobs(envelope_id=eid))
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
    # which re-bind, and that the terms a yes was for may be old ones once it has run
    assert "a connect_facility to fakehpc, renewing the session's binding of fakehpc (endpoint fake-eid), is under way" \
        in words
    assert "make this call again — without confirm_spend first if that connect changed" in words, words
    assert "it blocks for at most " in words and "call again when it ends" not in words, words
    assert {c: len(slurm.sched.calls(c)) for c in sent_before} == sent_before        # nothing was sent
    assert len(governance._ledger(slurm.app).jobs(envelope_id=eid)) == rows                # nothing was written
    connects.go.set()
    assert (await pending).phase == "needs_account"
    assert slurm.app.calls_in_flight == {}


async def test_two_rebinds_are_left_to_their_own_ordering(slurm, monkeypatch, connects):  # noqa: F811
    """The guard sets bound calls and re-binds apart, not two re-binds: a connect queued behind another resolves again
    under app.lock, and a teardown's ops refuse a connect, as before (tests/test_failed_details.py,
    tests/test_plugin_review_fixes.py)."""
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    second = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc", route="personal"))
    for _ in range(50):
        if len(connects.calls) == 2:
            break
        await asyncio.sleep(0.01)
    assert connects.calls == ["fakehpc", "fakehpc"]                    # not busy: it went on to the flow
    assert [c.tool for c in slurm.app.calls_in_flight.values()] == ["connect_facility", "connect_facility"]
    connects.go.set()
    assert (await pending).phase == (await second).phase == "needs_account"
    assert slurm.app.calls_in_flight == {}


# ---- a stuck call --------------------------------------------------------------------------------------------------------

async def test_a_stuck_call_stops_blocking_after_the_bound(slurm, monkeypatch, connects):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert (await server._connect_facility(slurm.app, "fakehpc")).phase == "busy"
    assert sched_channel.IN_FLIGHT_MAX_S >= 300.0 + sched_channel.SYNC_WAIT_S                     # the longest legitimate call, and more
    monkeypatch.setattr(sched_channel, "IN_FLIGHT_MAX_S", 0.0)                           # …past it: presumed stuck
    res = await server._connect_facility(slurm.app, "fakehpc")
    assert res.phase == "needs_account" and connects.calls == ["fakehpc"], res
    go.set()
    await job


async def test_a_stuck_rebind_stops_refusing_calls_after_the_bound(slurm, monkeypatch, connects):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    assert (await server._status(slurm.app, first.job.job_id)).reason == "call_in_flight"
    monkeypatch.setattr(sched_channel, "IN_FLIGHT_MAX_S", 0.0)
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
    res = await server._connect_facility(slurm.app, "fakehpc")                 # agent Y's connect
    words = res.notice or ""
    assert res.phase == "busy" and "(submit_job, started " in words, res
    assert "private-to-x" not in words and "ag-x" not in words, words           # the tool, never the content
    assert connects.calls == []
    go.set()
    await job
    # …and Y's call is refused while X's connect is under way
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    out = await _submit(slurm.app, command="echo from-y", agent=y)
    assert out.phase == "busy" and out.reason == "call_in_flight", out
    connects.go.set()
    await pending


# ==== review round 1 of #380 =================================================================================================

def _rebind_entry(app, tool="connect_facility", target="fakehpc", **kw):
    """A re-bind under way, as `rebind_guard` records one (for the answers no stubbed connect reaches)."""
    key = object()
    app.calls_in_flight[key] = sched_channel.InFlight(tool, "fakehpc", "fake-eid", time.monotonic(), rebind=True,
                                                      target=target, **kw)
    return key


# ---- 1. a yes and a connect meanwhile ------------------------------------------------------------------------------------

async def test_a_block_yes_is_not_held_off_by_a_connect_to_another_facility(slurm, monkeypatch, connects):  # noqa: F811
    """BEFORE Stage 7: the one binding was moving, so a yes for A was held off, and asked again on B. Each facility has
    its own state now: a yes on A starts A's block while B is being connected."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "otherhpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    st = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                          walltime="01:00:00")
    assert st.status in ("up", "provisioning") and slurm.app.shapes["compute"].spend_confirmed, st
    connects.go.set()
    await pending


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
    app.facility.teardown = lambda *_a, **_kw: None   # an endpoint hpc-bridge stood up: one it can delete

    async def run(ap, fac, eid):   # the SSH teardown's task: its state-clearing re-bind comes last
        await go.wait()
        async with ap.lock:
            if ap.state.endpoint_id in (eid, None):
                server._torn_down(ap)                   # the real task's state clear (server._finish_teardown)
        return EndpointStatus(status="down", block_state="cold", endpoint_id=eid, notice="torn down")

    async def no_question(*_a, **_kw):
        return None

    monkeypatch.setattr("hpc_bridge.stopping._run_teardown", run)
    monkeypatch.setattr("hpc_bridge.stopping._stop_question", no_question)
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
    assert await governance.block_admission(app, "compute", partition=None) is None   # a poll: its early answer, sent nothing
    eu = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, partition="main", walltime="01:00:00")
    assert eu.status == "busy" and eu.reason == "call_in_flight" and eu.block_state == "warm", eu


# ---- the busy answers no other test reaches ------------------------------------------------------------------------------

async def test_open_campaign_cancel_campaign_and_a_blocks_admission_answer_busy(slurm, monkeypatch):  # noqa: F811
    app = slurm.app
    await _confirmed(app, command="sleep 3600", envelope={"cap": 400})
    _rebind_entry(app)
    oc = await server._open_campaign(app, pool={"max_blocks": 1}, confirm_spend=True)
    assert oc.phase == "busy" and oc.reason == "call_in_flight", oc
    assert (oc.notice or "").startswith("Not opened, and not refused: a connect_facility to fakehpc"), oc
    cc = await work_queue.cancel_campaign(app, "camp-000000000000", "abort")
    assert cc.status == "refused" and cc.mode == "abort", cc
    assert (cc.notice or "").startswith("camp-000000000000: nothing was cancelled — a connect_facility"), cc
    ba = await governance.block_admission(app, "compute", partition="main",
                                          sizing={"walltime": "01:00:00", "whole_node": True})
    assert ba is not None and ba.status == "busy" and ba.reason == "call_in_flight", ba
    assert (ba.notice or "").startswith("Nothing was started: a connect_facility"), ba


# ---- 3. a tool call's prologue counts --------------------------------------------------------------------------------------

@pytest.mark.parametrize("tool", ["submit_job", "open_campaign"])
async def test_a_connect_during_a_tool_calls_prologue_answers_busy(slurm, monkeypatch, connects, tool):  # noqa: F811
    """BEFORE: the earlier-blocks read before submit_job's (or open_campaign's) bound entry was not counted, and a
    connect re-bound under it."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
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
    res = await server._connect_facility(slurm.app, "fakehpc")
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
    assert (await server._connect_facility(slurm.app, "fakehpc")).phase == "busy"     # Z's connect, refused
    out = await server._status(slurm.app, first.job.job_id, agent=y)                    # Y's NEW call: held off
    words = out.notice or ""
    assert out.reason == "call_in_flight", out
    assert "a connect_facility to fakehpc, renewing the session's binding of fakehpc (endpoint fake-eid), is waiting" in words
    assert "it holds new calls for at most " in words, words
    go.set()
    assert (await xs).phase in ("queued", "running")                                   # X's call ran to its end
    res = await server._connect_facility(slurm.app, "fakehpc")                        # Z again: it goes ahead
    assert res.phase == "needs_account" and slurm.app.rebind_waiting is None, res


async def test_a_waiting_rebind_stops_holding_calls_off_after_its_wait(slurm, monkeypatch, connects):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert (await server._connect_facility(slurm.app, "fakehpc")).phase == "busy"
    assert sched_channel.REBIND_WAIT_S == 60.0
    monkeypatch.setattr(sched_channel, "REBIND_WAIT_S", 0.0)                 # never retried: past its wait
    go.set()
    await job
    out = await server._status(slurm.app, first.job.job_id)
    assert out.reason != "call_in_flight" and out.kind == "job", out


# ---- 5. a re-bind holding app.lock is never presumed stuck -----------------------------------------------------------------

async def test_a_rebind_holding_app_lock_is_bounded_by_its_bring_up(slurm, monkeypatch):  # noqa: F811
    """BEFORE: a first SSH bootstrap (steps of up to 900 s under app.lock) outlived IN_FLIGHT_MAX_S, and calls started
    under it. Bounded by its bring-up while at the lock (no call could send meanwhile), the words with a figure (round
    2, F6); IN_FLIGHT_MAX_S again once it lets go."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    app = slurm.app
    monkeypatch.setattr(sched_channel, "IN_FLIGHT_MAX_S", 0.0)
    assert sched_channel.REBIND_AT_LOCK_MAX_S == 4 * 900.0 + 300.0
    with sched_channel.rebind_guard(app, "connect_facility", "fakehpc"):
        async with sched_channel.rebind_lock(app):
            entry = next(iter(app.calls_in_flight.values()))
            assert entry.at_lock and entry.lock_since is not None
            words = sched_channel.in_flight_words(entry)
            assert re.search(r"it blocks for at most 6[45] min more", words), words
            ctx = __import__("contextvars").copy_context()
            ctx.run(sched_channel.REBINDING.set, None)                    # another tool call's context
            blocked = await asyncio.get_running_loop().create_task(server._status(app, first.job.job_id),
                                                                   context=ctx)
            assert blocked.reason == "call_in_flight", blocked
        assert not next(iter(app.calls_in_flight.values())).at_lock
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
        seen["entries"] = [(c.tool, c.target, c.at_lock) for c in app.calls_in_flight.values()]
        monkeypatch.setattr(sched_channel, "IN_FLIGHT_MAX_S", 0.0)
        seen["blocks"] = sched_channel._blocking(app, rebind=True)
        return await server._connect_facility(app, "lmodfac", ssh_host=HOST)

    first, other = await asyncio.gather(server._connect_facility(app, "lmodfac", ssh_host=HOST, details=_details()),
                                        second())
    assert seen["entries"] == [("connect_facility", "lmodfac", True)]
    assert seen["blocks"] is not None and seen["blocks"].at_lock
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
    assert slurm.app.calls_in_flight == {} and sched_channel.COUNTED.get() is None


async def test_a_cancelled_connect_leaves_no_entry(slurm, monkeypatch, connects):  # noqa: F811
    connects.hold = True
    pending = asyncio.ensure_future(server._connect_facility(slurm.app, "fakehpc"))
    await asyncio.wait_for(connects.entered.wait(), 30)
    assert [c.rebind for c in slurm.app.calls_in_flight.values()] == [True]
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert slurm.app.calls_in_flight == {} and sched_channel.REBINDING.get() is None


async def test_a_raising_call_or_connect_leaves_no_entry(slurm, monkeypatch, connects):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})

    async def boom(*_a, **_kw):
        raise RuntimeError("boom")

    monkeypatch.setattr(sched_channel, "_login", boom)
    try:
        await _submit(slurm.app, command="echo second")
    except RuntimeError:
        pass
    assert slurm.app.calls_in_flight == {}
    monkeypatch.setattr(connect, "_connect_facility", boom)
    with pytest.raises(RuntimeError):
        await server._connect_facility(slurm.app, "fakehpc")
    assert slurm.app.calls_in_flight == {} and sched_channel.REBINDING.get() is None


# ==== review round 2 of #380 =================================================================================================

@pytest.mark.parametrize("case", ["a typo", "two routes, none named", "one it cannot place from here"])
async def test_a_connect_that_would_never_rebind_holds_nothing_off(slurm, monkeypatch, case):  # noqa: F811
    """P1. BEFORE: connect_facility("no-such-facility") refused for a call in flight left the marker, and the stop was
    refused for a minute after — for a connect that would only have failed (or asked which route)."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _offline_copy("anvil")                               # the registry's offline copy knows it (local data only)
    facility = {"a typo": "no-such-facility", "two routes, none named": "anvil"}.get(case, "fakehpc")
    assert connect.target_key(slurm.app, "anvil", None, None, "personal") == "anvil-personal"   # a route named
    assert connect.target_key(slurm.app, facility, None, None, None) is None
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    res = await server._connect_facility(slurm.app, facility)
    assert (res.phase == "busy") is (facility == "fakehpc"), res   # only on the facility the call is on
    assert slurm.app.rebind_waiting is None
    go.set()
    await job
    st = await server._stop_endpoint(slurm.app, jobs="keep")
    assert st.reason != "call_in_flight", st
    out = await server._status(slurm.app, first.job.job_id)
    assert out.reason != "call_in_flight", out


async def test_a_waiting_rebind_never_holds_a_stop_or_a_cancel_off(slurm, monkeypatch, connects):  # noqa: F811
    """F1: the calls that only reduce spend never wait behind a connect that may not happen; they still respect one
    under way."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    assert (await server._connect_facility(slurm.app, "fakehpc")).phase == "busy"
    assert slurm.app.rebind_waiting is not None                                  # a connect that would re-bind
    go.set()
    await job
    assert (await server._status(slurm.app, first.job.job_id)).reason == "call_in_flight"   # held off
    cancel = await server._cancel(slurm.app, first.job.job_id, "drain")
    assert "nothing was cancelled — a connect_facility" not in (cancel.notice or ""), cancel
    stop = await server._stop_endpoint(slurm.app, jobs="keep")
    assert stop.reason != "call_in_flight", stop
    _rebind_entry(slurm.app)                                                     # one under way: respected
    assert (await server._stop_endpoint(slurm.app, jobs="keep")).reason == "call_in_flight"


async def test_a_rebind_waiting_for_app_lock_is_not_presumed_stuck(slurm, monkeypatch):  # noqa: F811
    """P3. BEFORE: a re-bind waiting FOR app.lock (behind an uncounted holder: run_shell's bootstrap) was presumed stuck
    after IN_FLIGHT_MAX_S, a counted call got in, and the re-bind landed under it."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    app = slurm.app
    monkeypatch.setattr(sched_channel, "IN_FLIGHT_MAX_S", 0.0)    # stands for > 300 s + SYNC_WAIT_S at the lock
    await app.lock.acquire()                             # the uncounted holder
    at_lock = asyncio.Event()

    async def connect_like():
        with sched_channel.rebind_guard(app, "connect_facility", "fakehpc") as other:
            assert other is None
            at_lock.set()
            async with sched_channel.rebind_lock(app):             # as connect._connect: marked before it waits for the lock
                pass

    c = asyncio.ensure_future(connect_like())
    await asyncio.wait_for(at_lock.wait(), 30)
    await asyncio.sleep(0)                               # it is waiting for the lock now
    assert [(e.at_lock, e.lock_since) for e in app.calls_in_flight.values()] == [(True, None)]
    ctx = __import__("contextvars").copy_context()
    ctx.run(sched_channel.REBINDING.set, None)                    # another tool call's context

    async def counted():
        with sched_channel.counts_in_flight(app, "submit_job", "fakehpc", app.state.endpoint_id):
            return "admitted"

    with pytest.raises(sched_channel.CallInFlight):
        await asyncio.get_running_loop().create_task(counted(), context=ctx)
    app.lock.release()
    await c
    assert app.calls_in_flight == {}


async def test_a_submit_bound_at_its_entry_sends_nothing_after_a_move_in_its_prologue(slurm, monkeypatch):  # noqa: F811
    """F2: the call is bound from the server's entry, so a move that lands during its prologue (a re-bind past its
    bound) is caught by the backstop — it had snapshotted the endpoint only after the prologue, on B."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sched_b, _theirs, rebind = _facility_b(slurm)
    real = earlier.refresh

    async def refresh(app, eid, run_login, **kw):        # the prologue's read: the session moves under it
        rebind()
        return await real(app, eid, run_login, **kw)

    monkeypatch.setattr(earlier, "refresh", refresh)
    out = await _submit(slurm.app, command="echo meant-for-A")
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert sched_b.calls("sbatch") == [] and len(slurm.sched.calls("sbatch")) == 1
    rows = governance._ledger(slurm.app).jobs(envelope_id=first.envelope.envelope_id)
    assert [r["id"] for r in rows if r.get("state") != "refused"] == [first.job.job_id], rows


async def test_a_stop_held_off_by_a_teardown_is_told_to_call_again(slurm, monkeypatch):  # noqa: F811
    """F4. BEFORE: "this call needs connect_facility to fakehpc first" — for a stop, with nothing left to stop."""
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _rebind_entry(slurm.app, tool="teardown_endpoint", target="")
    st = await server._stop_endpoint(slurm.app, jobs="keep")
    words = st.notice or ""
    assert st.status == "busy" and st.reason == "call_in_flight", st
    assert "a teardown_endpoint of fakehpc (endpoint fake-eid) is under way" in words, words
    assert "call stop_endpoint again: with the endpoint torn down it answers down" in words, words
    assert "connect_facility" not in words, words


# ==== review round 3 of #380 =================================================================================================

def _offline_copy(name: str):
    """The registry's offline copy (the catalog cache make_catalog keeps) holding a two-route entry under `name`."""
    from hpc_bridge.catalog.search import cache_file
    from tests.test_facility_routes import _two

    path = cache_file(config.plugin_data_dir() / "catalog-cache", name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_two().model_dump_json())


def _on_anvil_personal(app):
    """The session bound to that entry's personal route."""
    from tests.test_facility_routes import _two

    app.bound_entry = _two().route("personal")


class _CountingCatalog:
    """A registry that counts its reads and never answers until `gate` (None: answers None at once)."""

    def __init__(self, gate=None):
        self.gets, self.gate = 0, gate

    async def get(self, machine_id):
        self.gets += 1
        if self.gate is not None:
            await self.gate.wait()


async def test_a_busy_connect_reads_local_data_only(slurm, monkeypatch, connects):  # noqa: F811
    """A (P1). BEFORE: target_key read the live registry (a Globus Search get_subject, a post_search on a 404 — 11–22 s
    of SDK retries in an outage — and catalog-cache writes) inside a busy answer."""
    from hpc_bridge import binding

    monkeypatch.setattr(connect, "target_key", _real_target_key)   # the real one, past the fixture's stub
    cat = _CountingCatalog()
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    _offline_copy("anvil")
    _on_anvil_personal(slurm.app)
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    res = await server._connect_facility(slurm.app, "anvil", route="personal")
    assert res.phase == "busy" and cat.gets == 0, (res, cat.gets)        # no registry read
    assert slurm.app.rebind_waiting is not None                          # the offline copy: it would re-bind
    assert connect.target_key(slurm.app, "never-seen", None, None, None) is None   # a miss: no marker
    go.set()
    await job


async def test_no_stale_marker_after_another_rebind_went_ahead(slurm, monkeypatch, connects):  # noqa: F811
    """B (P2). BEFORE: the marker was set AFTER target_key's await; a re-bind that went ahead meanwhile was followed
    by a marker for a connect that would never come, and calls were held off for it."""
    from hpc_bridge import binding

    monkeypatch.setattr(connect, "target_key", _real_target_key)
    cat = _CountingCatalog(gate=asyncio.Event())                         # a registry read would never return
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    _offline_copy("anvil")
    _on_anvil_personal(slurm.app)
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sent, go = _hold(monkeypatch, "HPCB_JOB_SH")
    job = await _in_flight(_submit(slurm.app, command="echo second"), sent)
    c1 = await asyncio.wait_for(server._connect_facility(slurm.app, "anvil", route="personal"), 5)
    assert c1.phase == "busy" and slurm.app.rebind_waiting is not None   # answered at once, marker set then
    go.set()
    await job
    c2 = await server._connect_facility(slurm.app, "anvil", route="personal")   # another re-bind goes ahead
    assert c2.phase == "needs_account" and slurm.app.rebind_waiting is None
    out = await server._status(slurm.app, first.job.job_id)
    assert out.reason != "call_in_flight", out


async def test_an_env_repair_in_the_prologue_is_the_same_request(slurm, monkeypatch):  # noqa: F811
    """D (P4). BEFORE (round 2): the binding taken at the server entry made a submit whose prologue met an env repair
    (same facility and route, a new endpoint id) answer busy/endpoint_changed once, where it had queued."""
    import dataclasses

    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 40})
    real, n = earlier.refresh, {"k": 0}

    async def refresh(app, eid, run_login, **kw):         # an env repair's new id, same facility, in the prologue
        n["k"] += 1
        if n["k"] == 1:
            app.state = dataclasses.replace(app.state, endpoint_id="fake-eid-repaired")
        return await real(app, app.state.endpoint_id, run_login, **kw)

    monkeypatch.setattr(earlier, "refresh", refresh)
    out = await _submit(slurm.app, command="echo one")
    assert out.phase == "queued", out


async def test_the_at_lock_bound_counts_from_when_the_lock_is_held(slurm, monkeypatch):  # noqa: F811
    """E. BEFORE: the 65-min budget counted from the re-bind's start, its login gate and its wait behind another lock
    holder included. Now: kept while it waits for the lock, bounded from when it holds it."""
    app = slurm.app
    monkeypatch.setattr(sched_channel, "IN_FLIGHT_MAX_S", 0.0)
    monkeypatch.setattr(sched_channel, "REBIND_AT_LOCK_MAX_S", 0.3)
    await app.lock.acquire()                              # another holder
    holding, release = asyncio.Event(), asyncio.Event()

    async def connect_like():
        with sched_channel.rebind_guard(app, "connect_facility", "fakehpc"):
            async with sched_channel.rebind_lock(app):
                holding.set()
                await release.wait()

    c = asyncio.ensure_future(connect_like())
    await asyncio.sleep(0.4)                              # waiting longer than the bound: still kept
    [entry] = app.calls_in_flight.values()
    assert entry.at_lock and entry.lock_since is None and sched_channel._blocking(app, rebind=True) is not None
    assert "while it waits for the session's lock" in sched_channel.in_flight_words(entry)
    app.lock.release()
    await asyncio.wait_for(holding.wait(), 5)
    assert sched_channel._blocking(app, rebind=True) is not None   # its bring-up's budget starts now
    await asyncio.sleep(0.4)
    assert sched_channel._blocking(app, rebind=True) is None       # past it, counted from holding the lock
    release.set()
    await c
    assert app.calls_in_flight == {}

