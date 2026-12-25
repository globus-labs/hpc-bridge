"""Review round 2 of #212's hold: nothing is sent to a held block request, and only a stop or a teardown ends a hold.

1. a batch already running when its block became held sent its next row there — a task to that block request starts
   its user endpoint again and submits another job on the old yes: admission (and the stop's cancel marker) refuse a
   held block, and the batch pauses saying why;
2. a restarted server on a facility endpoint ignored the held mark: it said the facility "may still start one for its
   check", asked nothing, and its yes sent a check straight to the held config — it names the job that may be queued
   and asks first, as on an SSH endpoint;
3. a later block on the same partition and account dropped a facility stop's held entry, as if the held job were that
   block: a held job is a scheduler job of its own, named until a stop or teardown;
4. a second held submit on the same terms replaced the first held entry: both are named;
5. a new confirmation upserting a config-keyed record kept its stale `held` mark, so a later server called a legitimate
   block (job 40) held: a new confirmation's request clears the mark.
"""
import pytest

from hpc_bridge import server, work_queue
from hpc_bridge.runner import CanaryResult, _failed_canary
from hpc_bridge.server import _ensure_endpoint_up, _stop_endpoint
from tests.fakes import MEP_UUID
from tests.support.runners import _FakeRunner, _Res
from tests.test_batch_phase1 import _batch_app, _ok_report, _start
from tests.test_rejected_words import (  # noqa: F401  (_short_gap: the autouse fixture its cells need)
    RECEIPT,
    TIMED_OUT,
    _short_gap,
)
from tests.test_restart_block_record import _answer, _mep_server, _open

_MAYBE = "may have queued a job"


async def test_1_a_running_batch_never_sends_a_row_to_a_block_that_became_held():
    app, rt, runner = await _batch_app(remaining_s=900.0, workers=2)   # one row at a time
    out = await _start(app, n=3)
    bid = out.batch_id
    run = app.batches[bid]
    assert len(runner.commands) == 1
    runner.futures[0].finish(_ok_report(0))
    work_queue._collect(app, run)                       # row 0 settled: nothing of ours on the block now
    runner._canary = _failed_canary(RECEIPT)       # the next check meets a submit that may have queued its job
    held = await _ensure_endpoint_up(app, recheck=True)
    assert held.status == "provisioning" and rt.block.may_be_queued is not None
    sent, checks = len(runner.commands), runner.canaries
    await work_queue.tick(app, bid)
    st = work_queue._status_of(app, bid)
    assert len(runner.commands) == sent and runner.canaries == checks, "a row or a check went to the held block"
    assert "Paused: the compute block is held" in (st.notice or ""), (st.phase, st.notice)
    # the cancel marker is a task to the block too: refused while it is held
    assert "held" in (run.backend._marker_block_why_not(app) or "")


@pytest.mark.parametrize("exc,why", [(RECEIPT, "its submit command exited 0"),
                                     (TIMED_OUT, "its submit command timed out")], ids=["exit_0", "timed_out"])
async def test_2_a_later_server_on_a_facility_endpoint_names_a_held_request_and_asks_first(monkeypatch, exc, why):
    s1 = _mep_server(monkeypatch, earlier_dead=False)
    s1._r = _FakeRunner(MEP_UUID, _Res(0, "ok", ""), canary_result=_failed_canary(exc))
    s1.runner_factory = lambda eid, user_endpoint_config=None, **_kw: s1._r
    await server._connect_facility(s1, "globus1")
    assert (await _ensure_endpoint_up(s1, partition="compute", confirm_spend=True)).status == "provisioning"
    assert [r["held"] for r in _open(MEP_UUID)] == [why]
    s2 = _mep_server(monkeypatch)
    s2._r = _FakeRunner(MEP_UUID, _Res(0, "ok", ""), canary_result=_answer("300"))
    s2.runner_factory = lambda eid, user_endpoint_config=None, **_kw: s2._r
    res = await server._connect_facility(s2, "globus1")
    assert _MAYBE in res.notice and why in res.notice, res.notice
    assert "may still start one for its check" not in res.notice
    first = await _ensure_endpoint_up(s2, partition="compute", confirm_spend=True)
    assert first.status == "needs_confirmation" and s2._r.canaries == 0, (first.status, s2._r.canaries)
    assert _MAYBE in first.notice
    # the yes after that is given knowing: it may send its check
    second = await _ensure_endpoint_up(s2, partition="compute", confirm_spend=True)
    assert second.status == "up" and s2._r.canaries == 1


async def _mep_app(monkeypatch):
    from tests.fakes import fake_mep_entry
    from tests.test_mep_server import _acct_app
    from tests.test_mep_server import _connect as _connect_mep

    app = _acct_app()
    await _connect_mep(app, monkeypatch, entry=fake_mep_entry(account_required=True))
    world = {"canary": _failed_canary(TIMED_OUT)}
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, "", ""), canary_result=world["canary"])
    return app, world


async def _confirm(app):
    return await _ensure_endpoint_up(app, shape="compute", partition="compute", account="hpcbmep", confirm_spend=True)


async def test_3_a_later_block_on_the_same_terms_never_drops_a_held_job_from_the_stops(monkeypatch):
    app, world = await _mep_app(monkeypatch)
    assert (await _confirm(app)).status == "provisioning"
    assert _MAYBE in (await _stop_endpoint(app)).notice
    world["canary"] = CanaryResult(ok=True, worker_host="c1", worker_python="3.12.3", worker_dill="0.3.9",
                                   worker_job="200")
    assert (await _confirm(app)).status == "up"
    stop2 = await _stop_endpoint(app)
    assert "Scheduler job 200" in stop2.notice and _MAYBE in stop2.notice, stop2.notice


async def test_4_a_second_held_submit_on_the_same_terms_keeps_the_first_named(monkeypatch):
    app, _world = await _mep_app(monkeypatch)
    assert (await _confirm(app)).status == "provisioning"
    await _stop_endpoint(app)
    assert (await _confirm(app)).status == "provisioning"
    stop2 = await _stop_endpoint(app)
    assert len([b for b in app.left_blocks if b.kind == "held"]) == 2
    assert stop2.notice.count(_MAYBE) == 2, stop2.notice


async def test_5_a_new_confirmation_clears_a_stale_held_mark_on_the_record_it_takes_over(monkeypatch):
    def on(app, canary):
        r = _FakeRunner(MEP_UUID, _Res(0, "ok", ""), canary_result=canary)
        app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: r
        return r

    s1 = _mep_server(monkeypatch, earlier_dead=False)            # a facility endpoint: requests keyed by config
    runner = on(s1, _failed_canary(RECEIPT))
    await server._connect_facility(s1, "globus1")
    assert (await _ensure_endpoint_up(s1, partition="a", confirm_spend=True)).status == "provisioning"
    assert [r["held"] for r in _open(MEP_UUID)] == ["its submit command exited 0"]
    await _ensure_endpoint_up(s1, partition="b")                 # a switch: the hold ends, nothing confirmed
    runner._canary = _answer("40")
    up = await _ensure_endpoint_up(s1, partition="a", confirm_spend=True)   # back, and the user's yes: it comes up
    assert up.status == "up"
    assert [(r["job"], r["held"]) for r in _open(MEP_UUID)] == [("40", None)]
    s2 = _mep_server(monkeypatch, job="40")
    res = await server._connect_facility(s2, "globus1")
    assert _MAYBE not in res.notice and "job 40" in res.notice, res.notice
