"""Review round 1 of #212's hold: a held block (its submit may have queued a job) stays held, and named, everywhere.

Within one server process the hold held, but five paths around it forgot it:
1. a restarted server took the held block request's open record for an earlier block to REUSE: its connect offered "a
   yes to them reuses it instead of starting a second block", and the yes sent a check to that request — the check the
   hold exists to prevent — then said "no second block was started";
2. run_batch on a held block recorded the batch and waited for a first check that is never sent;
3. the idle presumption reaped a held block that had been up before, and the re-ask dropped the job that may be queued;
4. a facility endpoint's stop after a hold said "No block of ours is known to be running there";
5. a reconnect after a hold said "Nothing is started or billed yet".
The held request is marked on the durable record (`held`), so a later server names it and never reuses it; run_batch
refuses on a held block, recording nothing; the presumption leaves a held block alone; and a stop or a reconnect names
the job that may be queued.
"""
import pytest

from hpc_bridge import server
from hpc_bridge.runner import CanaryResult, _failed_canary
from hpc_bridge.server import _ensure_endpoint_up, _stop_endpoint
from tests.support.runners import _FakeRunner, _Res
from tests.test_rejected_words import (  # noqa: F401  (_short_gap: the autouse fixture its cells need)
    RECEIPT,
    TIMED_OUT,
    _short_gap,
    _ssh_app,
)
from tests.test_restart_block_record import EID, _answer, _connect, _listing, _open, _server, _Slurm
from tests.test_spend_void import _HELD, _checks, _compute_runners


@pytest.mark.parametrize("exc", [RECEIPT, TIMED_OUT], ids=["exit_0", "timed_out"])
@pytest.mark.parametrize("landed", [True, False], ids=["job_listed", "no_pilot_yet"])
async def test_1_a_later_server_names_a_held_request_and_never_reuses_it(monkeypatch, exc, landed):
    fac = _Slurm()
    s1 = _server(monkeypatch, fac, canary=_failed_canary(exc), earlier_dead=False)
    await _connect(s1)
    assert (await _ensure_endpoint_up(s1, confirm_spend=True)).status == "provisioning"
    n = int(s1.shapes["compute"].user_endpoint_config["hpcb_block"])
    assert [r["held"] for r in _open(EID)] == [
        "its submit command timed out" if exc is TIMED_OUT else "its submit command exited 0"]
    # the server ends; a later one binds the same endpoint
    s2 = _server(monkeypatch, fac, canary=_answer("100"))
    res, _ = await _connect(s2, _listing("99", n=n, state="PENDING", reason="Priority") if landed else "")
    assert "reuses it" not in res.notice and "may have queued a job" in res.notice, res.notice
    assert ("job 99" in res.notice) is landed
    assert "starts a second block beside it" in res.notice
    # the yes is asked again, naming it; the yes after that is a NEW block request — never a check to the held one
    first = await _ensure_endpoint_up(s2, confirm_spend=True)
    assert first.status == "needs_confirmation" and "may have queued a job" in first.notice
    second = await _ensure_endpoint_up(s2, confirm_spend=True)
    built = [u.get("hpcb_block") for u in s2.built if u.get("compute")]
    assert n not in built and built, (built, n)
    assert "Reused block" not in (second.notice or "") and "no second block was started" not in (second.notice or "")


async def test_2_run_batch_on_a_held_block_is_refused_with_the_held_words_and_records_nothing(monkeypatch):
    app = _ssh_app()
    app.batch_autoloop = False
    built = _compute_runners(app, RECEIPT)
    assert (await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)).status == "provisioning"
    out = await server._run_batch(app, command="echo {x}", rows=[{"x": i} for i in range(3)], task_walltime_s=60,
                                  cores=1)
    assert out.phase == "refused" and out.batch_id is None, out
    assert out.notice.startswith("Nothing was recorded or started") and _HELD in out.notice, out.notice
    listed = await server._status(app, None)
    assert not listed.entries, listed.entries
    assert _checks(built) == 1


async def test_3_a_held_block_that_had_been_up_is_never_presumed_reaped(monkeypatch):
    from hpc_bridge import warmth

    app = _ssh_app()
    ok = CanaryResult(ok=True, worker_host="c1", worker_python="3.12.3", worker_dill="0.3.9", worker_job="101")
    runners: list[_FakeRunner] = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, _Res(0, "", ""), canary_result=ok)
        runners.append(r)
        return r

    app.runner_factory = factory
    assert (await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)).status == "up"
    rt = app.shapes["compute"]
    for r in runners:
        r._canary = _failed_canary(RECEIPT)   # parsl's replacement submit exits 0 with no id read
    held = await _ensure_endpoint_up(app, recheck=True)
    assert held.status == "provisioning" and rt.block.may_be_queued is not None and rt.block.since is not None
    sent = sum(r.canaries for r in runners)
    shift = (warmth._idle_window(app) or 600) + 3600   # the first block's idle window passes
    rt.block.since -= shift
    rt.block.last_proof_at = (rt.block.last_proof_at or rt.block.since) - shift
    after = await _ensure_endpoint_up(app)
    rt2 = app.shapes["compute"]
    assert after.status == "provisioning" and _HELD in after.notice, after.notice
    assert rt2 is rt and rt.block.may_be_queued is not None and rt.spend_confirmed and rt.reap.why is None
    assert sum(r.canaries for r in runners) == sent


async def test_4_a_facility_stop_after_a_hold_names_the_held_block_and_ends_the_hold(monkeypatch):
    from tests.fakes import fake_mep_entry
    from tests.test_mep_server import _acct_app
    from tests.test_mep_server import _connect as _connect_mep

    app = _acct_app()
    await _connect_mep(app, monkeypatch, entry=fake_mep_entry(account_required=True))
    built = _compute_runners(app, TIMED_OUT)
    res = await _ensure_endpoint_up(app, shape="compute", partition="compute", account="hpcbmep", confirm_spend=True)
    assert res.status == "provisioning" and _HELD in res.notice
    stop = await _stop_endpoint(app)
    assert stop.status == "draining" and stop.block_state != "cold" and stop.spend_stopped is False, stop
    assert "No block of ours is known to be running there" not in stop.notice
    assert ("its submit command timed out, and parsl read no job id, so a job of it may be queued and billing"
            in stop.notice), stop.notice
    assert "The user finds it with" in stop.notice
    # the hold ended with the stop: a block after it is the user's yes again
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    assert _checks(built) == 1


async def test_5_a_reconnect_after_a_hold_names_the_job_that_may_be_queued(monkeypatch):
    fac = _Slurm()
    s1 = _server(monkeypatch, fac, canary=_failed_canary(RECEIPT), earlier_dead=False)
    await _connect(s1)
    assert (await _ensure_endpoint_up(s1, confirm_spend=True)).status == "provisioning"
    again, _ = await _connect(s1)
    assert "Nothing is started or billed yet" not in again.notice, again.notice
    assert "Nothing new is started or billed by this connect" in again.notice
    assert ("its submit command exited 0, and parsl read no job id, so a job of it may be queued and billing"
            in again.notice), again.notice
