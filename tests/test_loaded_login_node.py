"""A heavily loaded login node (Polaris personal route, hpc-bridge 0.1.34, issues #367 and #368).

ALCF Polaris's login node ran at a load of ~280 on 256 threads all day. The login shape's check took 7–8 s there — its
canary is cut by its own walltime at 7 s (CANARY_TIMEOUT_S less one) and the answer still has to travel back — and
hpc-bridge waited 8 s for it (`config.CANARY_TIMEOUT_S`). Each answer landed just after its call stopped waiting; the next
call came more than 30 s later (`runner._CANARY_FRESH_S`), set that answer aside as too old and sent another check, which
landed late again: the login shape answered `cold_start` ("allocating nodes…") all day.

What these tests pin (commit 1, the root cause):
- the login shape learns its wait from its own answers (`GlobusRunner.check_wait`): after an answer that took A s, the
  next check waits max(CANARY_TIMEOUT_S, 1.5 × A), capped at CANARY_TIMEOUT_MAX_S, and eases back down as answers come
  fast again; a billed shape's wait is unchanged;
- the canary's own walltime stays the base wait's (one shell function, never one per learnt wait);
- an answer that lands after a call's wait — while that call still looks it up, or before the next call within the
  freshness window — counts as warm for the call that sees it.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import threading
import time

import pytest

from hpc_bridge import runner as runner_mod
from hpc_bridge import warmth
from hpc_bridge.config import CANARY_TIMEOUT_MAX_S
from hpc_bridge.profile import Profile
from hpc_bridge.runner import GlobusRunner
from hpc_bridge.server import AppCtx, _ensure_endpoint_up
from tests.fakes import FakeFacility

pytest.importorskip("globus_compute_sdk")

_CANARY_OUT = "HPCB_CANARY\n3.13.18 0.4.0 polaris-login-02\nHPCB_JOB \n"
_LOGIN_UEC = {"provider_type": "LocalProvider", "max_workers_per_node": 1, "compute": False}
_BILLED_UEC = {"compute": True, "walltime": "00:30:00"}
BASE = 0.3      # the check's base wait in these tests (8 s in production)
SLOW = 0.5      # how long the loaded login node takes to answer a check


class _Res:
    def __init__(self, stdout="", rc=0, stderr=""):
        self.stdout, self.returncode, self.stderr = stdout, rc, stderr


class _SlowNode:
    """An SDK Executor whose login worker answers each task `delay` seconds after it is sent (a loaded login node),
    over a result stream that works. `delays`: the delay of each task in turn (the last one repeats)."""

    def __init__(self, delays):
        self.delays = list(delays)
        self.sent: list[concurrent.futures.Future] = []
        self.timers: list[threading.Timer] = []

    def submit(self, fn, **kw):
        fut: concurrent.futures.Future = concurrent.futures.Future()
        fut.task_id = f"tid-{len(self.sent) + 1}"
        delay = self.delays.pop(0) if len(self.delays) > 1 else self.delays[0]
        self.sent.append(fut)
        t = threading.Timer(delay, lambda: fut.done() or fut.set_result(_Res(_CANARY_OUT)))
        t.daemon = True
        t.start()
        self.timers.append(t)
        return fut

    def shutdown(self, wait=True, cancel_futures=False):
        for t in self.timers:
            t.cancel()


def _runner(delays, uec, made=None):
    def factory():
        ex = _SlowNode(delays)
        if made is not None:
            made.append(ex)
        return ex
    return GlobusRunner("eid", executor_factory=factory, timeout=BASE, walltime=60.0, user_endpoint_config=uec)


def _age(r: GlobusRunner, seconds: float) -> None:
    """The current check's answer as if it had landed `seconds` earlier (an agent's next call, that much later)."""
    assert r._canary_done_at is not None
    r._canary_done_at -= seconds


# ---- the runner: the login shape learns its wait -----------------------------------------------------------------------

async def test_a_login_check_answered_after_its_wait_makes_the_next_one_wait_longer():
    made: list = []
    r = _runner([SLOW], _LOGIN_UEC, made)
    first = await r.canary(timeout=BASE)
    assert first.error == "timeout"                       # the loaded node answered after the wait
    await asyncio.sleep(SLOW)                             # ...and its answer landed
    assert r.check_wait(BASE) >= 1.4 * SLOW               # learnt: ~1.5 × the answer's time
    _age(r, 31.0)                                         # the agent's next call, 31 s later: a new check goes
    second = await r.canary(timeout=BASE)
    assert second.ok and len(made[0].sent) == 2           # sent, and it landed inside the longer wait
    # the canary's own walltime is the base wait's: one shell function, never one per learnt wait
    assert list(r._shell_fns) == [2.0]


async def test_a_billed_shape_keeps_its_fixed_wait():
    made: list = []
    r = _runner([SLOW], _BILLED_UEC, made)
    assert (await r.canary(timeout=BASE)).error == "timeout"
    await asyncio.sleep(SLOW)
    assert r.check_wait(BASE) == BASE                     # a billed shape never learns
    _age(r, 31.0)
    second = await r.canary(timeout=BASE)
    assert second.error == "timeout" and len(made[0].sent) == 2


def test_the_learnt_wait_is_capped_and_eases_back_down_when_answers_are_fast_again():
    r = GlobusRunner("eid", executor_factory=lambda: None, timeout=8.0, user_endpoint_config=_LOGIN_UEC)
    assert r.check_wait(8.0) == 8.0                       # nothing learnt yet: the base
    r._canary_sent_mono = 100.0
    r._learn_from(109.0)                                  # an answer after 9 s (a loaded node)
    assert r.check_wait(8.0) == pytest.approx(13.5)
    r._learn_from(100.0 + 500.0)                          # a 500 s answer: capped
    assert r.check_wait(8.0) == CANARY_TIMEOUT_MAX_S
    waits = []
    for _ in range(12):                                   # fast answers again (1 s): it eases back, never below the base
        r._learn_from(101.0)
        waits.append(r.check_wait(8.0))
    assert waits == sorted(waits, reverse=True) and waits[0] < CANARY_TIMEOUT_MAX_S and waits[-1] == 8.0
    r._learn_from(99.0)                                   # an answer "before" its send: nothing learnt from it
    assert r.check_wait(8.0) == 8.0


async def test_a_late_answer_within_the_freshness_window_is_warm_for_the_next_call():
    made: list = []
    r = _runner([SLOW], _LOGIN_UEC, made)
    assert (await r.canary(timeout=BASE)).error == "timeout"
    await asyncio.sleep(SLOW)
    _age(r, 20.0)                                         # the next call 20 s after it landed: still fresh
    got = await r.canary(timeout=BASE)
    assert got.ok and len(made[0].sent) == 1              # that answer, read: no second check


async def test_an_answer_that_lands_while_the_call_looks_it_up_is_that_calls_answer():
    """The wait ended; the call looks its check up at the service; meanwhile the result stream brings the answer. It is
    this call's answer (warm), not a timeout."""
    made: list = []
    r = _runner([30.0], _LOGIN_UEC, made)                 # (the node itself would answer far later)

    async def look_up(fut, *, force=False):
        fut.set_result(_Res(_CANARY_OUT))                  # the stream brings it during the look
        return                                            # (and the service could not be read)

    r.look_up = look_up                                   # type: ignore[method-assign]
    got = await r.canary(timeout=BASE)
    assert got.ok and got.worker_host == "polaris-login-02"


# ---- the incident, end to end: a slow login node is warm from the second call --------------------------------------

async def test_a_slow_login_node_is_warm_from_the_second_call(monkeypatch):
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: BASE)
    made: list = []
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())

    def factory(eid, user_endpoint_config=None, walltime=None, timeout=120.0, **_kw):
        def ex():
            e = _SlowNode([SLOW])
            made.append(e)
            return e
        return GlobusRunner(eid, executor_factory=ex, timeout=BASE, walltime=walltime,
                            user_endpoint_config=user_endpoint_config)

    app.runner_factory = factory
    first = await _ensure_endpoint_up(app, shape="login")
    assert first.status == "provisioning"                 # the first check is late: the wait has not learnt yet
    await asyncio.sleep(SLOW)
    _age(app.shapes["login"].runner, 120.0)               # the agent comes back two minutes later
    up = await _ensure_endpoint_up(app, shape="login")
    assert up.status == "up"                              # the second check waited long enough
    assert sum(len(e.sent) for e in made) == 2


def test_the_factor_is_documented_on_the_runner():
    assert runner_mod.CHECK_WAIT_FACTOR == 1.5


async def test_a_check_still_out_says_how_long_the_call_waited():
    r = _runner([30.0], _LOGIN_UEC)
    r._wait_learnt = 0.45                                  # learnt from an earlier slow answer
    got = await r.canary(timeout=BASE)
    assert got.error == "timeout" and got.wait_s == pytest.approx(0.45)


def test_the_login_check_notice_says_the_node_answers_slowly_when_the_wait_grew():
    from hpc_bridge.notices.block import _login_check_notice
    from hpc_bridge.runner import CanaryResult

    slow = CanaryResult(ok=False, error="timeout", service="pending", out_s=14.0, task_id="t-1", wait_s=13.5)
    words = _login_check_notice(slow) or ""
    assert "answered its checks slowly" in words and "up to 14 s" in words and "allocating" not in words
    usual = CanaryResult(ok=False, error="timeout", service="pending", out_s=9.0, task_id="t-1", wait_s=8.0)
    assert "slowly" not in (_login_check_notice(usual) or "")


# ==== commit 2 (#367): cancel when the login channel does not run it; a job the scheduler has ended is ended ==========
# The worlds of tests/test_batch_phase2a.py: the login shape is this machine's bash, a fake Slurm / PBS on its PATH.

from types import SimpleNamespace  # noqa: E402

from hpc_bridge import jobs  # noqa: E402
from hpc_bridge.models import ShellOutcome  # noqa: E402
from tests.fake_sched import FakeSched  # noqa: E402
from tests.test_batch_phase2a import WORKQ, _app, _confirmed  # noqa: E402

_COLD = ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60, notice="allocating nodes…")


@pytest.fixture
def pbs(tmp_path):
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched, scheduler="pbs", partitions=[WORKQ]))


@pytest.fixture
def slurm(tmp_path):
    sched = FakeSched(tmp_path / "sched", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched))


def _login_answers(monkeypatch, answer, *, only=None):
    """hpc-bridge's login channel answers `answer` (a ShellOutcome) to every command — or only to those containing
    `only` — instead of running it: what a cold or busy login worker hands back."""
    real = jobs._login

    async def fake(app, cmd):
        if only is None or only in cmd:
            return answer
        return await real(app, cmd)

    monkeypatch.setattr(jobs, "_login", fake)


async def _queued_pbs(pbs):
    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq", envelope={"cap": 20})
    return out.job.job_id, out.job.native_id


async def test_a_cancel_the_cold_login_channel_never_ran_says_nothing_was_sent_and_how_to_end_it(pbs, monkeypatch):
    job, native = await _queued_pbs(pbs)
    _login_answers(monkeypatch, _COLD)
    res = await jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert res.status == "draining", res
    assert "the login channel did not run the cancel" in words and "nothing was sent" in words, words
    assert f"`qdel {native}`" in words and "call cancel" in words, words
    assert "cut short" not in words and "rc ?" not in words and "allocating" not in words, words
    assert pbs.sched.calls("qdel") == []                       # nothing reached the scheduler


async def test_on_slurm_the_same_answer_names_scancel(slurm, monkeypatch):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _login_answers(monkeypatch, _COLD)
    res = await jobs.cancel(slurm.app, out.job.job_id, "abort")
    assert f"`scancel {out.job.native_id}`" in (res.notice or "") and "nothing was sent" in (res.notice or "")


async def test_a_cancel_still_running_past_its_wait_says_it_may_have_reached_the_scheduler(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    _login_answers(monkeypatch, ShellOutcome(phase="running", block_state="warm", task_id="login-7",
                                             notice="still running"), only="HPCB_CANCEL_END")
    res = await jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert "gave no answer to the cancel" in words and "may or may not have reached" in words, words
    assert "nothing was sent" not in words and "cut short" not in words, words


async def test_a_queued_pbs_job_qdeld_reads_cancelled_never_failed_and_the_cancel_is_down(pbs):
    """OpenPBS ends a queued job a qdel deletes as `F` with no Exit_status and no stime (the fake cluster's own image,
    2026-12-15): it was read FAILED — "had already ended (not cancelled)"."""
    job, native = await _queued_pbs(pbs)
    res = await jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert res.status == "down", res
    assert f"cancelled: {native}" in words and "had already ended" not in words, words
    row = jobs._ledger(pbs.app).job(job)
    assert row["state"] == "cancelled" and row["sched_state"] == "CANCELLED", row


async def test_a_pbs_job_the_server_lists_no_more_after_the_qdel_has_ended(pbs):
    """A server with no job history: the qdel'd job vanishes from every listing. The cancel's own read of what is
    still current (no -x) no longer lists it: it has ended."""
    job, native = await _queued_pbs(pbs)
    pbs.sched.knob(no_history=True)
    res = await jobs.cancel(pbs.app, job, "abort")
    assert res.status == "down", res
    assert native in (res.notice or "") and "lists it no more" in (res.notice or ""), res.notice
    row = jobs._ledger(pbs.app).job(job)
    assert row["state"] == "cancelled" and row["meter_source"] == "unlisted", row


async def test_on_slurm_a_job_squeue_lists_no_more_after_the_scancel_has_ended(slurm):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    slurm.sched.knob(hide_sacct=[out.job.native_id])          # slurmdbd has not recorded the cancel yet
    res = await jobs.cancel(slurm.app, out.job.job_id, "abort")
    assert res.status == "down" and "lists it no more" in (res.notice or ""), res


async def test_a_job_still_exiting_after_the_qdel_is_said_listed_and_one_unread_is_never_said_listed(pbs):
    job, native = await _queued_pbs(pbs)
    pbs.sched.set(native.split(".")[0], state="RUNNING", elapsed=60, start_time=time.time() - 60)
    pbs.sched.knob(cancel_lag=5)                              # exiting (E) for a while after the qdel
    res = await jobs.cancel(pbs.app, job, "abort")
    assert res.status == "draining" and f"cancel sent, still listed by the scheduler: {native}" in (res.notice or "")
    pbs.sched.knob(qselect_fail=True)                         # the scheduler cannot be read after the next qdel
    again = await jobs.cancel(pbs.app, job, "abort")
    words = again.notice or ""
    assert again.status == "draining" and "still listed by the scheduler" not in words, words
    assert "not known" in words and native in words, words


# ==== commit 3 (#368): the meter's words while the login channel is cold; a refusal only unread jobs cause ===========

def _metered_long_ago(app, job_id, seconds):
    """The job's (and its envelope's) last reading that worked as if made `seconds` ago."""
    led = jobs._ledger(app)
    row = led.job(job_id)
    led.update_job(job_id, metered_at=time.time() - seconds)
    led.update_envelope(row["envelope_id"], metered_at=time.time() - seconds)


async def test_a_job_the_meter_cannot_read_names_qstat_on_pbs_and_says_how_old_the_view_is(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    await jobs.status(pbs.app, job)                           # read once
    _metered_long_ago(pbs.app, job, 3000)
    pbs.sched.knob(qselect_fail=True)                         # a reading that fails: the job is "missing" since
    await jobs.status(pbs.app, job)
    assert jobs._ledger(pbs.app).job(job)["meter_source"] == "missing"
    pbs.sched.knob(qselect_fail=False)
    _login_answers(monkeypatch, _COLD)                        # and now the login channel is cold
    st = await jobs.status(pbs.app, job)
    words = st.notice or ""
    assert "sacct" not in words and "qstat" in words, words
    assert "this is the ledger's last view, last read 50 m ago" in words, words   # the last reading that WORKED
    assert "allocating" not in words and "login channel is still starting" in words, words


async def test_on_slurm_the_note_names_sacct(slurm):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    slurm.sched.knob(hide_sacct=[out.job.native_id], hide_squeue=[out.job.native_id])
    st = await jobs.status(slurm.app, out.job.job_id)
    assert "sacct did not list it" in (st.notice or "") and "qstat" not in (st.notice or "")


async def test_an_envelope_the_meter_cannot_read_says_it_is_the_ledgers_last_view_and_how_old(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    await jobs.status(pbs.app, job)
    _metered_long_ago(pbs.app, job, 2 * 3600 + 5 * 60)
    _login_answers(monkeypatch, _COLD)
    env = jobs._ledger(pbs.app).job(job)["envelope_id"]
    st = await jobs.status(pbs.app, env)
    words = st.notice or ""
    assert "Not read just now" in words and "last read 2 h 5 m ago" in words, words
    assert "allocating" not in words, words


async def test_the_meters_error_never_relays_the_cold_login_shapes_allocating_words(pbs, monkeypatch):
    await _queued_pbs(pbs)
    _login_answers(monkeypatch, _COLD)
    t = await jobs.tick(pbs.app)
    assert not t.ok and "allocating" not in t.error and "login channel is still starting" in t.error, t.error


async def test_a_job_that_fits_once_unread_jobs_are_read_is_busy_meter_unread_not_exhausted(pbs, monkeypatch):
    """Envelope cap 10 (WORKQ: 4 units an hour). A 2-hour job (8) was read queued; then the meter cannot read. A 1-hour
    job (4) does not fit while the unread job is held at its worst case, but would at what it had charged when last
    read (nothing): busy, meter_unread — the yes kept, call again — never envelope_exhausted (a new spend question)."""
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="02:00:00",
                             envelope={"cap": 10})
    await jobs.status(pbs.app, first.job.job_id)               # read: queued, holding its 8
    _login_answers(monkeypatch, _COLD)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="01:00:00")
    assert out.phase == "busy" and out.reason == "meter_unread", (out.phase, out.reason, out.notice)
    assert "worst case" in (out.notice or "") and "no new yes" in (out.notice or ""), out.notice
    env = jobs._ledger(pbs.app).envelope(first.envelope.envelope_id)
    assert env["state"] != "exhausted", env


async def test_a_job_that_would_not_fit_even_then_is_envelope_exhausted(pbs, monkeypatch):
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="02:00:00",
                             envelope={"cap": 10})
    await jobs.status(pbs.app, first.job.job_id)
    _login_answers(monkeypatch, _COLD)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="03:00:00")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", (out.phase, out.reason)


async def test_a_job_refused_while_the_meter_reads_fine_is_envelope_exhausted(pbs):
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="02:00:00",
                             envelope={"cap": 10})
    await jobs.status(pbs.app, first.job.job_id)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="01:00:00")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", (out.phase, out.reason)
