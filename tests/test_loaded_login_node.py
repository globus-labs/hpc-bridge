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
    await asyncio.sleep(SLOW)                             # ...and its answer landed: the first, a start — not learnt
    assert r.check_wait(BASE) == BASE
    _age(r, 31.0)                                         # the agent's next call, 31 s later: a new check goes
    assert (await r.canary(timeout=BASE)).error == "timeout"
    await asyncio.sleep(SLOW)
    assert r.check_wait(BASE) >= 1.4 * SLOW               # learnt: ~1.5 × the answer's time
    _age(r, 31.0)
    third = await r.canary(timeout=BASE)
    assert third.ok and len(made[0].sent) == 3            # sent, and it landed inside the longer wait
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
    r._canary_sent_mono = 90.0
    r._learn_from(91.0)                                   # no proof of the worker before it (a start): not learnt
    r._canary_sent_mono, r._proof_at_send = 100.0, 91.0   # the worker answered 9 s before this check went out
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

async def test_a_slow_login_node_is_warm_from_the_third_call(monkeypatch):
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
    await asyncio.sleep(SLOW)                             # (its answer, the first after a start, is not learnt)
    _age(app.shapes["login"].runner, 120.0)               # the agent comes back two minutes later
    second = await _ensure_endpoint_up(app, shape="login")
    assert second.status == "provisioning"                # late again: now learnt
    await asyncio.sleep(SLOW)
    _age(app.shapes["login"].runner, 120.0)
    up = await _ensure_endpoint_up(app, shape="login")
    assert up.status == "up"                              # the third check waited long enough
    assert sum(len(e.sent) for e in made) == 3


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

from hpc_bridge import governance, sched_channel, sched_jobs  # noqa: E402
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
    real = sched_channel._login

    async def fake(app, cmd):
        if only is None or only in cmd:
            return answer
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", fake)


async def _queued_pbs(pbs):
    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq", envelope={"cap": 20})
    return out.job.job_id, out.job.native_id


async def test_a_cancel_the_cold_login_channel_never_ran_says_nothing_was_sent_and_how_to_end_it(pbs, monkeypatch):
    job, native = await _queued_pbs(pbs)
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert res.status == "draining", res
    # (the channel named once: the follow-up PR's review round 2, item 7)
    assert "the cancel was not run (hpc-bridge's login channel is still starting" in words, words
    assert "nothing was sent" in words and words.count("login channel") == 1, words
    assert f"`qdel {native}`" in words and "call cancel" in words, words
    assert "cut short" not in words and "rc ?" not in words and "allocating" not in words, words
    assert pbs.sched.calls("qdel") == []                       # nothing reached the scheduler


async def test_on_slurm_the_same_answer_names_scancel(slurm, monkeypatch):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(slurm.app, out.job.job_id, "abort")
    assert f"`scancel {out.job.native_id}`" in (res.notice or "") and "nothing was sent" in (res.notice or "")


async def test_a_cancel_still_running_past_its_wait_says_it_may_have_reached_the_scheduler(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    _login_answers(monkeypatch, ShellOutcome(phase="running", block_state="warm", task_id="login-7",
                                             notice="still running"), only="HPCB_CANCEL_END")
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert "gave no answer to the cancel" in words and "may or may not have reached" in words, words
    assert "nothing was sent" not in words and "cut short" not in words, words


async def test_a_queued_pbs_job_qdeld_reads_cancelled_never_failed_and_the_cancel_is_down(pbs):
    """OpenPBS ends a queued job a qdel deletes as `F` with no Exit_status and no stime (the fake cluster's own image,
    2026-12-15): it was read FAILED — "had already ended (not cancelled)"."""
    job, native = await _queued_pbs(pbs)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert res.status == "down", res
    assert f"cancelled: {native}" in words and "had already ended" not in words, words
    row = governance._ledger(pbs.app).job(job)
    assert row["state"] == "cancelled" and row["sched_state"] == "CANCELLED", row


async def test_a_pbs_job_the_server_lists_no_more_after_the_qdel_has_ended(pbs):
    """A server with no job history: the qdel'd job vanishes from every listing. The cancel's own read of what is
    still current (no -x) no longer lists it: it has ended."""
    job, native = await _queued_pbs(pbs)
    pbs.sched.knob(no_history=True)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    assert res.status == "down", res
    assert native in (res.notice or "") and "lists it no more" in (res.notice or ""), res.notice
    row = governance._ledger(pbs.app).job(job)
    assert row["state"] == "ended" and row["meter_source"] == "unlisted", row   # how it ended: not known (r1, I)


async def test_on_slurm_a_job_squeue_lists_no_more_after_the_scancel_has_ended(slurm):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    slurm.sched.knob(hide_sacct=[out.job.native_id])          # slurmdbd has not recorded the cancel yet
    res = await sched_jobs.cancel(slurm.app, out.job.job_id, "abort")
    assert res.status == "down" and "lists it no more" in (res.notice or ""), res


async def test_a_job_still_exiting_after_the_qdel_is_said_listed_and_one_unread_is_never_said_listed(pbs):
    job, native = await _queued_pbs(pbs)
    pbs.sched.set(native.split(".")[0], state="RUNNING", elapsed=60, start_time=time.time() - 60)
    pbs.sched.knob(cancel_lag=5)                              # exiting (E) for a while after the qdel
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    assert res.status == "draining" and f"cancel sent, still listed by the scheduler: {native}" in (res.notice or "")
    pbs.sched.knob(qselect_fail=True)                         # the scheduler cannot be read after the next qdel
    again = await sched_jobs.cancel(pbs.app, job, "abort")
    words = again.notice or ""
    assert again.status == "draining" and "still listed by the scheduler" not in words, words
    assert "not known" in words and native in words, words


# ==== commit 3 (#368): the meter's words while the login channel is cold; a refusal only unread jobs cause ===========

def _metered_long_ago(app, job_id, seconds):
    """The job's (and its envelope's) last reading that worked as if made `seconds` ago."""
    led = governance._ledger(app)
    row = led.job(job_id)
    led.update_job(job_id, metered_at=time.time() - seconds)
    led.update_envelope(row["envelope_id"], metered_at=time.time() - seconds)


async def test_a_job_the_meter_cannot_read_names_qstat_on_pbs_and_says_how_old_the_view_is(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    await sched_jobs.status(pbs.app, job)                           # read once
    _metered_long_ago(pbs.app, job, 3000)
    pbs.sched.knob(qselect_fail=True)                         # a reading that fails: the job is "missing" since
    await sched_jobs.status(pbs.app, job)
    assert governance._ledger(pbs.app).job(job)["meter_source"] == "missing"
    pbs.sched.knob(qselect_fail=False)
    _login_answers(monkeypatch, _COLD)                        # and now the login channel is cold
    st = await sched_jobs.status(pbs.app, job)
    words = st.notice or ""
    assert "sacct" not in words and "qstat" in words, words
    assert "this is the ledger's last view, last read 50 m ago" in words, words   # the last reading that WORKED
    assert "allocating" not in words and "login channel is still starting" in words, words


async def test_on_slurm_the_note_names_sacct(slurm):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    slurm.sched.knob(hide_sacct=[out.job.native_id], hide_squeue=[out.job.native_id])
    st = await sched_jobs.status(slurm.app, out.job.job_id)
    assert "sacct did not list it" in (st.notice or "") and "qstat" not in (st.notice or "")


async def test_an_envelope_the_meter_cannot_read_says_it_is_the_ledgers_last_view_and_how_old(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    await sched_jobs.status(pbs.app, job)
    _metered_long_ago(pbs.app, job, 2 * 3600 + 5 * 60)
    _login_answers(monkeypatch, _COLD)
    env = governance._ledger(pbs.app).job(job)["envelope_id"]
    st = await sched_jobs.status(pbs.app, env)
    words = st.notice or ""
    assert "Not read just now" in words and "last read 2 h 5 m ago" in words, words
    assert "allocating" not in words, words


async def test_the_meters_error_never_relays_the_cold_login_shapes_allocating_words(pbs, monkeypatch):
    await _queued_pbs(pbs)
    _login_answers(monkeypatch, _COLD)
    t = await governance.tick(pbs.app)
    assert not t.ok and "allocating" not in t.error and "login channel is still starting" in t.error, t.error


async def test_a_job_that_fits_once_unread_jobs_are_read_is_busy_meter_unread_not_exhausted(pbs, monkeypatch):
    """Envelope cap 10 (WORKQ: 4 units an hour). A 2-hour job (8) was read queued; then the meter cannot read. A 1-hour
    job (4) does not fit while the unread job is held at its worst case, but would at what it had charged when last
    read (nothing): busy, meter_unread — the yes kept, call again — never envelope_exhausted (a new spend question)."""
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="02:00:00",
                             envelope={"cap": 10})
    await sched_jobs.status(pbs.app, first.job.job_id)               # read: queued, holding its 8
    _login_answers(monkeypatch, _COLD)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="01:00:00")
    assert out.phase == "busy" and out.reason == "meter_unread", (out.phase, out.reason, out.notice)
    assert "worst case" in (out.notice or "") and "no new yes" in (out.notice or ""), out.notice
    env = governance._ledger(pbs.app).envelope(first.envelope.envelope_id)
    assert env["state"] != "exhausted", env


async def test_a_job_that_would_not_fit_even_then_is_envelope_exhausted(pbs, monkeypatch):
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="02:00:00",
                             envelope={"cap": 10})
    await sched_jobs.status(pbs.app, first.job.job_id)
    _login_answers(monkeypatch, _COLD)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="03:00:00")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", (out.phase, out.reason)


async def test_a_job_refused_while_the_meter_reads_fine_is_envelope_exhausted(pbs):
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="02:00:00",
                             envelope={"cap": 10})
    await sched_jobs.status(pbs.app, first.job.job_id)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="01:00:00")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", (out.phase, out.reason)


# ==== commit 4: the meter's read survives a large history; a cut answer says it was cut ===============================
# A live check (2026-12-15): Polaris's meter read for a user with 28 jobs of PBS history is ~113 KB, pretty-printed one
# attribute a line. The SDK keeps only the LAST `runner.SNIPPET_LINES` (2,001) lines of a stream: QSTAT_MARK at the top
# was lost, `parse_pbs` found no body and said "qstat did not answer in time", and an envelope's first job was never
# admitted (busy/meter_unread forever).

import json  # noqa: E402
import os  # noqa: E402
import shutil  # noqa: E402
import subprocess  # noqa: E402
import sys  # noqa: E402

from hpc_bridge import meter  # noqa: E402
from hpc_bridge.runner import SNIPPET_LINES  # noqa: E402


def _polaris_job(i: int, state: str) -> dict:
    t = time.strftime("%a %b %d %H:%M:%S %Y", time.gmtime(1797000000 + 600 * i))
    host = "polaris-login-02.hsn.cm.polaris.alcf.anl.gov"
    j = {
        "Job_Name": f"hpcb-job-{i:012x}", "Job_Owner": f"someuser@{host}", "job_state": state, "queue": "preemptable",
        "server": "polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov", "Account_Name": "Diaspora", "Checkpoint": "u",
        "ctime": t, "Error_Path": f"{host}:/home/someuser/hpc-bridge/jobs/job-{i:012x}/hpcb-job.e{9000000 + i}",
        "Hold_Types": "n", "Join_Path": "n", "Keep_Files": "n", "Mail_Points": "a", "mtime": t,
        "Output_Path": f"{host}:/home/someuser/hpc-bridge/jobs/job-{i:012x}/hpcb-job.o{9000000 + i}",
        "Priority": 0, "qtime": t, "Rerunable": "False",
        "Resource_List": {"filesystems": "home:eagle", "ncpus": 640, "ngpus": 40, "nodect": 10,
                          "place": "scatter:excl", "select": "10:ncpus=64:ngpus=4", "walltime": "01:15:00"},
        "substate": 92 if state == "F" else 10, "comment": "Job run at Tue Dec 15 at 15:00 on (x3006c0s13b0n0:ncpus=64)",
        "etime": t, "run_count": 1, "eligible_time": "00:00:00", "Submit_arguments": f"/home/someuser/job-{i}/job.sh",
        "project": "Diaspora", "Submit_Host": host,
        "Variable_List": {**{f"PBS_O_{k}": f"/value/of/{k.lower()}/for/job/{i}" for k in
                             ("HOME", "LANG", "LOGNAME", "PATH", "MAIL", "SHELL", "WORKDIR", "SYSTEM", "QUEUE", "HOST")},
                          **{f"HPCB_VAR_{n}": "x" * 30 for n in range(16)}},
    }
    if state in ("F", "R"):
        j["stime"] = t
        j["exec_host"] = "+".join(f"x3006c0s{n}b0n0/0*64" for n in range(10))
        j["exec_vnode"] = "+".join(f"(x3006c0s{n}b0n0:ncpus=64:ngpus=4)" for n in range(10))
        j["resources_used"] = {"cpupercent": 0, "cput": "00:00:01", "mem": "1024kb", "ncpus": 640, "vmem": "1024kb",
                               "walltime": "00:41:46"}
    if state == "F":
        j["Exit_status"] = 0
        j["obittime"] = t
    return j


def _history_json() -> str:
    """28 jobs of a Polaris user's PBS history as `qstat -x -f -F json` prints it: ~118 KB, over 2,001 lines."""
    jobs_ = {f"{9000000 + i}.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov":
             _polaris_job(i, "F" if i < 22 else ("R" if i < 23 else "Q")) for i in range(28)}
    # read the moment the running job (#22, started 600 × 22 s in) had used its 41 m 46 s: the clock reads true
    return json.dumps({"timestamp": 1797000000 + 600 * 22 + 2506, "pbs_version": "2022.1.6",
                       "pbs_server": "polaris-pbs-01", "Jobs": jobs_}, indent=4)


def _sdk_cut(text: str) -> str:
    """What the SDK's ShellFunction hands back of a stream: its last SNIPPET_LINES lines, read as the SDK reads them
    (`file.readlines()`: newlines only — never str.splitlines, which also splits on RS)."""
    import io

    return "".join(io.StringIO(text).readlines()[-SNIPPET_LINES:])


def test_the_fixture_is_the_size_the_live_check_found():
    text = _history_json()
    assert 100_000 < len(text) < 130_000 and len(text.splitlines()) > SNIPPET_LINES


def test_a_cut_pbs_answer_says_it_was_cut_never_that_qstat_did_not_answer_in_time():
    raw = f"{meter.QSTAT_MARK}\n{_history_json()}\nHPCB_QSTAT_RC=0\n{meter.END_MARK}\n"
    view = meter.parse_pbs(_sdk_cut(raw))
    assert not view.ok and "cut" in view.error and "did not answer in time" not in view.error, view.error


def test_a_cut_slurm_answer_is_never_an_ok_view_with_rows_missing():
    """Before: the sacct section's start cut away, its rows were silently empty and the view still `ok` — every job
    hpc-bridge did not start was dropped from the envelope's count."""
    rows = "\n".join(f"{1000 + i}|other|COMPLETED|60|60|billing=4|billing=4|cpu|acct|0:0|None|1797000000"
                     for i in range(3000))
    raw = (f"{meter.SACCT_MARK}\n{rows}\nHPCB_SACCT_RC=0\n{meter.SQUEUE_MARK}\nHPCB_SQUEUE_RC=0\n"
           f"{meter.CLOCK_MARK}1797020000\n{meter.END_MARK}\n")
    view = meter.parse_slurm(_sdk_cut(raw))
    assert not view.ok and "cut" in view.error, (view.ok, view.error, len(view.rows))


def _run_node(cmd: str, bindir) -> str:
    env = {"PATH": f"{bindir}:{os.environ.get('PATH', '/usr/bin:/bin')}", "USER": "someuser", "HOME": str(bindir)}
    return subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, env=env, timeout=60).stdout


def _write_in(bindir, name: str, text: str, mode: int = 0o644) -> None:
    """Write `text` to `bindir/name` — a plain file in the test's own tmp directory, never anything a link points at:
    a symlink there is refused (lstat first, then O_NOFOLLOW, which fails with ELOOP on one made in between). A stub
    once followed a link to this machine's own python3 and overwrote it (2026-12-15)."""
    if os.sep in name or name in ("", ".", ".."):
        raise ValueError(f"not a plain name: {name!r}")
    p = os.path.join(os.fspath(bindir), name)
    if os.path.islink(p):
        raise PermissionError(f"refusing to write through the symlink {p}")
    fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, mode)
    os.fchmod(fd, mode)   # the opened file itself (O_CREAT's mode is masked by the umask)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def _fake_cmd(bindir, name: str, body: str) -> None:
    """A stub command `name` in `bindir` (a shell script; never a link to a real executable)."""
    _write_in(bindir, name, "#!/bin/sh\n" + body, 0o755)


def test_a_stub_is_never_written_through_a_symlink(tmp_path):
    victim = tmp_path / "real-executable"
    _write_in(tmp_path, "real-executable", "#!/bin/sh\necho real\n", 0o755)
    os.symlink(victim, tmp_path / "python3")
    with pytest.raises(PermissionError):
        _fake_cmd(tmp_path, "python3", "exit 127\n")
    assert victim.read_text() == "#!/bin/sh\necho real\n"          # untouched
    with pytest.raises(ValueError):
        _write_in(tmp_path, "../escape", "x")


def test_the_fixture_writes_wrappers_never_links(pbs_node):
    assert not any(p.is_symlink() for p in pbs_node.iterdir())


@pytest.fixture
def pbs_node(tmp_path):
    """A login node's PATH with a PBS whose history is the 28-job fixture, and `python3` this test's own interpreter."""
    _write_in(tmp_path, "history.json", _history_json())
    _fake_cmd(tmp_path, "qselect", "".join(f"echo {9000000 + i}.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov\n"
                                           for i in range(28)))
    _fake_cmd(tmp_path, "qstat", f"cat {tmp_path / 'history.json'}\n")
    # a wrapper script, NEVER a symlink to the interpreter: a later write to this path must not reach the interpreter
    _fake_cmd(tmp_path, "python3", f'exec "{sys.executable}" "$@"\n')
    return tmp_path


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_the_pbs_read_of_a_large_history_comes_back_whole_through_the_sdks_cut(pbs_node):
    out = _run_node(meter.pbs_cmd(), pbs_node)
    assert len(out.splitlines()) < 10 and len(out) < 40_000, (len(out.splitlines()), len(out))   # reduced, one line
    view = meter.parse_pbs(_sdk_cut(out))
    assert view.ok, view.error
    assert len(view.rows) == 28 and view.clock == 1797015706.0 and view.verified
    done = view.rows["9000000"][0]
    assert done.state == "COMPLETED" and done.elapsed_s >= 41 * 60 + 46 and done.nodes == 10.0
    assert view.live == {"9000022": "RUNNING"} | {str(9000000 + i): "PENDING" for i in range(23, 28)}


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_a_node_whose_python_cannot_reduce_it_sends_the_whole_answer_on_one_line(pbs_node):
    _fake_cmd(pbs_node, "python3", "exit 127\n")             # no usable python on this node
    _fake_cmd(pbs_node, "python", "exit 127\n")
    out = _run_node(meter.pbs_cmd(), pbs_node)
    assert len(out.splitlines()) < 10, len(out.splitlines())
    view = meter.parse_pbs(_sdk_cut(out))
    assert view.ok and len(view.rows) == 28, view.error


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_the_slurm_read_of_many_jobs_comes_back_whole_through_the_sdks_cut(tmp_path):
    rows = "".join(f"{1000 + i}|other|COMPLETED|60|60|billing=4|billing=4|cpu|acct|0:0|None|1797000000\n"
                   for i in range(3000))
    _write_in(tmp_path, "sacct.out", rows)
    _write_in(tmp_path, "squeue.out", "".join(f"{5000 + i}|PENDING|0:00|1:00:00|4|cpu|Priority|q{i}\n"
                                              for i in range(2500)))
    _fake_cmd(tmp_path, "sacct", f"cat {tmp_path / 'sacct.out'}\n")
    _fake_cmd(tmp_path, "squeue", f"cat {tmp_path / 'squeue.out'}\n")
    out = _run_node(meter.slurm_cmd("now-3600"), tmp_path)
    view = meter.parse_slurm(_sdk_cut(out))
    assert view.ok, view.error
    assert len(view.rows) == 3000 and len(view.live) == 2500 and view.clock is not None


# ==== commit 5: the cancel's qdel and the meter's read over an SSH connection ALREADY open, and nothing else ========
# Approved by the user, narrowly: when the login shape cannot run a scheduler command and the user's ControlMaster for
# that facility is already open (`ssh -O check`), the cancel's qdel/scancel of OUR job ids and the meter's read go over
# it — BatchMode, ControlMaster=no (never a new master), bounded, and the answer says so.

from hpc_bridge.facility.remote import SlurmFacility, SshTarget, same_login  # noqa: E402

_ALIAS = "polaris.alcf.anl.gov"
_PIN = "140.221.112.12"


def _alias_t(user="u", control_dir="/tmp/cm"):
    return SshTarget(host=_ALIAS, user=user, control_dir=control_dir)


def _pinned_t(user="u", control_dir="/tmp/cm"):
    return SshTarget(host=_PIN, user=user, control_dir=control_dir, ssh_alias=_ALIAS, host_key_alias=_ALIAS)


def test_same_login_is_the_same_alias_user_and_socket_directory_only():
    assert same_login(_pinned_t(), _alias_t()) and same_login(_alias_t(), _pinned_t())
    assert not same_login(_pinned_t(user="other"), _alias_t())
    assert not same_login(_pinned_t(control_dir="/elsewhere"), _alias_t())
    assert not same_login(SshTarget(host="anvil.rcac.purdue.edu", user="u", control_dir="/tmp/cm"), _alias_t())
    assert not same_login(None, _alias_t())


def test_a_run_over_an_open_master_goes_only_through_that_master():
    argv = _pinned_t().mux_argv("/tmp/cm/0123abcd", "true")
    words = " ".join(argv)
    assert argv[:3] == ["ssh", "-F", "/dev/null"]                          # no config: no jump host, no LocalCommand
    assert "ControlMaster=no" in words and "ControlMaster=auto" not in words and "ControlPersist" not in words
    assert "ProxyCommand=false" in words and "BatchMode=yes" in words      # a socket gone: no connection at all
    assert "ControlPath=/tmp/cm/0123abcd" in words and "%C" not in words   # the literal path, worked out before
    assert "ControlMaster=auto" in " ".join(_pinned_t().argv("true"))      # every other run: as before


async def test_open_master_rides_the_pinned_node_the_alias_or_a_kept_pin_of_the_same_login_only(monkeypatch):
    open_ = set()
    monkeypatch.setattr(SshTarget, "resolved_control_path", lambda self, timeout=10.0: f"/sock/{self.host}/{self.user}")
    monkeypatch.setattr(SshTarget, "mux_alive", lambda self, socket, timeout=10.0: self in open_)

    def _got(t):
        return (t, f"/sock/{t.host}/{t.user}")

    def fac(target):
        return SimpleNamespace(cli=SimpleNamespace(target=target), alias=_ALIAS,
                               _alias_target=lambda: SlurmFacility._alias_target(SimpleNamespace(
                                   cli=SimpleNamespace(target=target), alias=_ALIAS)))

    assert await SlurmFacility.open_master(fac(_pinned_t())) is None          # nothing open: nothing sent
    open_.add(_alias_t())
    assert await SlurmFacility.open_master(fac(_pinned_t())) == _got(_alias_t())    # the alias's own master
    open_.clear()
    open_.add(_pinned_t())
    assert await SlurmFacility.open_master(fac(_alias_t()), {_ALIAS: _pinned_t()}) == _got(_pinned_t())   # a kept pin
    assert await SlurmFacility.open_master(fac(_alias_t()), {_ALIAS: _pinned_t(user="x")}) is None  # another user's
    assert await SlurmFacility.open_master(fac(SshTarget(host=_ALIAS, user="u"))) is None           # no multiplexing


class _UsersSsh:
    """The facility's `over_open_master` on this machine: the user's ControlMaster open (or not), the script run under
    bash with the fake scheduler on its PATH, every script recorded."""

    def __init__(self, sched, home, *, open_=True):
        self.sched, self.home, self.open, self.scripts = sched, home, open_, []

    async def __call__(self, script, *, timeout, kept=None):
        if not self.open:
            return None
        self.scripts.append(script)
        env = {**self.sched.env(), "HOME": str(self.home)}
        p = subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env, timeout=timeout)
        return _ALIAS, p.returncode, p.stdout, p.stderr


def _users_ssh(world, *, open_=True):
    ssh = _UsersSsh(world.sched, world.tmp, open_=open_)
    world.app.facility.over_open_master = ssh
    return ssh


async def test_a_cancel_the_cold_login_channel_cannot_run_goes_over_the_users_open_ssh_connection(pbs, monkeypatch):
    job, native = await _queued_pbs(pbs)
    ssh = _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert res.status == "down" and f"cancelled: {native}" in words, words
    assert "The cancel was sent over an SSH connection already open to polaris.alcf.anl.gov" in words, words
    assert any(native in c for c in pbs.sched.calls("qdel"))
    assert len(ssh.scripts) == 2 and "qdel" in ssh.scripts[0] and meter.QSTAT_MARK in ssh.scripts[1]   # cancel, read


async def test_with_no_open_connection_nothing_is_sent_and_the_answer_is_todays(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    ssh = _users_ssh(pbs, open_=False)
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    assert res.status == "draining" and "nothing was sent" in (res.notice or "") and ssh.scripts == []
    assert pbs.sched.calls("qdel") == []


async def test_the_meters_read_goes_over_the_open_connection_and_says_so(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD)
    st = await sched_jobs.status(pbs.app, job)
    words = st.notice or ""
    assert "Not read just now" not in words, words
    assert "The scheduler was read over an SSH connection already open to polaris.alcf.anl.gov" in words, words


async def test_nothing_else_ever_goes_over_it(pbs, monkeypatch):
    """A cold login shape with the user's connection open: submit_job's write and qsub never go over it — only the
    meter's reads do; and an agent's run_shell on the login shape answers cold as before."""
    first = await _confirmed(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 20})
    await sched_jobs.status(pbs.app, first.job.job_id)
    ssh = _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD)
    from hpc_bridge import server

    await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="01:00:00")
    assert ssh.scripts and all(meter.QSTAT_MARK in s and "qsub" not in s and "job.sh" not in s for s in ssh.scripts)
    n = len(ssh.scripts)
    monkeypatch.setattr("hpc_bridge.commands._ensure_warm_runner", _cold_runner)
    out = await server._run_shell(pbs.app, "qdel 1", shape="login", agent_call=True)
    assert out.phase == "cold_start" and len(ssh.scripts) == n


async def _cold_runner(app, shape):
    return "provisioning"


async def test_a_stops_cancel_of_our_jobs_never_goes_over_it(pbs, monkeypatch):
    """Only the cancel tool's qdel rides the user's connection: a stop's jobs="cancel" (and a deadline's abort) answer
    from the login channel alone, as before."""
    job, _native = await _queued_pbs(pbs)
    ssh = _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD, only="HPCB_CANCEL_END")
    rows = [governance._ledger(pbs.app).job(job)]
    out = await sched_jobs.cancel_for_stop(pbs.app, rows)
    assert out.failed and not any("qdel" in c for c in ssh.scripts) and pbs.sched.calls("qdel") == []


# ==== review round 1 ===================================================================================================

from hpc_bridge.ledger import job_hold  # noqa: E402

_RUNNING = ShellOutcome(phase="running", block_state="warm", task_id="login-9", notice="still running")


async def test_r1_h_a_job_the_cancel_finds_gone_keeps_what_it_could_bill_never_drops_to_nothing(pbs, monkeypatch):
    """A job never metered (its worst case is its hold) that the cancel's read lists no more, while the meter's read
    after the cancel gives no answer: it had dropped to a hold of 0 — an understated spend."""
    job, native = await _queued_pbs(pbs)
    led = governance._ledger(pbs.app)
    before = job_hold(led.job(job))
    pbs.sched.set(native.split(".")[0], state="COMPLETED", elapsed=1200, start_time=time.time() - 1300, exit_code=0)
    pbs.sched.knob(no_history=True)
    _login_answers(monkeypatch, _RUNNING, only="HPCB_METER_END")
    await sched_jobs.cancel(pbs.app, job, "abort")
    row = led.job(job)
    assert before > 0 and job_hold(row) == pytest.approx(before), (before, job_hold(row), row)


async def test_r1_i_a_job_that_ended_by_itself_is_never_called_cancelled(slurm):
    """It completed on its own just before the cancel; slurmdbd has not recorded it, squeue lists it no more. Nothing
    says the cancel ended it: it has ended, how is not known — never CANCELLED, which could have an agent run finished
    work again."""
    out = await _confirmed(slurm.app, command="sleep 60", envelope={"cap": 20})
    slurm.sched.set(out.job.native_id.split(".")[0], state="COMPLETED", elapsed=60, start_time=time.time() - 70,
                    exit_code=0)
    slurm.sched.knob(hide_sacct=[out.job.native_id])
    res = await sched_jobs.cancel(slurm.app, out.job.job_id, "abort")
    row = governance._ledger(slurm.app).job(out.job.job_id)
    assert row["state"] == "ended" and row["sched_state"] != "CANCELLED", row
    words = res.notice or ""
    assert res.status == "down" and "cancelled:" not in words, words
    assert "not known whether the cancel or the job itself ended it" in words, words
    st = await sched_jobs.status(slurm.app, out.job.job_id)
    assert st.phase == "ended" and st.job.state == "ENDED", (st.phase, st.job.state)


async def test_r1_j_the_first_answer_after_a_start_is_not_learnt():
    """The first check a runner sends waits out the login worker's start (a connect, an idle release, a restart): what
    it took measures that, not the node. It is not learnt."""
    r = _runner([2.0, 999.0], _LOGIN_UEC)
    assert (await r.canary(BASE)).error == "timeout"
    await asyncio.sleep(2.1)
    assert r.check_wait(BASE) == BASE


async def test_r1_j_nor_the_first_answer_after_a_renewed_stream_or_a_long_idle():
    r = _runner([SLOW], _LOGIN_UEC)
    r._canary_sent_mono = 100.0
    r._learn_from(101.0)                                   # no proof of the worker before it: a start, not learnt
    r._canary_sent_mono, r._proof_at_send = 110.0, 101.0
    r._learn_from(110.0 + SLOW)                            # the worker was there 9 s before: learnt
    learnt = r.check_wait(BASE)
    assert learnt == pytest.approx(1.5 * SLOW)
    r._ex = SimpleNamespace(shutdown=lambda **_kw: None)
    r._swap_executor()                                     # a renewed stream (a host sleep, a lost result)
    fut = SimpleNamespace(_hpcb_gen=(id(r), r._generation))   # the first answer over it
    r._canary_sent_mono, r._proof_at_send = 120.0, 115.0
    r._learn_from(129.0, fut)                              # its lag is not the node's
    assert r.check_wait(BASE) == pytest.approx(learnt)
    r._canary_sent_mono, r._proof_at_send = 2000.0, 2000.0 - r.idle_window_s - 1
    r._learn_from(2009.0)                                  # the worker idle past its window: it may have restarted
    assert r.check_wait(BASE) == pytest.approx(learnt)


async def test_r2_r1_a_check_unanswered_at_a_learnt_wait_halves_it_toward_the_base():
    r = _runner([999.0], _LOGIN_UEC)
    r._wait_learnt = 0.9                                   # learnt from earlier slow answers
    t0 = time.monotonic()
    assert (await r.canary(BASE)).error == "timeout"
    assert time.monotonic() - t0 >= 0.85                   # it waited the learnt time once…
    assert r.check_wait(BASE) == pytest.approx((0.9 + BASE) / 2)   # …and, unanswered, halves toward the base


async def test_r1_k_the_note_names_the_jobs_own_scheduler(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    pbs.sched.knob(qselect_fail=True)
    await sched_jobs.status(pbs.app, job)                        # read and failed: "missing"
    pbs.sched.knob(qselect_fail=False)
    pbs.app.facility.profile.scheduler = "slurm"           # the session bound to a Slurm facility since
    _login_answers(monkeypatch, _COLD)
    st = await sched_jobs.status(pbs.app, job)
    assert "Until qstat lists it" in (st.notice or "") and "sacct" not in (st.notice or ""), st.notice


# ---- review round 1: the SSH fallback ---------------------------------------------------------------------------------

def test_r1_a_the_literal_socket_is_worked_out_from_the_users_config_before_any_override():
    """`%C` hashes the ProxyJump too: the path is worked out from `ssh -G` with the user's config as it is (a pinned
    target's HostName override included) — never with ProxyCommand=false, which names another socket."""
    t = _pinned_t()
    argv = t._config_argv()
    assert argv[:2] == ["ssh", "-G"] and "ProxyCommand=false" not in argv and "-F" not in argv   # the user's config
    assert "HostName=140.221.112.12" in " ".join(argv) and "ControlPath=/tmp/cm/%C" in " ".join(argv)


@pytest.mark.skipif(shutil.which("ssh") is None, reason="needs ssh")
def test_r2_s6_the_literal_socket_from_an_explicit_config_never_the_developers(tmp_path):
    """Hermetic: `ssh -G` reads a scratch config (`-F`), never ~/.ssh/config (a `Match exec` there would run). A
    ProxyJump in it changes the path: it is worked out from the config as it is, before any override."""
    _write_in(tmp_path, "plain", "Host *\n  User u\n")
    _write_in(tmp_path, "jump", "Host *\n  User u\n  ProxyJump bastion.invalid\n")
    t = _pinned_t()
    assert "-F" in t._config_argv(str(tmp_path / "plain"))
    plain = t.resolved_control_path(config=str(tmp_path / "plain"))
    jump = t.resolved_control_path(config=str(tmp_path / "jump"))
    assert plain and jump and plain.startswith("/tmp/cm/") and "%" not in plain and plain != jump, (plain, jump)


@pytest.mark.skipif(shutil.which("ssh") is None, reason="needs ssh")
async def test_r1_a_a_ride_whose_master_is_gone_ends_at_once_and_connects_nowhere(tmp_path):
    from hpc_bridge.facility.remote import mux_exec

    t = SshTarget(host="hpcb-probe.invalid", user="u", control_dir=str(tmp_path))
    t0 = time.monotonic()
    rc, _out, err = await mux_exec(t, "/nonexistent/hpcb-gone", "echo SHOULD-NOT-RUN", timeout=20)
    assert rc == 255 and time.monotonic() - t0 < 5.0, (rc, err)
    # ProxyCommand=false: no lookup, no login ("Connection closed by …", or "Connection to …: Broken pipe" where ssh was
    # still writing as it ended)
    assert "UNKNOWN port 65535" in err and "hpcb-probe.invalid" not in err, err


def test_r1_g_a_ride_without_a_socket_is_refused_never_a_plain_ssh():
    with pytest.raises(ValueError):
        _alias_t().mux_argv("", "true")
    with pytest.raises(ValueError):
        SshTarget(host=_ALIAS, user="u").mux_argv("", "true")


async def test_r1_f_the_checks_and_the_run_share_one_bound(monkeypatch):
    def slow_path(self, timeout=10.0):
        time.sleep(min(0.4, timeout))
        return "/sock/x"

    monkeypatch.setattr(SshTarget, "resolved_control_path", slow_path)
    monkeypatch.setattr(SshTarget, "mux_alive", lambda self, socket, timeout=10.0: False)
    fac = SimpleNamespace(cli=SimpleNamespace(target=_pinned_t()), alias=_ALIAS,
                          _alias_target=lambda: _alias_t())
    fac.open_master = lambda kept=None, *, deadline=None: SlurmFacility.open_master(fac, kept, deadline=deadline)
    t0 = time.monotonic()
    got = await SlurmFacility.over_open_master(fac, "true", timeout=0.6, kept={_ALIAS: _pinned_t(control_dir="/tmp/cm")})
    assert got is None and time.monotonic() - t0 < 1.2, time.monotonic() - t0   # not 3 × 10 s, nor 3 × 0.4 s


async def test_r1_b_a_cancel_the_login_channel_may_have_run_is_never_sent_again(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    ssh = _users_ssh(pbs)
    _login_answers(monkeypatch, _RUNNING)                    # the login channel's qdel is still running: it WAS sent
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    assert not any("qdel" in s for s in ssh.scripts), ssh.scripts
    assert "may or may not have reached the scheduler" in (res.notice or ""), res.notice


async def test_r1_b_nor_a_read_it_may_have_run(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    ssh = _users_ssh(pbs)
    _login_answers(monkeypatch, ShellOutcome(phase="failed", block_state="warm", exit_code=124, notice="timed out"))
    await sched_jobs.status(pbs.app, job)
    assert ssh.scripts == []


async def test_r1_c_a_rebind_during_the_login_wait_sends_nothing_anywhere_and_says_so(pbs, monkeypatch, tmp_path):
    import copy

    job, _native = await _queued_pbs(pbs)
    other_sched = FakeSched(tmp_path / "sched_b", scheduler="pbs", user="u")
    other = copy.copy(pbs.app.facility)
    other.over_open_master = _UsersSsh(other_sched, tmp_path)
    mine = _users_ssh(pbs)

    async def rebound(app, cmd):
        app.facility, app.machine = other, "otherhpc"          # connect_facility(B) lands meanwhile
        app.state.endpoint_id = "other-eid"
        return _COLD

    monkeypatch.setattr(sched_channel, "_login", rebound)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    assert other_sched.calls("qdel") == [] and other.over_open_master.scripts == [] and mine.scripts == []
    assert "the session moved to otherhpc" in (res.notice or ""), res.notice   # (the follow-up PR's one answer)
    assert governance._ledger(pbs.app).job(job)["state"] in ("queued", "held"), governance._ledger(pbs.app).job(job)["state"]


async def test_r1_e_a_proposal_read_over_it_says_so(pbs, monkeypatch):
    from hpc_bridge import server

    _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD)
    out = await server._submit_job(pbs.app, command="sleep 60", partition="workq", walltime="01:00:00")
    assert "The scheduler was read over an SSH connection already open" in (out.notice or ""), out.notice


async def test_r1_e_an_admission_whose_first_reading_went_over_it_says_so(pbs, monkeypatch):
    from hpc_bridge import server

    await _queued_pbs(pbs)                                    # an envelope, read once
    _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD, only=meter.END_MARK)   # its reads go over the open connection
    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="00:30:00")
    assert "The scheduler was read over an SSH connection already open" in (out.notice or ""), (out.phase, out.notice)


async def test_r1_e_a_stops_question_read_over_it_says_so(pbs, monkeypatch):
    from hpc_bridge import server

    _job, native = await _queued_pbs(pbs)
    pbs.sched.set(native.split(".")[0], state="RUNNING", elapsed=60, start_time=time.time() - 60)
    _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD, only=meter.END_MARK)
    st = await server._stop_endpoint(pbs.app)
    assert st.status == "needs_confirmation", st
    assert "The scheduler was read over an SSH connection already open" in (st.notice or ""), st.notice


async def test_r1_e_a_cancel_by_name_alone_says_its_qdel_went_over_it(pbs, monkeypatch):
    out = await _confirmed(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 20})
    led = governance._ledger(pbs.app)
    led.update_job(out.job.job_id, native_id=None, state="submit_unknown")   # its submit's fate unknown: by name
    _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, out.job.job_id, "abort")
    words = res.notice or ""
    assert "The cancel was sent over an SSH connection already open" in words, words
    # …and the main sentence says the cancel by name was sent — never "nothing was cancelled" (review round 3, T2)
    assert "the cancel by name was sent" in words and "nothing was cancelled" not in words, words


# ==== review round 2 ===================================================================================================

from hpc_bridge import dispatch  # noqa: E402


class _TaskExecutionFailed(Exception):
    pass


def test_r2_s1_a_ride_goes_only_on_positive_evidence_that_nothing_was_sent():
    from hpc_bridge.notices.phrases import BUSY_INTERNAL_HEAD

    never = [_COLD, ShellOutcome(phase="env_building", block_state="warm"),
             ShellOutcome(phase="failed", block_state="warm", notice=f"{BUSY_INTERNAL_HEAD}: an earlier command")]
    marked = ShellOutcome(phase="failed", block_state="cold", notice="login expired")
    marked._sent_nothing = True                              # (the server: its session was never readied)
    may = [dispatch.failure_outcome(RuntimeError("SDK thread quit unexpectedly."), "warm"),   # a broken stream
           dispatch.failure_outcome(_TaskExecutionFailed("MaxResultSizeExceeded(12000000, 10485760)"), "warm"),
           ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="cut"),     # no end marker
           _RUNNING, ShellOutcome(phase="failed", block_state="warm", exit_code=124)]
    assert all(sched_channel._sent_nothing(o) for o in [*never, marked])
    assert not any(sched_channel._sent_nothing(o) for o in may)


async def test_r2_s1_a_cancel_whose_login_task_ran_before_its_stream_broke_is_never_sent_again(pbs, monkeypatch):
    job, native = await _queued_pbs(pbs)
    ssh = _users_ssh(pbs)
    real = sched_channel._login

    async def ran_then_stream_broke(app, cmd):
        if "HPCB_CANCEL_END" in cmd:
            await real(app, cmd)                             # the task ran on the login worker: its qdel went
            return dispatch.failure_outcome(RuntimeError("SDK thread quit unexpectedly."), "warm")
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", ran_then_stream_broke)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    assert not any("qdel" in s for s in ssh.scripts) and len(pbs.sched.calls("qdel")) == 1, pbs.sched.calls("qdel")
    assert native in (res.notice or "")


class _RanThenExpired(_UsersSsh):
    async def __call__(self, script, *, timeout, kept=None):
        await super().__call__(script, timeout=timeout, kept=kept)   # the remote ran it…
        raise TimeoutError()                                         # …and the client's bound ran out


async def test_r2_s2_a_cancel_by_name_whose_ride_expired_says_it_may_have_reached_the_scheduler(pbs, monkeypatch):
    out = await _confirmed(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 20})
    governance._ledger(pbs.app).update_job(out.job.job_id, native_id=None, state="submit_unknown")
    pbs.app.facility.over_open_master = _RanThenExpired(pbs.sched, pbs.tmp)
    pbs.app.facility.cli = SimpleNamespace(target=_alias_t())
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, out.job.job_id, "abort")
    words = res.notice or ""
    assert "may or may not have reached the scheduler" in words and "nothing was cancelled" not in words, words
    assert (f"The cancel was tried over an SSH connection already open to {_ALIAS}" in words
            and "it ran past its 60 s bound" in words and "TimeoutError" not in words), words


class _ClosedBeforeRun(_UsersSsh):
    """The master's socket refused the run: ssh exits 255 with nothing printed."""

    async def __call__(self, script, *, timeout, kept=None):
        self.scripts.append(script)
        return _ALIAS, 255, "", "Control socket connect(/tmp/cm/x): Connection refused"


class _RanNoMarker(_UsersSsh):
    async def __call__(self, script, *, timeout, kept=None):
        self.scripts.append(script)
        return _ALIAS, 1, "HPCB_CAN_RC=1\n", "bash: line 1: killed"


async def test_r2_s5_a_ride_is_said_by_what_came_of_it_never_sent_beside_not_back(pbs, monkeypatch):
    job, _native = await _queued_pbs(pbs)
    pbs.app.facility.over_open_master = _ClosedBeforeRun(pbs.sched, pbs.tmp)
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert "nothing was sent" in words and "could not go over an SSH connection already open" in words, words
    assert "may or may not" not in words and "was sent over" not in words, words
    pbs.app.facility.over_open_master = _RanNoMarker(pbs.sched, pbs.tmp)
    again = await sched_jobs.cancel(pbs.app, job, "abort")
    words = again.notice or ""
    assert "may or may not have reached the scheduler" in words and "did not come back (exit 1" in words, words
    assert not ("was sent over" in words and "did not come back" in words), words


async def test_r2_s3_held_now_reads_its_facility_before_its_busy_wait(pbs, monkeypatch, tmp_path):
    import copy

    await _queued_pbs(pbs)
    other_sched = FakeSched(tmp_path / "sched_b", scheduler="pbs", user="u")
    other = copy.copy(pbs.app.facility)
    other.over_open_master = _UsersSsh(other_sched, tmp_path)
    mine = _users_ssh(pbs)

    async def busy_then_rebound(app, wait_s):
        app.facility, app.machine = other, "otherhpc"         # connect_facility(B) lands while the read waits its turn
        app.state.endpoint_id = "other-eid"

    monkeypatch.setattr(sched_channel, "_login_free", busy_then_rebound)
    _login_answers(monkeypatch, _COLD)
    sched_channel.SSH_RIDES.set([])                                    # (inside a tool call)
    # never a question for an endpoint that went: raised, for the tool's entry to answer busy (follow-up PR, round 2)
    with pytest.raises(sched_channel.EndpointChanged, match="endpoint changed meanwhile"):
        await governance._held_now(pbs.app, ["acct"], [], 3600.0, wait_s=30.0)
    assert mine.scripts == [] and other.over_open_master.scripts == []


async def test_r2_s4_a_background_task_rides_nothing(pbs, monkeypatch):
    """A task a tool call starts (a batch's loop) does not inherit the call's ride list, and a tool entry it calls in
    turn does not start a fresh one (review round 3, T1: batch's next-block switch reaches `_ensure_endpoint_up`, a
    `_fills_spend` entry, whose block admission read had ridden into an EndpointStatus nobody read)."""
    from hpc_bridge import server

    await _queued_pbs(pbs)                                    # an envelope open, approved by this session
    ssh = _users_ssh(pbs)
    _login_answers(monkeypatch, _COLD, only=meter.END_MARK)   # the login channel cold for the meter's reads
    pbs.app.compute_choice.update(partition="workq", walltime="00:30:00")   # the session's block terms (a batch's)
    seen = {}

    async def background():                                   # what batch's loop does on a next-block switch
        seen["rides"] = sched_channel.SSH_RIDES.get()
        seen["st"] = await server._batch_ensure_up(pbs.app, True)

    await asyncio.get_running_loop().create_task(background(), context=sched_channel.detached_context())
    assert seen["rides"] is sched_channel.DETACHED and ssh.scripts == [], (seen["rides"], len(ssh.scripts))
    assert "SSH connection" not in (seen["st"].notice or ""), seen["st"].notice


def test_r2_s4_the_loops_a_call_starts_are_detached(monkeypatch):
    import inspect

    from hpc_bridge import server, swarm_nodes, work_queue

    for fn in (work_queue._start_loop, swarm_nodes.ensure_loop, server._teardown_endpoint_blocks):
        assert "detached_context()" in inspect.getsource(fn), fn


async def test_r2_s7_the_run_goes_through_exactly_the_socket_its_check_asked(monkeypatch):
    from hpc_bridge.facility import remote

    checked, ran = [], []
    monkeypatch.setattr(SshTarget, "resolved_control_path", lambda self, timeout=10.0, *, config=None: "/tmp/cm/ab12")
    monkeypatch.setattr(SshTarget, "mux_alive", lambda self, socket, timeout=10.0: checked.append(socket) or True)

    async def mux_exec(target, socket, script, *, timeout):
        ran.append(socket)
        return 0, "ok", ""

    monkeypatch.setattr(remote, "mux_exec", mux_exec)
    fac = SimpleNamespace(cli=SimpleNamespace(target=_pinned_t()), alias=_ALIAS, _alias_target=lambda: _alias_t())
    fac.open_master = lambda kept=None, *, deadline=None: SlurmFacility.open_master(fac, kept, deadline=deadline)
    got = await SlurmFacility.over_open_master(fac, "true", timeout=10)
    assert got is not None and checked == ["/tmp/cm/ab12"] and ran == checked



# ---- review round 2: holds, ended state, learning ----------------------------------------------------------------------

def _later(r, seconds):
    """The agent's next call `seconds` after the last answer landed: the runner's clocks moved back by that much."""
    r._canary_done_at -= seconds
    r._last_proof -= seconds


async def test_r2_r1_a_human_paced_session_learns():
    """Calls six minutes apart (the worker still inside its 600 s idle window): the second answer is learnt, the third
    call is warm — the round-1 rule (a gap between CHECKS of at most 300 s) never learnt here: cold all day again."""
    r = _runner([SLOW], _LOGIN_UEC)
    errors = []
    for _ in range(3):
        res = await r.canary(timeout=BASE)
        errors.append(res.error if not res.ok else "ok")
        await asyncio.sleep(SLOW + 0.05)
        _later(r, 360.0)
    assert errors == ["timeout", "timeout", "ok"], errors


async def test_r2_r1_a_worker_kept_warm_by_commands_is_proof_enough():
    """No check for a while — the commands' results kept the worker warm: the first check's late answer is learnt."""
    made: list = []
    r = _runner([0.01, SLOW], _LOGIN_UEC, made)
    r.submit("echo kept-warm")                              # a command, answered at once
    await asyncio.sleep(0.05)
    assert (await r.canary(timeout=BASE)).error == "timeout"
    await asyncio.sleep(SLOW)
    assert r.check_wait(BASE) >= 1.4 * SLOW


async def test_r2_r1_a_worker_idle_past_its_window_is_no_proof():
    r = _runner([SLOW], _LOGIN_UEC)
    r.idle_window_s = 0.01                                  # (its idle window: shorter than the gap below)
    r.submit("echo long-ago")
    await asyncio.sleep(SLOW + 0.1)
    assert (await r.canary(timeout=BASE)).error == "timeout"
    await asyncio.sleep(SLOW)
    assert r.check_wait(BASE) == BASE                       # it waited out a restart: not learnt


async def test_r2_r1_the_first_answer_over_a_renewed_stream_is_not_learnt_and_the_skip_is_not_spent_by_a_look():
    r = _runner([SLOW], _LOGIN_UEC)
    r._proof_at_send = r._canary_sent_mono = 100.0
    r._ex = SimpleNamespace(shutdown=lambda **_kw: None)
    r._swap_executor()                                      # renewed: generation n+1's first answer is skipped
    old = SimpleNamespace(_hpcb_gen=(id(r), r._generation - 1))
    r._learn_from(104.0, old)                               # a look's answer for an OLD check: measures the node
    assert r.check_wait(BASE) == pytest.approx(6.0)
    new = SimpleNamespace(_hpcb_gen=(id(r), r._generation))
    r._learn_from(130.0, new)                               # the first answer over the NEW stream: not learnt
    assert r.check_wait(BASE) == pytest.approx(6.0)
    r._learn_from(110.0, new)                               # the next one is (10 s: 1.5 × 10, slower, raises it)
    assert r.check_wait(BASE) == pytest.approx(15.0)


def test_r2_r1_the_learning_state_has_one_lock():
    import inspect

    src = inspect.getsource(GlobusRunner)
    for fn in ("_learn_from", "check_wait", "_missed", "_proof"):
        body = inspect.getsource(getattr(GlobusRunner, fn))
        assert "self._learn_lock" in body, fn
    assert "_learn_lock = threading.Lock()" in src


async def test_r2_r2_an_ended_job_waiting_for_a_reading_counts_at_its_last_charge(pbs):
    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq", envelope={"cap": 20})
    led = governance._ledger(pbs.app)
    row = led.job(out.job.job_id)
    e = led.envelope(row["envelope_id"])
    need = float(e["cap"]) - float(row["worst_case"]) + 0.5   # fits only if the job holds its last charge (0)
    governance._end_unlisted(led, [row], listed=set())
    assert governance._fits_at_last_charge(led, led.envelope(e["id"]), need)


async def test_r2_r3_an_ended_job_is_never_said_to_be_still_billing(slurm):
    out = await _confirmed(slurm.app, command="sleep 60", envelope={"cap": 20})
    slurm.sched.set(out.job.native_id.split(".")[0], state="COMPLETED", elapsed=60, start_time=time.time() - 70,
                    exit_code=0)
    slurm.sched.knob(hide_sacct=[out.job.native_id])
    await sched_jobs.cancel(slurm.app, out.job.job_id, "abort")
    env_id = governance._ledger(slurm.app).job(out.job.job_id)["envelope_id"]
    st = await sched_jobs.status(slurm.app, env_id)
    words = st.notice or ""
    assert f"{out.job.job_id} ({out.job.native_id}) has ended; up to" in words, words
    assert "held until the accounting lists it" in words and "ENDED, 0 charged" not in words, words
    js = await sched_jobs.status(slurm.app, out.job.job_id)
    assert "has ended" in (js.notice or "") and "up to" in (js.notice or "") and "more." not in (js.notice or ""), \
        js.notice


async def test_r2_r3_a_submit_its_ended_jobs_block_says_to_wait_for_a_reading(slurm):
    out = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 6})   # 4 of 6
    slurm.sched.set(out.job.native_id.split(".")[0], state="COMPLETED", elapsed=60, start_time=time.time() - 70,
                    exit_code=0)
    slurm.sched.knob(hide_sacct=[out.job.native_id])
    await sched_jobs.cancel(slurm.app, out.job.job_id, "abort")      # ended, held until the accounting lists it
    from hpc_bridge import server

    again = await server._submit_job(slurm.app, command="sleep 3600", partition="main", walltime="01:00:00")   # 4 more
    words = again.notice or ""
    assert again.reason == "envelope_exhausted" and "wait for a reading" in words, (again.reason, words)



# ==== review round 3 ===================================================================================================

class _DiedAfterStart(_UsersSsh):
    """The ride's script began (its start marker came back), then the master died before the end: rc 255."""

    async def __call__(self, script, *, timeout, kept=None):
        self.scripts.append(script)
        return _ALIAS, 255, "HPCB_CANCEL_BEGIN\n", "Connection to polaris.alcf.anl.gov closed by remote host."


async def test_r3_t3_nothing_was_sent_only_when_no_start_marker_came_back(pbs, monkeypatch):
    """rc 255 with the start marker back: the qdel may have run before the master died — "may", never "nothing was
    sent"; rc 255 with no start marker at all: nothing ran (the round-2 case)."""
    job, _native = await _queued_pbs(pbs)
    pbs.app.facility.over_open_master = _DiedAfterStart(pbs.sched, pbs.tmp)
    _login_answers(monkeypatch, _COLD)
    res = await sched_jobs.cancel(pbs.app, job, "abort")
    words = res.notice or ""
    assert "no answer came to the cancel (hpc-bridge's login channel" in words, words      # the main sentence: "may"
    assert "The cancel was tried over an SSH connection already open" in words, words
    assert "The cancel could not go" not in words and "did not run the cancel" not in words, words
    sent = pbs.app.facility.over_open_master.scripts[0]
    assert sent.index("HPCB_CANCEL_BEGIN") < sent.index("qdel"), "the start marker comes before any scheduler command"


def test_r3_t3_the_reads_start_markers_come_before_their_scheduler_commands():
    p, s = meter.pbs_cmd(), meter.slurm_cmd("now-60")
    assert p.index(meter.QSTAT_MARK) < p.index("qselect") and s.index(meter.SACCT_MARK) < s.index("sacct -X")


# ==== train 2026-12-16: #369's no_login meets this branch's SSH ride (train review F1) ================================
# The server marks a NO_LOGIN outcome as one that sent nothing (`server._run_shell`: `_ready_session` returned it), so
# with an SSH connection already open the meter's read rides it and READS. The reading stands for status and cancel,
# but no job or campaign can be written without a login: `Tick.login` is set all the same, and `first_reading` refuses
# `no_login` before anything is reserved — the answer never depends on whether a master happens to be open.

def _no_login_everywhere(monkeypatch):
    from hpc_bridge.login import NO_LOGIN

    async def login(app, cmd):
        out = ShellOutcome(phase="failed", block_state="warm", notice=NO_LOGIN)
        out._sent_nothing = True   # as server._run_shell marks every outcome `_ready_session` returned
        return out

    monkeypatch.setattr(sched_channel, "_login", login)


@pytest.mark.parametrize("master_open", [True, False])
async def test_train_f1_no_login_refuses_a_job_that_does_not_fit_before_any_cap_question(pbs, monkeypatch,
                                                                                         master_open):
    """BEFORE (the train at 8c7966d6, a master open): the ride read the scheduler, the job did not fit, and the answer
    was envelope_exhausted — the envelope marked exhausted and the user asked to raise a cap that the write would then
    refuse for no login. AFTER: refused, no_login, at the read, master open or not; the ride's reading is said, never
    "could not be read" beside it."""
    first = await _confirmed(pbs.app, command="sleep 3600", partition="workq", walltime="01:00:00",
                             envelope={"cap": 10})
    ssh = _users_ssh(pbs, open_=master_open)
    _no_login_everywhere(monkeypatch)
    from hpc_bridge import server

    out = await server._submit_job(pbs.app, command="echo hi", partition="workq", walltime="03:00:00")   # 12 > 10 - 4
    words = out.notice or ""
    assert out.phase == "refused" and out.reason == "no_login", (out.phase, out.reason, words)
    assert "call authenticate()" in words and "no new yes is needed" in words, words
    env = governance._ledger(pbs.app).envelope(first.envelope.envelope_id)
    assert env["state"] == "open", env                                  # never marked exhausted
    assert len(pbs.sched.calls("qsub")) == 1                            # only the first job's
    if master_open:
        assert len(ssh.scripts) == 1 and "The scheduler was read over an SSH connection already open" in words, words
        assert "could not be read" not in words, words
    else:
        assert ssh.scripts == [] and "the scheduler could not be read" in words, words


async def test_train_f1_no_login_refuses_open_campaign_on_slurm_with_a_master_open(slurm, tmp_path, monkeypatch):
    """The read rides the open master and stands, but nothing of a campaign can be written without a login: refused,
    no_login, at the read, the yes kept on the envelope — never "call again", a wait that would not clear."""
    from tests.support import node_block
    from tests.test_campaign_phase3a import _open, _opened

    node_block.quick(monkeypatch, tmp_path)   # a campaign's blocks are node jobs: a sign-in to the exchange
    w = slurm
    await _opened(w.app)                                                # an envelope open, read once
    ssh = _UsersSsh(w.sched, tmp_path, open_=True)
    w.app.facility.over_open_master = ssh
    _no_login_everywhere(monkeypatch)
    out = await _open(w.app)
    words = out.notice or ""
    assert out.phase == "refused" and out.reason == "no_login", (out.phase, out.reason, words)
    assert "call open_campaign again" in words and "could not be read" not in words, words
    assert len(ssh.scripts) == 1 and "The scheduler was read over an SSH connection already open" in words, words
