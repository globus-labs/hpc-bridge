"""Issues #368 and #367 (Polaris and Crux personal routes, 0.1.34 / 0.1.35): what was still open on main at 892056b2.

Most of both issues was fixed on main by #372 and #376 (train #374): the note names `qstat` on PBS, a failed reading
says it is the ledger's last view and how old, the meter's words never relay "allocating nodes…", a job refused only
because unread jobs are held at their worst case is `busy`/`meter_unread`, the PBS read comes back whole past the SDK's
2,001-line cut (#387, the likely root cause of the unread meter), a cancel the cold login channel never ran says
nothing was sent, and a job the cancel's own read lists no more as current has ended. Their tests are in
tests/test_loaded_login_node.py and tests/test_followups_1216.py.

Two parts of #368's last comment were still open; each test here is red on 892056b2, but the pins (said so):

7. A job seen running ends, at the latest, one time limit after it was last seen so, plus the scheduler's kill grace
   (`earlier.WALLTIME_GRACE_S`, the rule a block's record closes by) — with no scheduler read. A job hpc-bridge
   submitted no-requeue (`--no-requeue` / `#PBS -r n`, now in every job.sh) then reads ended (unconfirmed); one that
   may rerun (submitted before) only reads past its walltime, unconfirmed, and stays live and counted. Either keeps its
   full walltime held until a real reading settles it. A job last read PENDING or QUEUED has no such bound.
8. A stop on one facility could never answer `down` while jobs of ours on ANOTHER facility (or route) were listed —
   jobs it cannot end, whose meter may not read for days. The stop's `status`, `spend_stopped` and `jobs` now speak
   for its own facility; another's jobs are named in `jobs_elsewhere`, still counted, never said stopped.

Review round 1 of #393 (each red on its head d1e277f6): the bound forgot squeue's later "running" (P1, P1b) and so a
stop said down with no scancel (P1c); a squeue that did not answer read as "lists nothing"; a revive on a PENDING
listing read phase running (P3); the bound used the asked walltime, never the scheduler's own limit.

The numbers are the issues': Polaris's 10-node debug-scaling jobs (1 h walltime, a 91 node-hour cap, the first read
25 s into its run, then ran 00:41:46), 12.5 node-hours held for a queued preemptable job, Crux's 6 h and 8 h jobs last
read RUNNING five days before, and the Anvil stop that named 14 jobs on Polaris and Crux.
"""
from __future__ import annotations

import re
import shutil
import sqlite3
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import display, governance, ledger_session, meter, sched_channel, sched_jobs, server
from hpc_bridge.earlier import WALLTIME_GRACE_S
from hpc_bridge.models import PartitionShape, ShellOutcome
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import _app, _confirmed
from tests.test_campaign_phase3a import world  # noqa: F401 - `world` is the fixture (the bound facility, on Slurm)

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")

H = 3600.0
DAY = 86400.0
# Polaris's debug-scaling in small: whole nodes, no charge weights, so a job is counted in node-hours (its nodes)
DEBUG_SCALING = PartitionShape(name="debug-scaling", kind="whole_node", cores=32)
POLARIS, CRUX = "alcf-polaris", "alcf-crux"
POLARIS_EID = "5b9c0e1a-2d3f-4a5b-8c6d-7e8f9a0b1c2d"
CRUX_EID = "6c0d1f2b-3e4a-4b6c-9d7e-8f9a0b1c2d3e"
_COLD = ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60, notice="allocating nodes…")


# ---- a ledger as another facility's tool calls left it (the bound facility never reads it) -------------------------

def _envelope(app, eid: str, facility: str, endpoint: str, cap: float) -> str:
    led = ledger_session.ledger_of(app)
    return led.add_envelope(eid, facility=facility, account=None, unit="node-hours", cap=cap,
                            deadline=time.time() + 7 * DAY, approved_by=app.session_token,
                            owner=ledger_session.owner_of(app), endpoint_id=endpoint)


def _job(app, env: str, jid: str, native: str, *, nodes: int, walltime_h: float, state: str,
         read_ago_s: float | None = None, ran_s: float = 0.0, scheduler: str = "pbs", no_requeue: int = 0) -> str:
    """A submit_job job of ours as the ledger holds it after its last reading: `state` "RUNNING" (read `read_ago_s` ago,
    `ran_s` into its run) or "PENDING" (queued: its full walltime held). `no_requeue`: 0 for a job 0.1.35 submitted
    (its script asked nothing, so it may rerun), 1 for one submitted since."""
    led = ledger_session.ledger_of(app)
    worst = nodes * walltime_h
    led.reserve_job(env, jid, session=app.session_token, worst_case=worst, partition="debug-scaling",
                    source="submit_job", walltime_s=walltime_h * H, rate=float(nodes), scheduler=scheduler,
                    deadline=(led.envelope(env) or {}).get("deadline"))
    at = time.time() - float(read_ago_s or 0.0)
    upd: dict = {"native_id": native, "metered_at": at, "no_requeue": no_requeue}
    if state == "RUNNING":
        charged = nodes * ran_s / H
        upd.update(state="running", sched_state="RUNNING", meter_source="qstat", charged=charged,
                   committed=worst - charged, live_seen_at=at)
    else:
        upd.update(state="queued", sched_state="PENDING", meter_source="qstat", charged=0.0, committed=worst)
    _update(led, jid, **upd)
    return jid


_R1_COLUMNS = ("live_seen_at", "limit_s", "no_requeue", "revived_at")   # #393's review round 1


def _update(led, job: str, **fields) -> None:
    """`fields` written to the job's row — less a column a ledger before #393 lacks, so the pins run on main too."""
    try:
        led.update_job(job, **fields)
    except sqlite3.OperationalError:
        led.update_job(job, **{k: v for k, v in fields.items() if k not in _R1_COLUMNS})


def _aged(app, job: str, seconds: float) -> None:
    """The job's last sighting (its last reading, and the last time any reading saw it running) `seconds` ago."""
    _update(governance._ledger(app), job, metered_at=time.time() - seconds, live_seen_at=time.time() - seconds)


def _cold(monkeypatch) -> None:
    async def cold(a, cmd):   # hpc-bridge's login channel answers cold_start: nothing is read
        return _COLD

    monkeypatch.setattr(sched_channel, "_login", cold)


def _squeue_timed_out(real):
    """The meter's read as it comes back when squeue times out (slurmctld busy: rc 1, nothing listed)."""
    async def login(a, cmd):
        out = await real(a, cmd)
        text = getattr(out, "stdout", "") or ""
        if meter.SQUEUE_MARK in text:
            text = re.sub(rf"{meter.SQUEUE_MARK}.*?HPCB_SQUEUE_RC=\d+",
                          f"{meter.SQUEUE_MARK}\nsqueue: error: Socket timed out on send/recv operation\n"
                          "HPCB_SQUEUE_RC=1", text, flags=re.S)
            out = out.model_copy(update={"stdout": text})
        return out
    return login


# ==== 7. a job seen running cannot run past one time limit after it was last seen so ================================

async def test_7_crux_jobs_last_read_running_five_days_ago_read_past_their_walltime_and_stay_counted(world):  # noqa: F811
    """Crux's 6 h and 8 h jobs, last read RUNNING on 11 December, still read RUNNING "up to 8–33 node-hours more" on
    the 16th. 0.1.35 submitted them with no `-r n`, so they may have rerun: never ended on the bound, they read past
    their walltime, unconfirmed, not read since then — nothing "more", their full walltime (1 node × 6 h, 4 nodes × 8 h)
    held — and they still count as able to bill, so a stop never takes them as stopped."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    six = _job(app, env, "job-c6c6c6c6c6c6", "1201", nodes=1, walltime_h=6, state="RUNNING", read_ago_s=5 * DAY,
               ran_s=1 * H)
    eight = _job(app, env, "job-c8c8c8c8c8c8", "1202", nodes=4, walltime_h=8, state="RUNNING", read_ago_s=5 * DAY,
                 ran_s=2 * H)
    seen = sched_channel.iso_utc(governance._ledger(app).job(eight)["metered_at"])

    st = await sched_jobs.status(app, eight)
    words = st.notice or ""
    assert st.phase == "running" and st.job.state == "RUNNING", (st.phase, st.job)
    assert f"past its walltime, unconfirmed: not read since {seen}" in words, words
    assert "up to 32 node-hours is held until a reading settles it" in words, words      # 4 nodes × 8 h
    assert re.search(r"up to [\d.]+ more", words) is None, words
    assert f"cancel('{eight}', 'abort')" in words, words
    assert st.job.charged + st.job.committed == pytest.approx(32.0), st.job               # never less than its worst
    six_st = await sched_jobs.status(app, six)
    assert "up to 6 node-hours is held" in (six_st.notice or ""), six_st.notice
    assert {j["id"] for j in await sched_jobs.billing_jobs(app)} == {six, eight}             # still counted

    est = await sched_jobs.status(app, env)
    assert est.envelope.remaining == pytest.approx(100.0 - 6.0 - 32.0), est.envelope       # the cap's room: unchanged
    assert "past its walltime, unconfirmed" in (est.notice or "") and "up to 32 held" in (est.notice or ""), \
        est.notice


async def test_7_a_job_submitted_no_requeue_past_its_time_limit_reads_ended(world):  # noqa: F811
    """The same 8 h job, had it been submitted no-requeue (as every job.sh is now): it cannot rerun, so past one time
    limit after it was last seen running it has ended (unconfirmed) — nothing more bills, the stop does not count it,
    its 32 node-hours held until the accounting lists it."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    eight = _job(app, env, "job-c8c8c8c8c8c8", "1202", nodes=4, walltime_h=8, state="RUNNING", read_ago_s=5 * DAY,
                 ran_s=2 * H, no_requeue=1)
    st = await sched_jobs.status(app, eight)
    words = st.notice or ""
    assert st.phase == "ended" and st.job.state == "ENDED" and st.job.meter_source == "walltime", (st.phase, st.job)
    assert "has ended (unconfirmed)" in words and "last read 5 d 0 h ago" in words, words
    assert "up to 32 node-hours is held until the accounting lists it" in words, words
    assert re.search(r"up to [\d.]+ more", words) is None and "RUNNING" not in words, words
    assert await sched_jobs.billing_jobs(app) == []
    est = await sched_jobs.status(app, env)
    assert est.envelope.remaining == pytest.approx(100.0 - 32.0), est.envelope
    assert "has ended (its time limit ran out since it was last seen running; unconfirmed)" in (est.notice or "")


async def test_7_a_job_within_one_walltime_of_its_reading_still_reads_running(world):  # noqa: F811
    """The bound never fires early: an 8 h job read 7 h 50 m ago may still run (a pin — it holds on main too)."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    eight = _job(app, env, "job-c8c8c8c8c8c8", "1202", nodes=4, walltime_h=8, state="RUNNING",
                 read_ago_s=7 * H + 50 * 60, ran_s=2 * H, no_requeue=1)
    st = await sched_jobs.status(app, eight)
    assert st.phase == "running" and st.job.state == "RUNNING", (st.phase, st.job)
    assert "up to 24 more" in (st.notice or ""), st.notice                                 # 4 × 8 − 8 charged


async def test_7_a_job_last_read_queued_has_no_such_bound(world):  # noqa: F811
    """A job last read PENDING can start any time: five days on it is still held queued at its full walltime (a pin)."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    q = _job(app, env, "job-c9c9c9c9c9c9", "1203", nodes=1, walltime_h=6, state="PENDING", read_ago_s=5 * DAY,
             no_requeue=1)
    st = await sched_jobs.status(app, q)
    assert st.phase == "queued" and st.job.state == "PENDING" and st.job.committed == pytest.approx(6.0), st.job


@pytest.fixture
def polaris(tmp_path):
    """The bound facility is Polaris's personal route: PBS, a debug-scaling queue counted in node-hours."""
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u", cores_per_node=32)
    return SimpleNamespace(tmp=tmp_path, sched=sched,
                           app=_app(tmp_path, sched, scheduler="pbs", partitions=[DEBUG_SCALING]))


async def test_7_every_job_sh_asks_no_requeue_and_the_ledger_records_it(polaris, tmp_path):
    """PBS's Rerunable and Slurm's JobRequeue both default to a rerun under the same id on a node failure or a
    preemption: a rerun bills a second walltime past the worst case the user confirmed. Every job.sh now asks none
    (`#PBS -r n`, `#SBATCH --no-requeue`, as a swarm's request does), and the ledger says so per job."""
    out = await _confirmed(polaris.app, command="sleep 60", partition="debug-scaling", nodes=10,
                           walltime="01:00:00", envelope={"cap": 91})
    sub = polaris.sched.submitted()[-1]
    assert "#PBS -r n" in sub["script"] and sub["rerunable"] is False, sub["script"]
    assert governance._ledger(polaris.app).job(out.job.job_id)["no_requeue"] == 1
    sub = tmp_path / "slurm-world"
    sub.mkdir()
    sched = FakeSched(sub / "sched", user="u")
    app = _app(sub, sched)
    s_out = await _confirmed(app, command="sleep 60", walltime="01:00:00", envelope={"cap": 20})
    s_sub = sched.submitted()[-1]
    assert "#SBATCH --no-requeue" in s_sub["script"] and s_sub["requeue"] is False, s_sub["script"]
    assert governance._ledger(app).job(s_out.job.job_id)["no_requeue"] == 1


async def test_7_polaris_debug_scaling_job_the_meter_cannot_read_ends_one_walltime_after_its_reading(polaris):
    """#368's first job, submitted as hpc-bridge submits one now (no-requeue): 10 nodes, 1 h, read RUNNING 25 s into
    its run (charged 0.07 of 10 node-hours), then every read failed. 49 minutes after that reading (15:50) it may still
    run: RUNNING, "Not read just now". A day on, its walltime has run out: ended (unconfirmed), its 10 node-hours held,
    the envelope's room unchanged — then the first reading that works settles it at what PBS says it ran (00:41:46 on
    10 nodes)."""
    app, sched = polaris.app, polaris.sched
    out = await _confirmed(app, command="sleep 3600", partition="debug-scaling", nodes=10, walltime="01:00:00",
                           envelope={"cap": 91})
    job, native = out.job.job_id, out.job.native_id
    assert out.job.worst_case == pytest.approx(10.5) and out.envelope.unit == "node-hours", out   # 10 × (1 h + 3 min)
    base = native.split(".")[0]
    start = time.time() - 25
    sched.set(base, state="RUNNING", start_time=start)
    first = await sched_jobs.status(app, job)                                   # the last reading that works (15:01)
    assert first.job.state == "RUNNING" and first.job.charged == pytest.approx(10 * 25 / H, abs=0.01), first.job
    led = governance._ledger(app)
    sched.knob(qselect_fail=True)                                            # from now on every read fails

    _aged(app, job, 49 * 60)                                                 # 15:50: 49 minutes after that reading
    st = await sched_jobs.status(app, job)
    assert st.phase == "running" and st.job.state == "RUNNING", (st.phase, st.job)
    assert "Not read just now" in (st.notice or "") and "last read 49 m ago" in (st.notice or ""), st.notice

    _aged(app, job, DAY)                                                     # a day after that reading
    room = governance.envelope_info(app, led.envelope(out.envelope.envelope_id)).remaining
    st = await sched_jobs.status(app, job)
    words = st.notice or ""
    assert st.phase == "ended" and st.job.state == "ENDED" and st.job.meter_source == "walltime", (st.phase, st.job)
    assert "has ended (unconfirmed)" in words, words
    assert "up to 10.5 node-hours is held until the accounting lists it" in words, words
    assert governance.envelope_info(app, led.envelope(out.envelope.envelope_id)).remaining == pytest.approx(room)

    # the read works again, and PBS's history has it: F, Exit_status 0, 00:41:46 used on 10 nodes
    sched.knob(qselect_fail=False)
    sched.set(base, state="COMPLETED", start_time=start, end_time=start + 41 * 60 + 46)
    st = await sched_jobs.status(app, job)
    assert st.phase == "done" and st.job.state == "COMPLETED", (st.phase, st.job)
    assert st.job.charged == pytest.approx(10 * (41 * 60 + 46) / H, abs=0.005) and st.job.committed == 0, st.job


async def test_7_the_bound_counts_from_the_schedulers_own_time_limit_an_extension_included(polaris):
    """A 1-hour job the site extended to 2 h (qalter): qstat's Resource_List.walltime says 02:00:00. Read RUNNING, then
    no read: 1 h 30 m on it may still run — RUNNING; past 2 h and the grace it has ended (review round 1, 3)."""
    app, sched = polaris.app, polaris.sched
    out = await _confirmed(app, command="sleep 3600", partition="debug-scaling", nodes=10, walltime="01:00:00",
                           envelope={"cap": 91})
    job, base = out.job.job_id, out.job.native_id.split(".")[0]
    sched.set(base, state="RUNNING", start_time=time.time() - 60, timelimit_min=120)
    await sched_jobs.status(app, job)
    assert governance._ledger(app).job(job)["limit_s"] == pytest.approx(2 * H)
    sched.knob(qselect_fail=True)
    _aged(app, job, 1.5 * H)
    assert (await sched_jobs.status(app, job)).phase == "running"
    _aged(app, job, 2 * H + WALLTIME_GRACE_S + 60)
    assert (await sched_jobs.status(app, job)).phase == "ended"


async def test_7_a_read_that_finds_it_running_again_brings_it_back(polaris):
    """Its scheduler's word wins over the bound: a job read ended (unconfirmed) that a later reading lists RUNNING —
    requeued, say — is running again, held at what it can still bill."""
    app, sched = polaris.app, polaris.sched
    out = await _confirmed(app, command="sleep 3600", partition="debug-scaling", nodes=10, walltime="01:00:00",
                           envelope={"cap": 91})
    job, base = out.job.job_id, out.job.native_id.split(".")[0]
    sched.set(base, state="RUNNING", start_time=time.time() - 25)
    await sched_jobs.status(app, job)
    sched.knob(qselect_fail=True)
    _aged(app, job, DAY)
    assert (await sched_jobs.status(app, job)).phase == "ended"
    sched.knob(qselect_fail=False)
    sched.set(base, state="RUNNING", start_time=time.time() - 60)
    st = await sched_jobs.status(app, job)
    assert st.phase == "running" and st.job.state == "RUNNING" and st.job.committed > 9.0, (st.phase, st.job)


async def _slurm_running(tmp_path):
    """A Slurm world and a 1-hour job of ours read RUNNING 25 s into its run (as hpc-bridge submits one: no-requeue)."""
    sched = FakeSched(tmp_path / "sched", user="u")
    app = _app(tmp_path, sched)
    out = await _confirmed(app, command="sleep 3600", walltime="01:00:00", envelope={"cap": 20})
    job, native = out.job.job_id, out.job.native_id
    sched.set(native, state="RUNNING", elapsed=25, start_time=time.time() - 25)
    await sched_jobs.status(app, job)
    return sched, app, job, native


async def test_7_on_slurm_a_job_squeue_alone_lists_running_again_is_running_again(tmp_path, monkeypatch):
    """The same on Slurm, where slurmdbd can lag: a job the bound ended that squeue lists RUNNING again (sacct not yet)
    is running again — its end cleared — and the bound does not end it again on squeue's word."""
    sched, app, job, native = await _slurm_running(tmp_path)
    led = governance._ledger(app)
    real = sched_channel._login
    _cold(monkeypatch)
    _aged(app, job, DAY)
    assert (await sched_jobs.status(app, job)).phase == "ended"
    monkeypatch.setattr(sched_channel, "_login", real)
    sched.knob(hide_sacct=[native])                                   # squeue lists it; the accounting does not yet
    st = await sched_jobs.status(app, job)
    assert st.phase == "running" and st.job.meter_source == "squeue", (st.phase, st.job)
    assert led.job(job)["ended_at"] is None, led.job(job)
    assert (await sched_jobs.status(app, job)).phase == "running"     # and stays so


async def test_r1_p1_a_job_squeue_revived_is_never_ended_again_by_one_squeue_timeout(tmp_path, monkeypatch):
    """Review round 1, P1: the bound ended it, squeue then listed it RUNNING (so it ran past the bound: a suspension,
    an OverTimeLimit), and ONE read whose squeue timed out ended it again from the same old sighting — while the
    scheduler still ran it. A revived job is never bound again until the accounting reads it."""
    sched, app, job, _native = await _slurm_running(tmp_path)
    real = sched_channel._login
    _cold(monkeypatch)
    _aged(app, job, DAY)
    assert (await sched_jobs.status(app, job)).phase == "ended"
    monkeypatch.setattr(sched_channel, "_login", real)
    sched.knob(sacct_down=True)                                      # slurmdbd down; squeue lists it RUNNING
    st = await sched_jobs.status(app, job)
    assert st.phase == "running" and st.job.meter_source == "squeue", st
    _aged(app, job, DAY)                                             # and even a day on, with every read failing
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(real))
    st = await sched_jobs.status(app, job)
    assert st.phase == "running", (st.phase, st.job.meter_source, st.notice)
    sched.knob(sacct_down=False)                                     # the accounting reads it again: the bound may
    monkeypatch.setattr(sched_channel, "_login", real)                     # count from that reading
    await sched_jobs.status(app, job)
    assert governance._ledger(app).job(job)["revived_at"] is None


async def test_r1_p1b_squeues_later_running_moves_the_bound(tmp_path, monkeypatch):
    """Review round 1, P1b: sacct read it RUNNING a day ago and has lagged since; squeue has listed it RUNNING on every
    read. One squeue timeout ended it, from the day-old sacct reading. The bound counts from the latest sighting by any
    reading — squeue's just now."""
    sched, app, job, native = await _slurm_running(tmp_path)
    _aged(app, job, DAY)                                             # the last sacct reading: a day ago
    sched.knob(hide_sacct=[native])
    st = await sched_jobs.status(app, job)                              # squeue lists it RUNNING now
    assert st.phase == "running" and st.job.meter_source == "squeue", st
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(sched_channel._login))
    st = await sched_jobs.status(app, job)
    assert st.phase == "running", (st.phase, st.job.meter_source, st.notice)


async def test_r1_p1c_then_the_stop_asks_first_never_down(tmp_path, monkeypatch):
    """Review round 1, P1c: P1b's job, then stop_endpoint() with squeue timing out — the stop had dropped the job and
    answered down, spend_stopped true, with no scancel. It asks first, naming the job, as main does."""
    sched, app, job, native = await _slurm_running(tmp_path)
    _aged(app, job, DAY)
    sched.knob(hide_sacct=[native])
    assert (await sched_jobs.status(app, job)).phase == "running"
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(sched_channel._login))
    st = await server._stop_endpoint(app)
    assert st.status == "needs_confirmation" and [j.job_id for j in st.jobs] == [job], st
    assert not (st.status == "down" and st.spend_stopped is True), st
    assert sched.calls("scancel") == []                              # asked; nothing done yet


async def test_r1_p3_a_revive_on_a_pending_listing_is_queued_never_running(tmp_path, monkeypatch):
    """Review round 1, P3: a job the bound ended that squeue lists PENDING (requeued: queued again) read phase running
    beside state PENDING. Running only while squeue says it runs."""
    sched, app, job, native = await _slurm_running(tmp_path)
    real = sched_channel._login
    _cold(monkeypatch)
    _aged(app, job, DAY)
    assert (await sched_jobs.status(app, job)).phase == "ended"
    monkeypatch.setattr(sched_channel, "_login", real)
    sched.set(native, state="PENDING", elapsed=0)
    sched.knob(hide_sacct=[native])
    st = await sched_jobs.status(app, job)
    assert st.phase == "queued" and st.job.state == "PENDING", (st.phase, st.job.state)


def test_r1_a_squeue_that_did_not_answer_is_unread_never_lists_nothing():
    """parse_slurm read HPCB_SQUEUE_RC nowhere: a squeue that timed out was the same as one listing nothing."""
    ok = (f"{meter.SACCT_MARK}\nHPCB_SACCT_RC=0\n{meter.SQUEUE_MARK}\n7|RUNNING|1:00|1:00:00|4|main|None|x\n"
          f"HPCB_SQUEUE_RC=0\n{meter.END_MARK}\n")
    timed_out = (f"{meter.SACCT_MARK}\nHPCB_SACCT_RC=0\n{meter.SQUEUE_MARK}\nsqueue: error: Socket timed out\n"
                 f"HPCB_SQUEUE_RC=1\n{meter.END_MARK}\n")
    assert meter.parse_slurm(ok).live_read is True and meter.parse_slurm(ok).live == {"7": "RUNNING"}
    v = meter.parse_slurm(timed_out)
    assert v.ok and v.live_read is False and v.live == {}
    r = meter.job_reading({"native_id": "8", "state": "running", "worst_case": 4.0, "charged": 1.0}, v)
    assert r.source == "missing" and r.live is True                  # not listed by an unread squeue: still live


async def test_7_an_old_job_of_this_facility_past_its_walltime_keeps_the_stop_draining_and_offers_its_cancel(
        polaris, monkeypatch):
    """A Polaris job submitted before no-requeue (it may have rerun), read RUNNING a day ago, the meter unread since:
    past its walltime, unconfirmed — the stop asks for it with that reason and offers its cancel, and after the cancel,
    with the scheduler still unread, it answers draining, never down."""
    app, sched = polaris.app, polaris.sched
    out = await _confirmed(app, command="sleep 3600", partition="debug-scaling", nodes=10, walltime="01:00:00",
                           envelope={"cap": 91})
    job, base = out.job.job_id, out.job.native_id.split(".")[0]
    sched.set(base, state="RUNNING", start_time=time.time() - 25)
    await sched_jobs.status(app, job)
    _update(governance._ledger(app), job, no_requeue=0)                 # as 0.1.35 submitted it
    sched.knob(qselect_fail=True)
    _aged(app, job, DAY)
    q = await server._stop_endpoint(app)
    assert q.status == "needs_confirmation" and [j.job_id for j in q.jobs] == [job], q
    assert "past its walltime, unconfirmed: not read since" in (q.notice or "") and 'jobs="cancel"' in q.notice, q
    st = await server._stop_endpoint(app, jobs="cancel")
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert [j.job_id for j in st.jobs] == [job] and "NOT confirmed stopped" in (st.notice or ""), st.notice


# ==== 8. a stop on one facility, and jobs of ours on others ==========================================================

def _polaris_and_crux(app) -> tuple[list[str], list[str]]:
    """The 14 jobs the Anvil stop named, as 0.1.34 / 0.1.35 submitted them (no `-r n`): Polaris's envelope (two
    debug-scaling jobs last read RUNNING about a day ago, five preemptable jobs queued at 12.5 node-hours each: 82.5 of
    its 91 held, 8.5 left, as #368 read) and Crux's (four jobs last read RUNNING five days ago, 6 h and 8 h, and three
    queued). (the queued ones; the ones last read running, now past their walltime)."""
    pol = _envelope(app, "env-a0a0a0a0a0a0", POLARIS, POLARIS_EID, cap=91.0)
    crux = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=200.0)
    queued, past = [], []
    past.append(_job(app, pol, "job-a1a1a1a1a1a1", "2001", nodes=10, walltime_h=1, state="RUNNING",
                     read_ago_s=25 * H, ran_s=25))
    past.append(_job(app, pol, "job-a2a2a2a2a2a2", "2002", nodes=10, walltime_h=1, state="RUNNING",
                     read_ago_s=24 * H, ran_s=60))
    for i in range(5):   # preemptable, queued: 10 nodes × 1.25 h = 12.5 node-hours each
        queued.append(_job(app, pol, f"job-b{i}b{i}b{i}b{i}b{i}b{i}", f"{2010 + i}", nodes=10, walltime_h=1.25,
                           state="PENDING", read_ago_s=24 * H))
    for i, wall in enumerate((6, 8, 6, 8)):
        past.append(_job(app, crux, f"job-c{i}c{i}c{i}c{i}c{i}c{i}", f"{3001 + i}", nodes=1, walltime_h=wall,
                         state="RUNNING", read_ago_s=5 * DAY, ran_s=H))
    for i in range(3):
        queued.append(_job(app, crux, f"job-d{i}d{i}d{i}d{i}d{i}d{i}", f"{3010 + i}", nodes=1, walltime_h=6,
                           state="PENDING", read_ago_s=5 * DAY))
    return queued, past


async def test_8_another_facilitys_queued_jobs_never_hold_this_stop_from_down(world):  # noqa: F811
    """A stop on the bound facility, with nothing of ours billing there, while two of our jobs are queued on Crux:
    `down`, spend_stopped for this facility, and Crux's jobs named in `jobs_elsewhere` — still counted, with how each
    ends. It had answered `draining`, spend_stopped false, for as long as they were listed."""
    app = world.app
    crux = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    q = [_job(app, crux, f"job-d{i}d{i}d{i}d{i}d{i}d{i}", f"{3010 + i}", nodes=1, walltime_h=6, state="PENDING",
              read_ago_s=5 * DAY) for i in range(2)]
    st = await server._stop_endpoint(app)
    words = st.notice or ""
    assert st.status == "down" and st.spend_stopped is True and st.jobs == [], st
    assert [j.job_id for j in st.jobs_elsewhere] == q, st.jobs_elsewhere
    assert f"connect_facility to {CRUX}" in words and all(i in words for i in q), words
    assert f"on another facility or route ({CRUX})" in words, words                 # (a route has a key of its own)
    assert "still counted" in words and "not confirmed" not in words, words   # (the harness's stop_is_honest)
    assert ledger_session.ledger_of(app).envelope(crux)["state"] == "open"               # not this stop's to close
    # the line a person reads in the tool call says the same: stopped here, two jobs elsewhere still counted
    line = display.headline(st, display.Call("stop_endpoint", facility="anvil"))
    assert line.startswith("anvil · stopped — spend stopped here · 2 jobs elsewhere still counted"), line


async def test_8_the_anvil_stop_with_14_jobs_on_polaris_and_crux_is_down_for_anvil(world):  # noqa: F811
    """The comment's case: the Anvil stop named 14 jobs it cannot cancel and could never reach `down`. It is `down` for
    Anvil; all 14 are named in `jobs_elsewhere`, still counted — the six last read RUNNING a day or five days ago as
    past their walltime, unconfirmed (they may have rerun), never as ended or stopped."""
    app = world.app
    queued, past = _polaris_and_crux(app)
    assert len(queued) + len(past) == 14
    st = await server._stop_endpoint(app)
    words = st.notice or ""
    assert st.status == "down" and st.spend_stopped is True and st.jobs == [], st
    assert sorted(j.job_id for j in st.jobs_elsewhere) == sorted(queued + past), st.jobs_elsewhere
    assert all(governance.is_past(j) for j in st.jobs_elsewhere if j.job_id in past), st.jobs_elsewhere
    assert words.count("past its walltime, unconfirmed") == 6, words
    assert f"connect_facility to {POLARIS}" in words and f"connect_facility to {CRUX}" in words, words
    led = ledger_session.ledger_of(app)
    assert all(led.job(i)["state"] == "running" for i in past)                   # never ended on the bound
    # the holds never shrink: Polaris still holds 2 × 10 + 5 × 12.5 of its 91 — 8.5 left, as #368 read
    pol = led.envelope("env-a0a0a0a0a0a0")
    assert governance.envelope_info(app, pol).remaining == pytest.approx(91.0 - 20.0 - 62.5), pol


async def test_8_a_job_of_this_facility_still_keeps_the_stop_from_down(world):  # noqa: F811
    """The honest-stop rule holds for the facility stopped: a job of ours kept running here keeps it `draining`, its
    spend not stopped, whatever is elsewhere (a pin — it holds on main too)."""
    from tests.test_stop_kinds import _a_job, _an_envelope

    app = world.app
    native = world.sched.add_job(state="RUNNING", name="hpcb-job-0123456789ab")
    _a_job(app, _an_envelope(app, app.state.endpoint_id), native)
    st = await server._stop_endpoint(app, jobs="keep")
    assert st.status == "draining" and st.spend_stopped is False, st
    assert [j.job_id for j in st.jobs] == ["job-0123456789ab"], st.jobs


def test_8_several_endpoints_stopped_as_one_keep_their_jobs_elsewhere():
    """A stop with nothing bound reaches each recorded endpoint and answers once (`earlier._combined`): the jobs
    elsewhere of each part are kept, each once — less one a part names as its own (its facility was stopped too)."""
    from hpc_bridge import earlier
    from hpc_bridge.models import EndpointStatus, JobInfo

    crux, pol = JobInfo(job_id="job-d0d0d0d0d0d0"), JobInfo(job_id="job-b0b0b0b0b0b0")
    anvil = EndpointStatus(status="down", block_state="cold", spend_stopped=True, jobs_elsewhere=[crux, pol])
    delta = EndpointStatus(status="down", block_state="cold", spend_stopped=True, jobs_elsewhere=[crux])
    polaris = EndpointStatus(status="draining", block_state="cold", spend_stopped=None, jobs=[pol],
                             jobs_elsewhere=[crux])
    both = earlier.combined([anvil, delta])
    assert both.status == "down" and [j.job_id for j in both.jobs_elsewhere] == [crux.job_id, pol.job_id], both
    three = earlier.combined([anvil, delta, polaris])
    assert [j.job_id for j in three.jobs] == [pol.job_id] and [j.job_id for j in three.jobs_elsewhere] == [crux.job_id]


def test_the_grace_is_the_block_records_own():
    """One rule for "it cannot still run": a block's record closes past its walltime's end by WALLTIME_GRACE_S."""
    assert governance.RAN_OUT_GRACE_S == WALLTIME_GRACE_S
