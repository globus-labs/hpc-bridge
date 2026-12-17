"""Issues #368 and #367 (Polaris and Crux personal routes, 0.1.34 / 0.1.35): what was still open on main at 892056b2.

Most of both issues was fixed on main by #372 and #376 (train #374): the note names `qstat` on PBS, a failed reading
says it is the ledger's last view and how old, the meter's words never relay "allocating nodes…", a job refused only
because unread jobs are held at their worst case is `busy`/`meter_unread`, the PBS read comes back whole past the SDK's
2,001-line cut (#387, the likely root cause of the unread meter), a cancel the cold login channel never ran says
nothing was sent, and a job the cancel's own read lists no more as current has ended. Their tests are in
tests/test_loaded_login_node.py and tests/test_followups_1216.py.

Two parts of #368's last comment were still open; each test here is red on 892056b2, but the pins (said so):

7. A job last read RUNNING ends, at the latest, one walltime after that reading. Past it, and the scheduler's kill
   grace (`earlier.WALLTIME_GRACE_S`, the rule a block's record closes by), it reads ended (unconfirmed) and nothing
   more can bill — with no scheduler read. Its hold stays its full walltime (charged + held) until a real reading
   settles it lower: never an understatement. A job last read PENDING or QUEUED has no such bound.
8. A stop on one facility could never answer `down` while jobs of ours on ANOTHER facility were listed — jobs it
   cannot end, whose meter may not read for days. The stop's `status`, `spend_stopped` and `jobs` now speak for its own
   facility; another facility's jobs are named in `jobs_elsewhere`, still counted, never said stopped.

The numbers are the issues': Polaris's 10-node debug-scaling jobs (1 h walltime, a 91 node-hour cap, the first read
25 s into its run, then ran 00:41:46), 12.5 node-hours held for a queued preemptable job, Crux's 6 h and 8 h jobs last
read RUNNING five days before, and the Anvil stop that named 14 jobs on Polaris and Crux.
"""
from __future__ import annotations

import re
import shutil
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import batch, display, server
from hpc_bridge import jobs as jobmode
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


# ---- a ledger as another facility's tool calls left it (the bound facility never reads it) -------------------------

def _envelope(app, eid: str, facility: str, endpoint: str, cap: float) -> str:
    led = batch.ledger_of(app)
    return led.add_envelope(eid, facility=facility, account=None, unit="node-hours", cap=cap,
                            deadline=time.time() + 7 * DAY, approved_by=app.session_token,
                            owner=batch.owner_of(app), endpoint_id=endpoint)


def _job(app, env: str, jid: str, native: str, *, nodes: int, walltime_h: float, state: str,
         read_ago_s: float | None = None, ran_s: float = 0.0, scheduler: str = "pbs") -> str:
    """A submit_job job of ours as the ledger holds it after its last reading: `state` "RUNNING" (read `read_ago_s` ago,
    `ran_s` into its run) or "PENDING" (queued: its full walltime held)."""
    led = batch.ledger_of(app)
    worst = nodes * walltime_h
    led.reserve_job(env, jid, session=app.session_token, worst_case=worst, partition="debug-scaling",
                    source="submit_job", walltime_s=walltime_h * H, rate=float(nodes), scheduler=scheduler,
                    deadline=(led.envelope(env) or {}).get("deadline"))
    upd: dict = {"native_id": native}
    if state == "RUNNING":
        charged = nodes * ran_s / H
        upd.update(state="running", sched_state="RUNNING", meter_source="qstat", charged=charged,
                   committed=worst - charged, metered_at=time.time() - float(read_ago_s or 0.0))
    else:
        upd.update(state="queued", sched_state="PENDING", meter_source="qstat", charged=0.0, committed=worst,
                   metered_at=time.time() - float(read_ago_s or 0.0))
    led.update_job(jid, **upd)
    return jid


# ==== 7. a job last read RUNNING cannot run past one walltime after that reading ====================================

async def test_7_crux_jobs_last_read_running_five_days_ago_read_ended_and_keep_their_full_walltime(world):  # noqa: F811
    """Crux's 6 h and 8 h jobs, last read RUNNING on 11 December, still read RUNNING "up to 8–33 node-hours more" on
    the 16th. Read from another facility (nothing reads Crux there), each is now ended (unconfirmed): nothing more can
    bill, and its hold is its full walltime — 1 node × 6 h and 4 nodes × 8 h — until a reading settles it."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    six = _job(app, env, "job-c6c6c6c6c6c6", "1201", nodes=1, walltime_h=6, state="RUNNING", read_ago_s=5 * DAY,
               ran_s=1 * H)
    eight = _job(app, env, "job-c8c8c8c8c8c8", "1202", nodes=4, walltime_h=8, state="RUNNING", read_ago_s=5 * DAY,
                 ran_s=2 * H)
    before = batch.ledger_of(app).envelope(env)

    st = await jobmode.status(app, eight)
    words = st.notice or ""
    assert st.phase == "ended" and st.job.state == "ENDED" and st.job.meter_source == "walltime", (st.phase, st.job)
    assert "has ended (unconfirmed)" in words and "08:00:00" in words, words
    assert "up to 32 node-hours is held until the accounting lists it" in words, words     # 4 nodes × 8 h
    assert "RUNNING" not in words and re.search(r"up to [\d.]+ more", words) is None, words
    assert st.job.charged + st.job.committed == pytest.approx(32.0), st.job               # never less than its worst

    six_st = await jobmode.status(app, six)
    assert six_st.phase == "ended" and "up to 6 node-hours is held" in (six_st.notice or ""), six_st.notice

    est = await jobmode.status(app, env)
    assert est.envelope.remaining == pytest.approx(100.0 - 6.0 - 32.0), est.envelope       # the cap's room: unchanged
    assert est.envelope.remaining == pytest.approx(float(before["cap"]) - 38.0)
    assert "has ended (its walltime ran out since it was last read running; unconfirmed)" in (est.notice or ""), \
        est.notice


async def test_7_a_job_within_one_walltime_of_its_reading_still_reads_running(world):  # noqa: F811
    """The bound never fires early: an 8 h job read 7 h 50 m ago may still run (a pin — it holds on main too)."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    eight = _job(app, env, "job-c8c8c8c8c8c8", "1202", nodes=4, walltime_h=8, state="RUNNING",
                 read_ago_s=7 * H + 50 * 60, ran_s=2 * H)
    st = await jobmode.status(app, eight)
    assert st.phase == "running" and st.job.state == "RUNNING", (st.phase, st.job)
    assert "up to 24 more" in (st.notice or ""), st.notice                                 # 4 × 8 − 8 charged


async def test_7_a_job_last_read_queued_has_no_such_bound(world):  # noqa: F811
    """A job last read PENDING can start any time: five days on it is still held queued at its full walltime (a pin)."""
    app = world.app
    env = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=100.0)
    q = _job(app, env, "job-c9c9c9c9c9c9", "1203", nodes=1, walltime_h=6, state="PENDING", read_ago_s=5 * DAY)
    st = await jobmode.status(app, q)
    assert st.phase == "queued" and st.job.state == "PENDING" and st.job.committed == pytest.approx(6.0), st.job


@pytest.fixture
def polaris(tmp_path):
    """The bound facility is Polaris's personal route: PBS, a debug-scaling queue counted in node-hours."""
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u", cores_per_node=32)
    return SimpleNamespace(tmp=tmp_path, sched=sched,
                           app=_app(tmp_path, sched, scheduler="pbs", partitions=[DEBUG_SCALING]))


async def test_7_polaris_debug_scaling_job_the_meter_cannot_read_ends_one_walltime_after_its_reading(polaris):
    """#368's first job: 10 nodes, 1 h, read RUNNING 25 s into its run (charged 0.07 of 10 node-hours), then every read
    failed. 49 minutes after that reading (15:50) it may still run: RUNNING, "Not read just now". A day on, its walltime
    has run out: ended (unconfirmed), its 10 node-hours held, the envelope's room unchanged — then the first reading
    that works settles it at what PBS says it ran (00:41:46 on 10 nodes)."""
    app, sched = polaris.app, polaris.sched
    out = await _confirmed(app, command="sleep 3600", partition="debug-scaling", nodes=10, walltime="01:00:00",
                           envelope={"cap": 91})
    job, native = out.job.job_id, out.job.native_id
    assert out.job.worst_case == pytest.approx(10.0) and out.envelope.unit == "node-hours", out
    base = native.split(".")[0]
    start = time.time() - 25
    sched.set(base, state="RUNNING", start_time=start)
    first = await jobmode.status(app, job)                                   # the last reading that works (15:01)
    assert first.job.state == "RUNNING" and first.job.charged == pytest.approx(10 * 25 / H, abs=0.01), first.job
    led = jobmode._ledger(app)
    sched.knob(qselect_fail=True)                                            # from now on every read fails

    led.update_job(job, metered_at=time.time() - 49 * 60)                    # 15:50: 49 minutes after that reading
    st = await jobmode.status(app, job)
    assert st.phase == "running" and st.job.state == "RUNNING", (st.phase, st.job)
    assert "Not read just now" in (st.notice or "") and "last read 49 m ago" in (st.notice or ""), st.notice

    led.update_job(job, metered_at=time.time() - DAY)                        # a day after that reading
    room = jobmode.envelope_info(app, led.envelope(out.envelope.envelope_id)).remaining
    st = await jobmode.status(app, job)
    words = st.notice or ""
    assert st.phase == "ended" and st.job.state == "ENDED" and st.job.meter_source == "walltime", (st.phase, st.job)
    assert "has ended (unconfirmed)" in words and "01:00:00" in words, words
    assert "up to 10 node-hours is held until the accounting lists it" in words, words
    assert jobmode.envelope_info(app, led.envelope(out.envelope.envelope_id)).remaining == pytest.approx(room)

    # the read works again, and PBS's history has it: F, Exit_status 0, 00:41:46 used on 10 nodes
    sched.knob(qselect_fail=False)
    sched.set(base, state="COMPLETED", start_time=start, end_time=start + 41 * 60 + 46)
    st = await jobmode.status(app, job)
    assert st.phase == "done" and st.job.state == "COMPLETED", (st.phase, st.job)
    assert st.job.charged == pytest.approx(10 * (41 * 60 + 46) / H, abs=0.005) and st.job.committed == 0, st.job


async def test_7_a_read_that_finds_it_running_again_brings_it_back(polaris):
    """Its scheduler's word wins over the bound: a job read ended (unconfirmed) that a later reading lists RUNNING —
    requeued, say — is running again, held at what it can still bill."""
    app, sched = polaris.app, polaris.sched
    out = await _confirmed(app, command="sleep 3600", partition="debug-scaling", nodes=10, walltime="01:00:00",
                           envelope={"cap": 91})
    job, base = out.job.job_id, out.job.native_id.split(".")[0]
    sched.set(base, state="RUNNING", start_time=time.time() - 25)
    await jobmode.status(app, job)
    sched.knob(qselect_fail=True)
    jobmode._ledger(app).update_job(job, metered_at=time.time() - DAY)
    assert (await jobmode.status(app, job)).phase == "ended"
    sched.knob(qselect_fail=False)
    sched.set(base, state="RUNNING", start_time=time.time() - 60)
    st = await jobmode.status(app, job)
    assert st.phase == "running" and st.job.state == "RUNNING" and st.job.committed > 9.0, (st.phase, st.job)


async def test_7_on_slurm_a_job_squeue_alone_lists_running_again_is_running_again(tmp_path, monkeypatch):
    """The same on Slurm, where slurmdbd can lag: a job the bound ended that squeue lists RUNNING again (sacct not yet)
    is running again — its end cleared — and the bound does not end it again on squeue's word."""
    sched = FakeSched(tmp_path / "sched", user="u")
    app = _app(tmp_path, sched)
    out = await _confirmed(app, command="sleep 3600", walltime="01:00:00", envelope={"cap": 20})
    job, native = out.job.job_id, out.job.native_id
    sched.set(native, state="RUNNING", elapsed=25, start_time=time.time() - 25)
    await jobmode.status(app, job)
    led = jobmode._ledger(app)
    real = jobmode._login

    async def cold(a, cmd):   # hpc-bridge's login channel answers cold_start: nothing is read
        return ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60, notice="allocating nodes…")

    monkeypatch.setattr(jobmode, "_login", cold)
    led.update_job(job, metered_at=time.time() - DAY)
    assert (await jobmode.status(app, job)).phase == "ended"
    monkeypatch.setattr(jobmode, "_login", real)
    sched.knob(hide_sacct=[native])                                   # squeue lists it; the accounting does not yet
    st = await jobmode.status(app, job)
    assert st.phase == "running" and st.job.meter_source == "squeue", (st.phase, st.job)
    assert led.job(job)["ended_at"] is None, led.job(job)
    assert (await jobmode.status(app, job)).phase == "running"     # and stays so


# ==== 8. a stop on one facility, and jobs of ours on others ==========================================================

def _polaris_and_crux(app) -> tuple[list[str], list[str]]:
    """The 14 jobs the Anvil stop named: Polaris's envelope (two debug-scaling jobs last read RUNNING about a day ago,
    five preemptable jobs queued at 12.5 node-hours each: 82.5 of its 91 held, 8.5 left, as #368 read) and Crux's (four
    jobs last read RUNNING five days ago, 6 h and 8 h, and three queued). (the jobs that can still start — queued; the
    ones whose walltime ran out)."""
    pol = _envelope(app, "env-a0a0a0a0a0a0", POLARIS, POLARIS_EID, cap=91.0)
    crux = _envelope(app, "env-c0c0c0c0c0c0", CRUX, CRUX_EID, cap=200.0)
    queued, ran_out = [], []
    ran_out.append(_job(app, pol, "job-a1a1a1a1a1a1", "2001", nodes=10, walltime_h=1, state="RUNNING",
                        read_ago_s=25 * H, ran_s=25))
    ran_out.append(_job(app, pol, "job-a2a2a2a2a2a2", "2002", nodes=10, walltime_h=1, state="RUNNING",
                        read_ago_s=24 * H, ran_s=60))
    for i in range(5):   # preemptable, queued: 10 nodes × 1.25 h = 12.5 node-hours each
        queued.append(_job(app, pol, f"job-b{i}b{i}b{i}b{i}b{i}b{i}", f"{2010 + i}", nodes=10, walltime_h=1.25,
                           state="PENDING", read_ago_s=24 * H))
    for i, wall in enumerate((6, 8, 6, 8)):
        ran_out.append(_job(app, crux, f"job-c{i}c{i}c{i}c{i}c{i}c{i}", f"{3001 + i}", nodes=1, walltime_h=wall,
                            state="RUNNING", read_ago_s=5 * DAY, ran_s=H))
    for i in range(3):
        queued.append(_job(app, crux, f"job-d{i}d{i}d{i}d{i}d{i}d{i}", f"{3010 + i}", nodes=1, walltime_h=6,
                           state="PENDING", read_ago_s=5 * DAY))
    return queued, ran_out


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
    assert "still counted" in words and "not confirmed" not in words, words   # (the harness's stop_is_honest)
    assert batch.ledger_of(app).envelope(crux)["state"] == "open"               # not this stop's to close
    # the line a person reads in the tool call says the same: stopped here, two jobs elsewhere still counted
    line = display.headline(st, display.Call("stop_endpoint", facility="anvil"))
    assert line.startswith("anvil · stopped — spend stopped here · 2 jobs elsewhere still counted"), line


async def test_8_the_anvil_stop_with_14_jobs_on_polaris_and_crux_is_down_for_anvil(world):  # noqa: F811
    """The comment's case: the Anvil stop named 14 jobs it cannot cancel and could never reach `down`. Six of them were
    last read RUNNING a day or five days ago, so their walltime has run out (7): they bill nothing more and are not
    named as billing. The eight queued ones are named in `jobs_elsewhere`, still counted."""
    app = world.app
    queued, ran_out = _polaris_and_crux(app)
    st = await server._stop_endpoint(app)
    words = st.notice or ""
    assert st.status == "down" and st.spend_stopped is True and st.jobs == [], st
    assert sorted(j.job_id for j in st.jobs_elsewhere) == sorted(queued), st.jobs_elsewhere
    assert not any(i in words for i in ran_out), words
    assert f"connect_facility to {POLARIS}" in words and f"connect_facility to {CRUX}" in words, words
    led = batch.ledger_of(app)
    assert all(led.job(i)["state"] == "ended" and led.job(i)["meter_source"] == "walltime" for i in ran_out)
    assert len(queued) + len(ran_out) == 14
    # the holds never shrink on the bound: Polaris still holds 2 × 10 + 5 × 12.5 of its 91 — 8.5 left, as #368 read
    pol = led.envelope("env-a0a0a0a0a0a0")
    assert jobmode.envelope_info(app, pol).remaining == pytest.approx(91.0 - 20.0 - 62.5), pol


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
    assert jobmode.RAN_OUT_GRACE_S == WALLTIME_GRACE_S
