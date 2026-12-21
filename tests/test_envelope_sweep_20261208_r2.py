"""The envelope window, review rounds 2 (of d973b68) and 3 (of 0aee8f5). Each test marked "red on d973b68" or "red on
0aee8f5" was written failing first against it; the guards pass there too.

1. **A PBS read cuts only where a running job shows its time zone.** PBS prints its times as strings under TZ=UTC0;
   a qstat that ignores TZ (a site's own) reads every time hours early west of UTC, and a job that ran inside the
   window then reads as ended before it. d973b68 caught that only through a running job and, with nothing running,
   trusted the read (the reviewer's R2-P4: a 64-node job cut). The window applies on PBS only when a running job's
   start plus its used walltime agrees with qstat's own clock; else no window, and everything counts (an over-count,
   never an under-count). Slurm's ends are epochs: no zone to show. Round 2 also let a job of hpc-bridge's own show the
   zone by its `ctime` (`meter.vouch`); round 3 found that a late qsub or a recycled id passes a misread off as UTC
   (R3-P3, R3-P4), and the user decided (2026-12-08) to drop it: a job of ours proves nothing.
2. **The clock is the command's own line** (R2-P6): a job named `HPCB_CLOCK=…` is never read as the clock.
3. **A task on its way out is not committed again** (R2-P7): squeue's COMPLETING lines are not runs to hold.
"""
from __future__ import annotations

import json
import os
import time

import pytest

from tests.test_batch_phase2a import _confirmed, _submit, pbs  # noqa: F401 - `pbs`: the fixture

OPEN = 1_800_000_000.0
READ = OPEN + 3 * 3600
B4 = "billing=4,cpu=4,node=1"


def _at(x: float, tz: str = "UTC0") -> str:
    from hpc_bridge import meter

    old = os.environ.get("TZ")
    os.environ["TZ"] = tz
    time.tzset()
    try:
        return time.strftime(meter.PBS_TIME, time.localtime(x))
    finally:
        if old is None:
            del os.environ["TZ"]
        else:
            os.environ["TZ"] = old
        time.tzset()


def _pbs(jobs: dict, *, timestamp: float) -> str:
    from hpc_bridge import meter

    return f"{meter.QSTAT_MARK}\n" + json.dumps({"timestamp": int(timestamp), "Jobs": jobs}) + "\nHPCB_QSTAT_RC=0\n"


def _slurm(sacct: list[str], squeue: list[str], *, clock: float) -> str:
    from hpc_bridge import meter

    return "\n".join([meter.SACCT_MARK, *sacct, "HPCB_SACCT_RC=0", meter.SQUEUE_MARK, *squeue, "HPCB_SQUEUE_RC=0",
                      f"{meter.CLOCK_MARK}{int(clock)}", meter.END_MARK])


def _nodes(r):
    return (r.nodes or 1.0, "node-hours")


def _ran_after_the_open(tz: str) -> dict:
    """A 64-node job that ran from 1 h to 2 h after the open, printed in zone `tz`."""
    return {"Job_Name": "afteropen", "job_state": "F", "queue": "prod", "Exit_status": 0,
            "stime": _at(OPEN + 3600, tz), "obittime": _at(OPEN + 7200, tz), "mtime": _at(OPEN + 7200, tz),
            "Resource_List": {"walltime": "02:00:00", "nodect": 64}, "resources_used": {"walltime": "01:00:00"}}


# ---- 1. a PBS read cuts only where its time zone is shown --------------------------------------------------------------

def test_a_pbs_read_with_nothing_running_and_nothing_of_ours_cuts_nothing_that_ran_inside_the_window():
    """The reviewer's R2-P4: qstat printing US Central, nothing running. Red on d973b68 (the 64-node job was cut).
    Since #392 such a read cuts ZONE_MARGIN_S (26 h) before the open, not nothing: the job is still counted."""
    from hpc_bridge import meter

    queued = {"Job_Name": "waiting", "job_state": "Q", "queue": "prod", "qtime": _at(OPEN - 600, "CST6CDT"),
              "Resource_List": {"walltime": "01:00:00", "nodect": 1}}
    v = meter.parse_pbs(_pbs({"8.pbs": _ran_after_the_open("CST6CDT"), "9.pbs": queued}, timestamp=READ))
    assert meter.window(v, OPEN, READ) == pytest.approx(OPEN - meter.ZONE_MARGIN_S)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=meter.window(v, OPEN, READ))
    assert {u["native_id"]: u["charged"] for u in rows}["8"] == pytest.approx(64.0), rows


def test_a_running_job_that_agrees_with_qstats_clock_lets_the_window_cut():
    """Guard (green on d973b68): read as UTC with a job running, the window applies — history is left out."""
    from hpc_bridge import meter

    running = {"Job_Name": "live", "job_state": "R", "queue": "prod", "stime": _at(READ - 1800),
               "Resource_List": {"walltime": "01:00:00", "nodect": 1}, "resources_used": {"walltime": "00:30:00"}}
    old = {**_ran_after_the_open("UTC0"), "stime": _at(OPEN - 7200), "obittime": _at(OPEN - 3600),
           "mtime": _at(OPEN - 3600)}
    v = meter.parse_pbs(_pbs({"8.pbs": _ran_after_the_open("UTC0"), "7.pbs": old, "10.pbs": running}, timestamp=READ))
    since = meter.window(v, OPEN, READ)
    assert since == pytest.approx(OPEN - meter.WINDOW_MARGIN_S)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=since)
    assert sorted(u["native_id"] for u in rows) == ["10", "8"], rows


async def _ours_ten_minutes_ago(pbs, *, recorded_before_s: float = 5.0):  # noqa: F811
    """An envelope this session opened ten minutes ago, with a job of hpc-bridge's own whose qsub ran then (still
    queued); the ledger recorded the job `recorded_before_s` before that qsub."""
    from hpc_bridge.ledger import Ledger

    out = await _confirmed(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 40})
    real = time.time()
    led = Ledger.open()
    led.update_envelope(out.envelope.envelope_id, created_at=real - 600)
    led.update_job(out.job.job_id, created_at=real - 590 - recorded_before_s)
    pbs.sched.set(out.job.native_id.split(".")[0], submit=real - 590)
    return out.envelope.envelope_id, led, real - 600


@pytest.mark.slow
async def test_a_job_of_ours_does_not_prove_the_zone_with_nothing_running_nothing_is_cut(pbs):  # noqa: F811
    """A qstat printing US Central, hpc-bridge's own job in the read, nothing running: nothing shows the zone, and
    nothing is cut. Red on d973b68 (the job that ran after the open was cut)."""
    from hpc_bridge import jobs

    eid, led, opened = await _ours_ten_minutes_ago(pbs)
    pbs.sched.knob(qstat_tz="CST6")
    quick = pbs.sched.add_job(name="quick", state="FAILED", queue="workq", timelimit_min=60, start_time=opened + 30,
                              end_time=opened + 90)
    t = await jobs.tick(pbs.app, envelope_ids=[eid])
    assert t.ok, t.error
    assert quick in [u["native_id"] for u in json.loads(led.envelope(eid)["unledgered"])]


@pytest.mark.slow
@pytest.mark.parametrize("recorded_before_s", [6 * 3600, 40 * 86400], ids=["late_qsub", "recycled_id"])
async def test_a_job_of_ours_with_a_late_or_recycled_ctime_proves_nothing(pbs, recorded_before_s):  # noqa: F811
    """The reviewer's R3-P3 and R3-P4: hpc-bridge's own job whose qsub ran 6 h after its ledger record (a submit of
    unknown fate found later; a swarm's qsub held in Globus Compute's queue), or a 40-day-old record whose id PBS has
    reused; a qstat printing US Central; nothing running. Its `ctime`, read 6 h early, still lies after the record, and
    round 2's `vouch` took the read for UTC. Nothing may be cut. Red on 0aee8f5 (the job that ran after the open was
    cut)."""
    from hpc_bridge import jobs

    eid, led, opened = await _ours_ten_minutes_ago(pbs, recorded_before_s=recorded_before_s)
    pbs.sched.knob(qstat_tz="CST6")
    quick = pbs.sched.add_job(name="quick", state="FAILED", queue="workq", timelimit_min=60, start_time=opened + 30,
                              end_time=opened + 90)
    t = await jobs.tick(pbs.app, envelope_ids=[eid])
    assert t.ok, t.error
    assert quick in [u["native_id"] for u in json.loads(led.envelope(eid)["unledgered"])]


async def test_a_first_proposal_on_pbs_with_nothing_to_show_the_zone_counts_the_history(pbs):  # noqa: F811
    """The rule's cost, said plainly: a first proposal on PBS, with nothing of the user's running and no job of
    hpc-bridge's own in qstat's history, cannot show the zone, so the user's ended jobs are held too (over, never under).
    Red on d973b68 (it cut them). Since #392 only those of the last ZONE_MARGIN_S (26 h): one of 20 h before is held,
    one of 2 days before is not (it had been, with two weeks of history)."""
    now = time.time()
    recent = pbs.sched.add_job(name="recent", state="COMPLETED", nodes=1, queue="workq", timelimit_min=60,
                               start_time=now - 20 * 3600 - 3600, end_time=now - 20 * 3600)
    old = pbs.sched.add_job(name="old", state="COMPLETED", nodes=1, queue="workq", timelimit_min=60,
                            start_time=now - 2 * 86400 - 3600, end_time=now - 2 * 86400)
    out = await _submit(pbs.app, command="sleep 60", partition="workq")
    assert out.reason == "envelope_needed" and f"job {recent} " in (out.notice or ""), out.notice
    assert f"job {old} " not in (out.notice or ""), out.notice


# ---- 2. the clock is the command's own line ------------------------------------------------------------------------------

def test_a_job_named_like_the_clock_mark_is_not_the_clock():
    """The reviewer's R2-P6. Red on d973b68 (the name's 9999999999 was the clock: every ended job cut)."""
    from hpc_bridge import meter

    raw = _slurm([f"21|x {meter.CLOCK_MARK}9999999999|COMPLETED|3600|60|{B4}|{B4}|main|hpcb|0:0|None|"
                  f"{int(OPEN + 3600)}"], [f"22|PENDING|0:00|1:00:00|4|main|None|y {meter.CLOCK_MARK}9999999999"],
                 clock=READ)
    v = meter.parse_slurm(raw)
    assert v.clock == pytest.approx(READ), v.clock
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, since=meter.window(v, OPEN, READ))
    assert "21" in [u["native_id"] for u in rows], rows


# ---- 3. a task on its way out is not committed again -----------------------------------------------------------------

def test_a_completing_task_is_not_held_as_a_run_squeue_shows():
    """The reviewer's R2-P7: task 1 COMPLETED in sacct and COMPLETING in squeue, task 2 RUNNING in squeue only. Only
    task 2 is a run to hold. Red on d973b68 (8.0 committed)."""
    from hpc_bridge import meter

    raw = _slurm([f"30_1|arr|COMPLETED|600|60|{B4}|{B4}|main|hpcb|0:0|None|{int(READ - 10)}"],
                 ["30_1|COMPLETING|10:00|1:00:00|4|main|None|arr", "30_2|RUNNING|1:00|1:00:00|4|main|None|arr"],
                 clock=READ)
    rows = meter.unledgered(meter.parse_slurm(raw), set(), set(), horizon_s=3600, since=OPEN)
    assert rows[0]["committed"] == pytest.approx(4.2), rows   # task 2: its hour and the 3 min allowance, × 4
