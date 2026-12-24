"""The envelope window, review round 1 (of 6480e89): two ways the window dropped spend, and its hardening. Each test
marked "red on 6480e89" was written failing first against it; the guards (item 5) pass there too.

1. A job squeue lists as live is never dropped: its sacct rows may all have ended before the open (a requeued job whose
   next run slurmdbd has not recorded), and squeue still lists it. Its next run holds a full walltime at its own rate —
   which also commits a requeued job's next run (on main, never committed).
2. The two clocks: the envelope's open is this machine's clock, a job's end the scheduler's. The difference is measured
   on every read (Slurm: the login node's `date +%s` in the same call; PBS: qstat's own `timestamp`) and the window is
   cut on the scheduler's clock; sacct's own -S is `now-<seconds>`, on the scheduler's clock too. A fast laptop no
   longer drops a short job that ran after the open.
3. Time zones: Slurm's End is read as an epoch (`SLURM_TIME_FORMAT=%s`), no zone involved. PBS's times stay strings
   under TZ=UTC0, checked on each read against qstat's own clock: an end or a running job's start after it, or a running
   job whose start plus its used walltime lies far before it, says its times did not read as UTC, and that read cuts
   nothing (no window: everything counts).
4. A PBS job that ended with no `obittime` is dated by its `mtime` (never before its end); with neither it counts.
5. Guards: a known or excluded `123` never hides `1234`.
"""
from __future__ import annotations

import json
import shlex
import shutil
import subprocess
import time

import pytest

from tests.test_batch_phase2a import pbs, world  # noqa: F401 - `pbs`, `world`: the fixtures

pytestmark = [pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")]

OPEN = 1_800_000_000.0
EID = "env-0000000000f1"


def _slurm(sacct: list[str], squeue: list[str], *, clock: float | None = None) -> str:
    from hpc_bridge import meter

    return "\n".join([meter.SACCT_MARK, *sacct, "HPCB_SACCT_RC=0", meter.SQUEUE_MARK, *squeue, "HPCB_SQUEUE_RC=0",
                      *([f"HPCB_CLOCK={int(clock)}"] if clock is not None else []), meter.END_MARK])


def _pbs(jobs: dict, *, timestamp: float) -> str:
    from hpc_bridge import meter

    return f"{meter.QSTAT_MARK}\n" + json.dumps({"timestamp": int(timestamp), "Jobs": jobs}) + "\nHPCB_QSTAT_RC=0\n"


def _at(x: float) -> str:
    from hpc_bridge import meter

    return time.strftime(meter.PBS_TIME, time.gmtime(x))


def _envelope(app, *, opened: float, deadline: float) -> object:
    from hpc_bridge import ledger_session
    from hpc_bridge.ledger import Ledger

    led = Ledger.open()
    led.add_envelope(EID, facility="fakehpc", account=None, unit="billing units", cap=50.0, deadline=deadline,
                     approved_by="s", owner=ledger_session.owner_of(app), now=opened)
    return led


def _listed(led) -> list[str]:
    return [u["native_id"] for u in json.loads((led.envelope(EID) or {})["unledgered"])]


# ---- 1. a job squeue lists as live is never dropped -------------------------------------------------------------------

def test_a_requeued_job_whose_sacct_runs_all_ended_before_the_open_still_holds_its_next_run():
    """Red on 6480e89 (the reviewer's P1): its earlier run ended before the open; squeue lists it PENDING again."""
    from hpc_bridge import meter

    raw = _slurm([f"9|theirs|REQUEUED|1800|60|billing=4,cpu=4,node=1|billing=4,cpu=4,node=1|main|hpcb|0:0|None|"
                  f"{int(OPEN - 3600)}"], ["9|PENDING|0:00|1:00:00|4|main|BeginTime|theirs"], clock=OPEN + 600)
    rows = meter.unledgered(meter.parse_slurm(raw), set(), set(), horizon_s=3600, since=OPEN - meter.WINDOW_MARGIN_S)
    assert [u["native_id"] for u in rows] == ["9"], rows
    # an hour and the 3 min a facility may bill past it, × 4
    assert rows[0]["charged"] == pytest.approx(0.0) and rows[0]["committed"] == pytest.approx(4.2), rows
    assert rows[0]["state"] == "PENDING", rows


def test_a_requeued_jobs_next_run_is_committed():
    """The follow-up the review listed as pre-existing on main: an earlier run inside the window is charged, and the
    next run squeue lists (no sacct row yet) is committed. Red on 6480e89 (and on main: committed 0)."""
    from hpc_bridge import meter

    raw = _slurm([f"9|theirs|REQUEUED|1800|60|billing=4,cpu=4,node=1|billing=4,cpu=4,node=1|main|hpcb|0:0|None|"
                  f"{int(OPEN + 1800)}"], ["9|PENDING|0:00|1:00:00|4|main|BeginTime|theirs"], clock=OPEN + 2400)
    rows = meter.unledgered(meter.parse_slurm(raw), set(), set(), horizon_s=3600, since=OPEN - meter.WINDOW_MARGIN_S)
    assert rows[0]["charged"] == pytest.approx(2.0) and rows[0]["committed"] == pytest.approx(4.2), rows


# ---- 2. the two clocks ------------------------------------------------------------------------------------------------

async def test_a_fast_laptop_drops_nothing_that_ran_after_the_open_on_pbs(pbs, monkeypatch):  # noqa: F811
    """This machine's clock 5 minutes fast; a 1-minute job of the user's ran 30 s after the open. Red on 6480e89 (the
    reviewer's P2: dropped)."""
    from hpc_bridge import governance, sched_channel

    fast, real = 300.0, time.time()
    monkeypatch.setattr(sched_channel, "_now", lambda: time.time() + fast)
    opened = real - 600
    led = _envelope(pbs.app, opened=opened + fast, deadline=real + fast + 3600)
    quick = pbs.sched.add_job(name="quick", state="FAILED", queue="workq", timelimit_min=60, start_time=opened + 30,
                              end_time=opened + 90)
    pbs.sched.add_job(name="old", state="FAILED", queue="workq", timelimit_min=60, start_time=opened - 7200,
                      end_time=opened - 3600)
    # a job running shows the read's zone (review round 2: a PBS read with nothing to show it cuts nothing)
    running = pbs.sched.add_job(name="running", state="RUNNING", queue="workq", timelimit_min=120,
                                start_time=real - 1800)
    t = await governance.tick(pbs.app, envelope_ids=[EID])
    assert t.ok, t.error
    assert sorted(_listed(led)) == sorted([quick, running]), _listed(led)    # the old one is still left out


async def test_a_fast_laptop_drops_nothing_that_ran_after_the_open_on_slurm(world, monkeypatch):  # noqa: F811
    """The same on Slurm: sacct's own -S was this machine's clock too. Red on 6480e89."""
    from hpc_bridge import governance, sched_channel

    fast, real = 300.0, time.time()
    monkeypatch.setattr(sched_channel, "_now", lambda: time.time() + fast)
    opened = real - 600
    led = _envelope(world.app, opened=opened + fast, deadline=real + fast + 3600)
    quick = world.sched.add_job(name="quick", state="COMPLETED", elapsed=60, billing=4, timelimit_min=60,
                                end_time=opened + 90)
    world.sched.add_job(name="old", state="COMPLETED", elapsed=60, billing=4, timelimit_min=60,
                        end_time=opened - 3600)
    t = await governance.tick(world.app, envelope_ids=[EID])
    assert t.ok, t.error
    assert _listed(led) == [quick], _listed(led)


# ---- 3. time zones ----------------------------------------------------------------------------------------------------

def test_slurm_ends_are_read_as_epochs():
    """No zone between sacct and the meter. Red on 6480e89 (an epoch End was not read: the old job counted)."""
    from hpc_bridge import meter

    assert "SLURM_TIME_FORMAT=%s" in meter.slurm_cmd("now-600")
    line = "{id}|theirs|COMPLETED|60|60|billing=4,cpu=4,node=1|billing=4,cpu=4,node=1|main|hpcb|0:0|None|{end}"
    raw = _slurm([line.format(id=7, end=int(OPEN - 3600)), line.format(id=8, end=int(OPEN + 60))], [],
                 clock=OPEN + 600)
    rows = meter.unledgered(meter.parse_slurm(raw), set(), set(), horizon_s=3600, since=OPEN - meter.WINDOW_MARGIN_S)
    assert [u["native_id"] for u in rows] == ["8"], rows


async def test_pbs_times_printed_west_of_utc_cut_nothing(pbs):  # noqa: F811
    """A site's qstat that prints its times in its own zone (UTC-6), whatever TZ says: every time reads 6 h early, so a
    job that ended after the open read as hours before it. A running job's start plus its used walltime then lies hours
    before qstat's own clock: that read cuts nothing. Red on 6480e89 (the job was dropped)."""
    from hpc_bridge import governance

    real = time.time()
    opened = real - 600
    led = _envelope(pbs.app, opened=opened, deadline=real + 3600)
    pbs.sched.knob(qstat_tz="CST6")
    running = pbs.sched.add_job(name="running", state="RUNNING", queue="workq", timelimit_min=120,
                                start_time=real - 3600)
    quick = pbs.sched.add_job(name="quick", state="FAILED", queue="workq", timelimit_min=60, start_time=opened + 30,
                              end_time=opened + 90)
    t = await governance.tick(pbs.app, envelope_ids=[EID])
    assert t.ok, t.error
    assert sorted(_listed(led)) == sorted([running, quick]), _listed(led)


def test_pbs_times_that_read_after_qstats_own_clock_cut_nothing():
    """The other way (east of UTC): an end, or a running job's start, after qstat's own clock. Red on 6480e89 (no
    clock was read). Since #392's review round 1 such a read keeps its clock, untrusted (not `verified`): it cuts
    ZONE_MARGIN_S before the open, never the tight window."""
    from hpc_bridge import meter

    now = OPEN + 600
    ahead = {"1.pbs": {"Job_Name": "r", "job_state": "R", "queue": "q", "stime": _at(now + 9 * 3600 - 600),
                       "Resource_List": {"walltime": "02:00:00", "nodect": 1},
                       "resources_used": {"walltime": "00:10:00"}}}
    assert not meter.parse_pbs(_pbs(ahead, timestamp=now)).verified
    fine = {"1.pbs": {**ahead["1.pbs"], "stime": _at(now - 600)}}
    v = meter.parse_pbs(_pbs(fine, timestamp=now))
    assert v.clock == pytest.approx(now) and v.verified


# ---- 4. a PBS end with no obittime ------------------------------------------------------------------------------------

def test_a_pbs_job_that_ended_with_no_obittime_is_dated_by_its_mtime():
    """The reviewer's P3. Red on 6480e89 (it counted in every envelope)."""
    from hpc_bridge import meter

    def ended(**t: float) -> dict:
        return {"Job_Name": "old", "job_state": "F", "queue": "q", "Exit_status": 0, "stime": _at(OPEN - 4 * 86400),
                "Resource_List": {"walltime": "00:20:00", "nodect": 2}, "resources_used": {"walltime": "00:10:00"},
                **{k: _at(v) for k, v in t.items()}}

    jobs_ = {"5.pbs": ended(mtime=OPEN - 4 * 86400 + 600),          # its mtime: days before the open
             "6.pbs": ended(mtime=OPEN + 60),                        # changed after the open: counted
             "7.pbs": ended()}                                       # neither: counted
    rows = meter.unledgered(meter.parse_pbs(_pbs(jobs_, timestamp=OPEN + 600)), set(), set(), horizon_s=3600,
                            since=OPEN - meter.WINDOW_MARGIN_S, rate_of=lambda r: (1.0, "node-hours"))
    assert sorted(u["native_id"] for u in rows) == ["6", "7"], rows


# ---- 5. guards: a known or excluded `123` never hides `1234` (green on 6480e89 too) ----------------------------------

def test_a_known_or_excluded_123_does_not_hide_1234_in_the_meter():
    from hpc_bridge import governance, meter

    q = {"Job_Name": "j", "job_state": "Q", "queue": "q", "Resource_List": {"walltime": "01:00:00", "nodect": 1}}
    view = meter.parse_pbs(_pbs({"123.server": q, "1234.server": q}, timestamp=OPEN))
    for known, excluded in (({"123"}, set()), (set(), {"123.server"}), (set(), {"123"})):
        rows = meter.unledgered(view, known, excluded, horizon_s=3600, rate_of=lambda r: (1.0, "node-hours"))
        assert [u["native_id"] for u in rows] == ["1234"], (known, excluded, rows)
    kept = governance._less_excluded([{"native_id": "123"}, {"native_id": "1234"}], {"123.server"})
    assert [u["native_id"] for u in kept] == ["1234"], kept


async def test_a_known_or_excluded_123_does_not_hide_1234_in_a_hand_submits_adoption(pbs):  # noqa: F811
    from hpc_bridge import sched_jobs

    raw = ("HPCB_BEFORE_OK\nHPCB_AFTER_OK\nHPCB_CMD_ENDED\nHPCB_NEW_BEGIN\n123.pbs-0001.example.org\n"
           "1234.pbs-0001.example.org\nHPCB_NEW_END\nHPCB_REQ_END\n")
    res = await sched_jobs._adopt_from(pbs.app, {"token": "t1", "envelope_id": EID, "created_at": time.time()},
                                       {"id": EID}, raw, sched_jobs.HandResult(), final=True, adopt=False, known=set(),
                                       excluded={"123.pbs-0001"})
    assert res.pending == ["1234.pbs-0001.example.org"], res


def test_the_login_nodes_filter_keeps_1234_when_123_is_known():
    from hpc_bridge import sched_jobs

    lines = ["123", "123.server", "123[].server", "123[2].server", "123_4", "1234", "1234.server", "12345_1"]
    words = " ".join(shlex.quote(x) for x in lines)
    out = subprocess.run(["bash", "-c", f"printf '%s\\n' {words} | {sched_jobs._skip_filter(['123'])}"],
                         capture_output=True, text=True, timeout=30)
    assert out.stdout.split() == ["1234", "1234.server", "12345_1"], out
