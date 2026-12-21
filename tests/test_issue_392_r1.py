"""#392, review round 1 (of fbb77bf1). Each test marked "red on fbb77bf1" was written failing first against it; the
guards pass there too.

1. **Once a job runs, the count jumped back to the whole history** (CONFIRMED). fbb77bf1 cut 26 h before the open
   while nothing ran, but `_trust_clock` still DROPPED the clock when a running job's times disagreed with it — a qstat
   printing its own zone (the job's start reads hours early), or a job resumed after a suspension (its used walltime
   short of its run) — and a read with no clock had no window at all. So a proposal capped without a 3-day-old job
   counted it once the envelope's own job ran, past the cap the user approved; and the notice's "once a job of the
   user's is running, a reading counts only what ran since the open" was false. Now the clock is kept (an epoch: no
   zone in it) and only trust is taken away: such a read cuts ZONE_MARGIN_S before the open, like one with nothing
   running, and the notice says only what is true on every path.
2. **The unchecked cut no longer trusts qstat's clock alone** (PLAUSIBLE, fixed as it is the simplest form): the cut is
   the earlier of the open on qstat's clock and the open on this machine's, each less ZONE_MARGIN_S, so it is safe if
   either clock is right. A login node's clock 27 h ahead had cut a job that ran inside the envelope.
3. **The guards reach the 26 h cut** (test gap): the UTC+14 guard of round 0 passed through the no-cut path (its end
   read after qstat's clock); the job in the envelope's first minute, read at the margin's edge, is pinned here.
"""
from __future__ import annotations

import time

import pytest

from tests.test_batch_phase2a import _submit, pbs  # noqa: F401 - fixtures
from tests.test_envelope_sweep_20261208_r2 import OPEN, READ, _at, _nodes, _pbs, _ran_after_the_open, _slurm
from tests.test_issue_392 import _blocks

FALSE_PROMISE = "Once a job of the user's is running, a reading counts only what ran since the open"


# ---- 1. a running job whose times disagree keeps the 26 h cut ---------------------------------------------------------

@pytest.mark.slow
async def test_a_zone_site_keeps_the_26h_cut_once_the_envelopes_own_job_runs(pbs):  # noqa: F811
    """The reviewer's scenario: qstat prints US Central whatever TZ says; history holds a job of 3 days before and one
    of 10 h before, nothing running. The proposal holds the 10 h one only and caps at 8. Once the envelope's own job
    runs, its start reads 6 h early: the read stays cut 26 h before the open, the 3-day-old job stays out, and the
    envelope stays within the cap the user approved. Red on fbb77bf1 (8.67 + 3.34 of 8: the old job was back)."""
    from hpc_bridge import server

    pbs.sched.knob(qstat_tz="CST6")
    now = time.time()
    old = pbs.sched.add_job(name="old", state="COMPLETED", nodes=1, queue="workq", timelimit_min=60,
                            start_time=now - 3 * 86400 - 3600, end_time=now - 3 * 86400)
    recent = pbs.sched.add_job(name="recent", state="COMPLETED", nodes=1, queue="workq", timelimit_min=60,
                               start_time=now - 10 * 3600 - 3600, end_time=now - 10 * 3600)
    first = await _submit(pbs.app, command="sleep 60", partition="workq")
    assert first.reason == "envelope_needed", first
    assert f"job {old} " not in (first.notice or "") and f"job {recent} " in (first.notice or ""), first.notice
    out = await _submit(pbs.app, command="sleep 60", partition="workq", confirm_spend=True)
    assert out.phase in ("queued", "running"), out
    pbs.sched.set(out.job.native_id, state="RUNNING", start_time=time.time() - 600)
    env = await server._status(pbs.app, out.envelope.envelope_id)
    ids = [u.native_id for u in env.envelope.unledgered]
    assert old not in ids and recent in ids, ids
    assert env.envelope.spent + env.envelope.committed <= env.envelope.cap + 0.01, env.envelope
    # and no notice promises what a running job may not do (check the clock)
    notice = env.notice or ""
    assert "or the times it printed did not agree with it" in notice, notice
    assert FALSE_PROMISE not in notice and FALSE_PROMISE not in (first.notice or ""), notice


def test_a_resumed_running_job_keeps_the_26h_cut():
    """Times printed in UTC, a running job of the user's suspended for an hour (its used walltime an hour short of its
    run, past USED_LAG_S): the 12 history blocks still count 0.2 node-hours, as with nothing running. Red on fbb77bf1
    (2.4: no window)."""
    from hpc_bridge import meter

    v0 = meter.parse_pbs(_pbs(_blocks(OPEN), timestamp=READ))
    r0 = meter.unledgered(v0, set(), set(), horizon_s=3600, rate_of=_nodes, since=meter.window(v0, OPEN, READ))
    resumed = {"Job_Name": "mine", "job_state": "R", "queue": "debug", "stime": _at(READ - 7200),
               "Resource_List": {"walltime": "04:00:00", "nodect": 1}, "resources_used": {"walltime": "01:00:00"}}
    v1 = meter.parse_pbs(_pbs({**_blocks(OPEN), "50.pbs": resumed}, timestamp=READ))
    assert v1.clock == pytest.approx(READ, abs=1) and not v1.verified
    r1 = meter.unledgered(v1, set(), set(), horizon_s=3600, rate_of=_nodes, since=meter.window(v1, OPEN, READ))
    ended0 = sum(u["charged"] for u in r0 if u["native_id"] != "50")
    ended1 = sum(u["charged"] for u in r1 if u["native_id"] != "50")
    assert ended0 == pytest.approx(0.2) and ended1 == pytest.approx(ended0), (ended0, ended1)


def test_times_read_after_qstats_clock_keep_the_clock_and_get_the_26h_cut():
    """East of UTC: an end read after qstat's clock takes trust away, never the clock — the read cuts 26 h before the
    open, not nothing. Red on fbb77bf1 (clock dropped, no window)."""
    from hpc_bridge import meter

    v = meter.parse_pbs(_pbs({"8.pbs": _ran_after_the_open("Etc/GMT-14")}, timestamp=READ))
    assert v.clock == pytest.approx(READ, abs=1) and not v.verified
    assert meter.window(v, OPEN, READ) == pytest.approx(OPEN - meter.ZONE_MARGIN_S, abs=1)


def test_a_slurm_end_after_the_login_clock_gets_the_26h_cut():
    """The same rule on Slurm (an End after the login node's `date`: its clock runs behind slurmdbd's): the clock is
    kept, untrusted, and the cut is the earlier of the two clocks' opens less 26 h. Red on fbb77bf1 (no window)."""
    from hpc_bridge import meter

    line = "{id}|theirs|COMPLETED|60|60|billing=4,cpu=4,node=1|billing=4,cpu=4,node=1|main|hpcb|0:0|None|{end}"
    raw = _slurm([line.format(id=7, end=int(READ + 600)), line.format(id=8, end=int(OPEN - 3 * 86400))], [],
                 clock=READ)
    v = meter.parse_slurm(raw)
    assert v.clock == pytest.approx(READ, abs=1) and not v.verified
    since = meter.window(v, OPEN, READ)
    assert since == pytest.approx(OPEN - meter.ZONE_MARGIN_S, abs=1)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, since=since)
    assert [u["native_id"] for u in rows] == ["7"], rows


# ---- 2. the unchecked cut is safe if either clock is right -----------------------------------------------------------

def test_a_qstat_clock_ahead_of_the_scheduler_never_cuts_a_job_inside_the_envelope():
    """The reviewer's PLAUSIBLE case: nothing running, qstat's `timestamp` 27 h ahead of the times the server printed
    (and of this machine's clock). A job that ran in the envelope's first 20 minutes is counted. Red on fbb77bf1 (the
    cut lay an hour after the open)."""
    from hpc_bridge import meter

    ran = {"Job_Name": "inside", "job_state": "F", "queue": "prod", "Exit_status": 0,
           "stime": _at(OPEN + 600), "obittime": _at(OPEN + 1200), "mtime": _at(OPEN + 1200),
           "Resource_List": {"walltime": "01:00:00", "nodect": 64}, "resources_used": {"walltime": "00:10:00"}}
    v = meter.parse_pbs(_pbs({"8.pbs": ran}, timestamp=READ + 27 * 3600))
    since = meter.window(v, OPEN, READ)
    assert since == pytest.approx(OPEN - meter.ZONE_MARGIN_S, abs=1)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=since)
    assert [u["native_id"] for u in rows] == ["8"], rows


def test_a_qstat_clock_behind_this_machines_moves_the_cut_earlier():
    """Guard (green on fbb77bf1): qstat's clock an hour behind this machine's — the open on qstat's clock is the
    earlier, so it is the cut."""
    from hpc_bridge import meter

    v = meter.parse_pbs(_pbs({}, timestamp=READ - 3600))
    assert meter.window(v, OPEN, READ) == pytest.approx(OPEN - 3600 - meter.ZONE_MARGIN_S, abs=1)


# ---- 3. the guards reach the cut, at its edge ------------------------------------------------------------------------

@pytest.mark.parametrize("tz", ["Etc/GMT+12", "Etc/GMT-14"], ids=["utc-12", "utc+14"])
def test_a_job_in_the_envelopes_first_minute_is_counted_under_the_26h_cut(tz):
    """The reviewer's boundary guard (green on fbb77bf1): a 64-node job that ran in the envelope's first minutes,
    printed at UTC-12 (it reads 12 h early) and at UTC+14 (read late enough that the clock is trusted: the 26 h cut
    applies on both). It is counted."""
    from hpc_bridge import meter

    job = {"Job_Name": "first", "job_state": "F", "queue": "prod", "Exit_status": 0,
           "stime": _at(OPEN + 10, tz), "obittime": _at(OPEN + 70, tz), "mtime": _at(OPEN + 70, tz),
           "Resource_List": {"walltime": "01:00:00", "nodect": 64}, "resources_used": {"walltime": "00:01:00"}}
    read = OPEN + 20 * 3600   # a UTC+14 end (OPEN + 14 h) is not after qstat's clock
    v = meter.parse_pbs(_pbs({"8.pbs": job}, timestamp=read))
    assert v.clock is not None and not v.verified, tz
    since = meter.window(v, OPEN, read)
    assert since == pytest.approx(OPEN - meter.ZONE_MARGIN_S, abs=1), tz
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=since)
    assert [u["native_id"] for u in rows] == ["8"], (tz, rows)
