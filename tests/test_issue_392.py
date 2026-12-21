"""#392 (0.1.35, Purdue Anvil, Slurm; its comment: 0.1.36, ALCF Polaris, PBS), at the issue's own numbers. Each test
here fails on main at 0283d8b and passes on this branch, unless its docstring says it is a guard.

1. **The label.** The meter's count of the jobs this ledger has no record of named every one "not started by
   hpc-bridge" and offered `exclude_jobs` for it, including another hpc-bridge server's `submit_job` job
   (`hpcb-job-<ledger id>`) and a Globus Compute endpoint's pilot block (`parsl.GlobusComputeEngine-…`). The meter reads
   only a job's name, queue and account (sacct's JobName, qstat's Job_Name), never its working directory, so the name
   is what tells them: "an hpc-bridge job from another session, not in this ledger" and "a Globus Compute endpoint's
   block (likely hpc-bridge's, from another session)". Both are still counted (they bill the same account), and no
   notice offers to exclude them as a job hpc-bridge did not start.
2. **The window on PBS with nothing running.** `meter.window` cut nothing until a running job showed qstat's times read
   as UTC, so a new envelope counted the user's whole PBS history (about two weeks: 12 pilot blocks of 1-12 days
   before it, 2.4 node-hours). With a clock no running job has checked, the window now cuts `meter.ZONE_MARGIN_S` (26
   h) before the open: every zone offset lies within UTC-12..UTC+14, so a job that ran inside the envelope is never
   cut (review round 2's rule), and one that ended up to 26 h before it still counts. The notice says why.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.test_batch_phase2a import _confirmed, _submit, pbs, world  # noqa: F401 - fixtures
from tests.test_envelope_sweep_20261208_r2 import OPEN, READ, _at, _nodes, _pbs, _ran_after_the_open

# The issue's job: 1 CPU, 23 billing units (its time limit), on the same account, RUNNING, started by another
# hpc-bridge session whose ledger this server does not have
OTHER_JOB = "hpcb-job-0a1b2c3d4e5f"
PILOT = "parsl.GlobusComputeEngine-HighThroughputExecutor.block-0.{}"
DAY = 86400.0


def _no_exclude_offer(notice: str) -> None:
    assert "not started by hpc-bridge" not in notice, notice
    assert "did not start" not in notice, notice
    assert "exclude_jobs" not in notice, notice


# ---- 1. Anvil: another hpc-bridge session's submit_job job ----------------------------------------------------------

async def test_anvil_another_sessions_hpcb_job_is_named_so_counted_and_never_offered_for_exclusion(world):  # noqa: F811
    """The issue's refusal: a job that needs 960 under a cap of 960, with the 23-unit `hpcb-job-…` job of another
    session running on the same account. It is counted (the cap cannot hold both), named for what it is, and the notice
    offers no exclude_jobs for it."""
    world.sched.add_job(name=OTHER_JOB, state="RUNNING", partition="shared", account="acct1", billing=1, cpus=1,
                        timelimit_min=23 * 60, elapsed=3600)
    out = await _submit(world.app, command="sleep 60", partition="main", account="acct1", nodes=10,
                        walltime="24:00:00", envelope={"cap": 960})
    assert out.reason == "envelope_exhausted", out
    notice = out.notice or ""
    # its 23 h limit and the 3 min a facility may bill past it: 23.05
    assert "23.05 billing units" in notice, notice
    assert f"({OTHER_JOB}, RUNNING, an hpc-bridge job from another session, not in this ledger: 23.05)" in notice, notice
    _no_exclude_offer(notice)


@pytest.mark.slow
async def test_anvil_the_open_envelopes_status_names_it_too(world):  # noqa: F811
    """After the yes, status('env-…') names it the same way: what still bills, never a job to exclude."""
    world.sched.add_job(name=OTHER_JOB, state="RUNNING", partition="shared", account="acct1", billing=1, cpus=1,
                        timelimit_min=23 * 60, elapsed=3600)
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", partition="main", account="acct1")
    env = await server._status(world.app, out.envelope.envelope_id)
    notice = env.notice or ""
    assert f"{OTHER_JOB}, RUNNING: an hpc-bridge job from another session, not in this ledger" in notice, notice
    assert [u.native_id for u in env.envelope.unledgered] != [], env.envelope
    _no_exclude_offer(notice)


async def test_a_job_hpc_bridge_did_not_start_is_still_offered_for_exclusion(world):  # noqa: F811
    """Guard (green on main): a job whose name says nothing of hpc-bridge's keeps its words and its way out."""
    world.sched.add_job(name="my-own-run", state="RUNNING", partition="shared", account="acct1", billing=1, cpus=1,
                        timelimit_min=60, elapsed=60)
    out = await _submit(world.app, command="sleep 60", partition="main", account="acct1")
    notice = out.notice or ""
    assert "(my-own-run, RUNNING, not started by hpc-bridge" in notice, notice
    assert "exclude_jobs" in notice, notice


# ---- 2. Polaris: 12 finished pilot blocks of 1-12 days before the envelope opened, nothing running ------------------

def _blocks(opened: float) -> dict:
    """12 pilot blocks on `debug`, one node, 12 minutes each (0.2 node-hours: 2.4 in all), the n-th ending n days before
    `opened` — as qstat prints them under TZ=UTC0."""
    return {f"{100 + n}.pbs": {"Job_Name": PILOT.format(n), "job_state": "F", "queue": "debug", "Exit_status": 0,
                               "stime": _at(opened - n * DAY - 720), "obittime": _at(opened - n * DAY),
                               "mtime": _at(opened - n * DAY),
                               "Resource_List": {"walltime": "01:00:00", "nodect": 1},
                               "resources_used": {"walltime": "00:12:00"}}
            for n in range(1, 13)}


def test_polaris_old_blocks_are_cut_and_one_inside_the_margin_still_counts():
    """The meter at the issue's numbers: nothing running, qstat's clock present but not checked. The blocks of 2-12
    days before are cut; the one of 1 day (24 h: inside the 26 h margin) is still counted. Red on main (2.4)."""
    from hpc_bridge import meter

    v = meter.parse_pbs(_pbs(_blocks(OPEN), timestamp=READ))
    assert v.clock is not None and not v.verified
    since = meter.window(v, OPEN, READ)
    assert since == pytest.approx(OPEN - meter.ZONE_MARGIN_S)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=since)
    assert [u["native_id"] for u in rows] == ["101"], rows
    assert sum(u["charged"] for u in rows) == pytest.approx(0.2)
    assert rows[0]["clock_unchecked"] is True


def test_the_margin_is_26_hours():
    """The named constant: zone offsets run from UTC-12 to UTC+14."""
    from hpc_bridge import meter

    assert meter.ZONE_MARGIN_S == 26 * 3600


@pytest.mark.parametrize("tz", ["Etc/GMT+12", "CST6CDT", "Etc/GMT-14"], ids=["utc-12", "us-central", "utc+14"])
def test_a_job_that_ran_inside_the_window_is_never_cut_whatever_zone_qstat_printed(tz):
    """Guard for review round 2's rule (green on main, which cut nothing here): the 64-node job that ran 1-2 h after the
    open, printed by a qstat in its own zone with nothing running, is counted whole — westmost and eastmost zones too.
    Each case goes through the 26 h cut (review round 1: at fbb77bf1 the UTC+14 one, its end read after qstat's clock,
    went through no cut at all); the margin's edge is test_issue_392_r1's."""
    from hpc_bridge import meter

    v = meter.parse_pbs(_pbs({"8.pbs": _ran_after_the_open(tz)}, timestamp=READ))
    since = meter.window(v, OPEN, READ)
    assert since == pytest.approx(OPEN - meter.ZONE_MARGIN_S, abs=1), (tz, since)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=since)
    assert {u["native_id"]: u["charged"] for u in rows}.get("8") == pytest.approx(64.0), rows


def test_a_running_job_that_checks_the_clock_keeps_the_tight_cut():
    """Guard (the issue's follow-up, green on main): once a job runs and agrees with qstat's clock, the window is the
    open less WINDOW_MARGIN_S, so the 1-day block is cut too, and no row is said to be counted for the clock."""
    from hpc_bridge import meter

    running = {"Job_Name": "live", "job_state": "R", "queue": "debug", "stime": _at(READ - 1800),
               "Resource_List": {"walltime": "01:00:00", "nodect": 1}, "resources_used": {"walltime": "00:30:00"}}
    v = meter.parse_pbs(_pbs({**_blocks(OPEN), "10.pbs": running}, timestamp=READ))
    assert v.verified
    since = meter.window(v, OPEN, READ)
    assert since == pytest.approx(OPEN - meter.WINDOW_MARGIN_S)
    rows = meter.unledgered(v, set(), set(), horizon_s=3600, rate_of=_nodes, since=since)
    assert [u["native_id"] for u in rows] == ["10"], rows
    assert not any(u.get("clock_unchecked") for u in rows)


def _add_blocks(sched, opened: float) -> list[str]:
    return [sched.add_job(name=PILOT.format(n), state="COMPLETED", nodes=1, queue="workq", timelimit_min=60,
                          start_time=opened - n * DAY - 720, end_time=opened - n * DAY) for n in range(1, 13)]


@pytest.mark.slow
async def test_polaris_a_new_proposal_counts_only_the_block_inside_the_margin_named_and_said_why(pbs):  # noqa: F811
    """submit_job's terms in a new session: the one block inside the margin is counted, named as a Globus Compute
    endpoint's block, never offered for exclusion, and the notice says why a finished job counts. Red on main (all 12,
    "not started by hpc-bridge", exclude_jobs offered)."""
    ids = _add_blocks(pbs.sched, time.time())
    out = await _submit(pbs.app, command="sleep 60", partition="workq")
    assert out.reason == "envelope_needed", out
    notice = out.notice or ""
    assert (f"job {ids[0]} ({PILOT.format(1)}, COMPLETED, a Globus Compute endpoint's block (likely hpc-bridge's, "
            "from another session)") in notice, notice
    assert not any(f"job {i} " in notice for i in ids[1:]), notice
    assert [u.native_id for u in out.envelope.unledgered] == [ids[0]], out.envelope
    assert ("The scheduler's clock was not checked on this reading (no job of the user's was running to check it "
            "against, or the times it printed did not agree with it), so the count reaches back 26 h before the "
            f"envelope's open: finished job(s) {ids[0]} may have ended before it") in notice, notice
    _no_exclude_offer(notice)


@pytest.mark.slow
async def test_polaris_an_open_envelopes_status_counts_only_the_block_inside_the_margin(pbs):  # noqa: F811
    """status('env-…') of an envelope whose own job is still queued (nothing running): the blocks of 2-12 days before
    it opened are cut, the 1-day one is counted, named, and said why. Red on main (all 12 counted and offered)."""
    from hpc_bridge import server
    from hpc_bridge.ledger import Ledger

    out = await _confirmed(pbs.app, command="sleep 60", partition="workq")
    eid = out.envelope.envelope_id
    opened = float(Ledger.open().envelope(eid)["created_at"])
    ids = _add_blocks(pbs.sched, opened)
    env = await server._status(pbs.app, eid)
    assert [u.native_id for u in env.envelope.unledgered] == [ids[0]], env.envelope
    assert env.envelope.unledgered[0].clock_unchecked is True
    notice = env.notice or ""
    assert (f"{ids[0]} ({PILOT.format(1)}: a Globus Compute endpoint's block (likely hpc-bridge's, from another "
            "session))") in notice, notice
    assert f"finished job(s) {ids[0]} may have ended before it" in notice, notice
    _no_exclude_offer(notice)


def test_the_model_carries_the_flag():
    """The structured answer says it too: UnledgeredJob.clock_unchecked."""
    from hpc_bridge.models import UnledgeredJob

    assert UnledgeredJob(**json.loads('{"native_id": "1", "clock_unchecked": true}')).clock_unchecked is True
