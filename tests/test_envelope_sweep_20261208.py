"""The envelope sweep, after the Aurora pilot of 2026-12-08: what the meter counts in an envelope as jobs hpc-bridge did
not start. Each test below marked "red on aa1782e" was written failing first against aa1782e (release 0.1.30).

A. **History.** PBS's `qstat -x` keeps ended jobs for days, and the meter counted every one in the view as a job
   hpc-bridge did not start: a swarm envelope opened on Dec 8 was charged 0.445 node-hours for three FAILED jobs of
   Dec 2-5, and read spent 0.8861 of a cap of 0.6667. Slurm's read has a window (`sacct -S`, from the earliest envelope
   read), PBS's had none, and on either a reading of several envelopes counted, in each, every job since the EARLIEST
   one's open. The rule now, one for both: a job charges an envelope only if it may have run while the envelope was
   open. One the scheduler says ended before the open (less the two clocks' margin) charges it nothing; one that ran
   across the open counts whole, the part before the open included (as sacct's window lists it, and as the proposal
   counted it when the cap was set): over by that part, never under. One whose end cannot be read counts.
B. **Excluded ids.** A job excluded by its full PBS id (`9180854.aurora-pbs-0001…`, as qselect prints it and the
   swarm's baseline kept it) was still counted: the meter's rows carry the base id (`9180854`). Excluded and known ids
   now meet the scheduler's by their base ids, on both sides — the meter's rows, the squeue-only reads, and a hand
   submit's adoption (its filter on the login node too).
C. (characterization, green on aa1782e) No decision reads the envelope's stored `spent` / `committed` columns, which
   only a meter reading writes: the ceiling and admission read the jobs' own rows.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.swarm_world import pbs_world, swarm_job
from tests.test_batch_phase2a import _submit, pbs, world  # noqa: F401 - `pbs`, `world`: the fixtures
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger
from tests.test_swarm_phase3 import _as, _open
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks

# the pilot's three swarm jobs of Dec 2-5, still in `qstat -x`, named for swarms of another ledger
HISTORY = ("hpcb-swm-2f9c5936fb96", "hpcb-swm-5770328e3dc2", "hpcb-swm-345dc8cda488")


def _history(w, *, days: float = 4.0) -> list[str]:
    """Three ended jobs of the user's, days before anything of this test opens: FAILED, 2 nodes, 10 minutes each."""
    now = time.time()
    out = []
    for k, name in enumerate(HISTORY):
        start = now - (days + k) * 86400
        out.append(w.sched.add_job(name=name, state="FAILED", nodes=2, queue="capacity", timelimit_min=20,
                                   start_time=start, end_time=start + 600))
    return out


def _decoy(w) -> str:
    """The user's own job, held: queued before the swarm opens, so its baseline excludes it."""
    return w.sched.add_job(name="hpcb-decoy", state="PENDING", held=True, nodes=1, queue="capacity", timelimit_min=5)


def _swarm_job_runs(w) -> None:
    """The swarm's own job starts, as job 1's had when the pilot's one reading of its envelope was taken (08:46): a
    running job is what shows a PBS read's time zone (review round 3), so that reading cuts the history."""
    w.sched.set(str(swarm_job(w)["id"]), state="RUNNING", start_time=w.clock.t)


def _swarm_envelope(sid: str) -> dict:
    led = _ledger()
    try:
        e = led.envelope(led.swarm(sid)["envelope_id"])
        assert e is not None
        return e
    finally:
        led.close()


async def _stop_ask(w):
    """The pilot's G7: a stop_endpoint while the swarm's job is live asks first, and its read of what bills meters every
    envelope here with a live job — the swarm's included (the one reading job 1's envelope ever had, 08:46:24)."""
    st = await _as(w.app, COORD, "stop_endpoint")
    assert st.status == "needs_confirmation" and st.swarms, st
    return st


# ---- A. a job that ended before the envelope opened charges it nothing --------------------------------------------------

@pytest.mark.slow
async def test_a_swarms_envelope_is_not_charged_for_the_users_pbs_history(tmp_path, monkeypatch):
    """Red on aa1782e: the three FAILED jobs of days before were counted as unledgered, with their charge."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _history(w)
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    _swarm_job_runs(w)
    await _stop_ask(w)
    e = _swarm_envelope(sid)
    assert e["metered_at"], e                                                  # the ask did read the meter
    assert json.loads(e["unledgered"]) == [], e["unledgered"]
    assert float(e["unledgered_hold"]) == 0.0, e
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.envelope.spent == pytest.approx(0.0) and st.envelope.remaining >= 0, st.envelope


async def test_a_jobs_proposal_on_pbs_counts_none_of_the_users_history(pbs):  # noqa: F811
    """Red on aa1782e: the proposal's cap held a job that had ended two days before (4 billing units), besides the job.
    (Review round 2: a PBS read cuts only where it shows its time zone — here a job of the user's runs and does; with
    nothing to show it, the history is held: tests/test_envelope_sweep_20261208_r2.py.)"""
    now = time.time()
    old = pbs.sched.add_job(name="old", state="COMPLETED", nodes=1, queue="workq", timelimit_min=60,
                            start_time=now - 2 * 86400 - 3600, end_time=now - 2 * 86400)
    running = pbs.sched.add_job(name="running", state="RUNNING", nodes=1, queue="workq", timelimit_min=60,
                                start_time=now - 1800)
    out = await _submit(pbs.app, command="sleep 60", partition="workq")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_needed", out
    assert running in (out.notice or "") and old not in (out.notice or ""), out.notice
    assert out.envelope.cap == pytest.approx(out.terms.worst_case + 4.2 + 0.07, abs=0.011), (out.envelope, out.terms)


async def test_on_slurm_a_later_envelope_is_not_charged_for_a_job_that_ended_before_it_opened(world):  # noqa: F811
    """Slurm's sacct window starts at the EARLIEST envelope a reading covers. Red on aa1782e: a job of the user's that
    ended between two envelopes' opens was counted in the later one too."""
    from hpc_bridge import batch, jobs
    from hpc_bridge.ledger import Ledger

    led = Ledger.open()
    now = time.time()
    for eid, opened in (("env-0000000000a1", now - 3 * 3600), ("env-0000000000a2", now)):
        led.add_envelope(eid, facility="fakehpc", account=None, unit="billing units", cap=20.0, deadline=now + 3600,
                         approved_by="s", owner=batch.owner_of(world.app), now=opened)
    theirs = world.sched.add_job(name="theirs", state="COMPLETED", elapsed=3600, billing=4, timelimit_min=60,
                                 end_time=now - 3600)
    t = await jobs.tick(world.app, envelope_ids=["env-0000000000a1", "env-0000000000a2"])
    assert t.ok, t.error
    first, later = (json.loads((led.envelope(x) or {})["unledgered"]) for x in ("env-0000000000a1", "env-0000000000a2"))
    assert [u["native_id"] for u in first] == [theirs], first                  # it ran while the first was open
    assert later == [], later                                                  # it ended before the later opened


def test_the_window_counts_whole_what_may_have_run_since_the_open():
    """The rule, on one PBS reading. Red on aa1782e (no window: `since` did not exist)."""
    from hpc_bridge import meter

    opened = 1_800_000_000.0

    def at(x: float) -> str:
        return time.strftime(meter.PBS_TIME, time.gmtime(x))

    def ended(stime: float, obittime: float | None, used: str) -> dict:
        j = {"Job_Name": "theirs", "job_state": "F", "queue": "debug", "Exit_status": 0, "stime": at(stime),
             "Resource_List": {"walltime": "03:00:00", "nodect": 1}, "resources_used": {"walltime": used}}
        if obittime is not None:
            j["obittime"] = at(obittime)
        return j

    jobs_ = {
        "1.pbs": ended(opened - 7200, opened - 3600, "01:00:00"),               # ended an hour before the open
        "2.pbs": {"Job_Name": "across", "job_state": "R", "queue": "debug", "stime": at(opened - 3600),
                  "Resource_List": {"walltime": "03:00:00", "nodect": 1},
                  "resources_used": {"walltime": "01:00:00"}},                  # started an hour before, runs on
        "3.pbs": ended(opened - 1800, opened + 600, "00:40:00"),                # ended after the open
        "4.pbs": ended(opened - 7200, None, "00:10:00"),                        # its end not read: counted
        "5.pbs": ended(opened - 3600, opened - 60, "00:59:00"),                 # inside the clocks' margin: counted
    }
    out = (f"{meter.QSTAT_MARK}\n" + json.dumps({"timestamp": int(opened + 3600), "Jobs": jobs_})
           + "\nHPCB_QSTAT_RC=0\n")
    rows = {u["native_id"]: u for u in meter.unledgered(
        meter.parse_pbs(out), set(), set(), horizon_s=3600.0, since=opened - meter.WINDOW_MARGIN_S,
        rate_of=lambda r: (1.0, "node-hours"))}
    assert sorted(rows) == ["2", "3", "4", "5"], rows
    # across the open: whole — the hour before the open is charged, and the two hours left (and the 3 min a facility
    # may bill past the walltime) are committed
    assert rows["2"]["charged"] == pytest.approx(1.0) and rows["2"]["committed"] == pytest.approx(2.05), rows["2"]


# ---- B. excluded and known ids meet the scheduler's by their base ids ----------------------------------------------------

@pytest.mark.slow
async def test_a_job_the_swarms_baseline_excluded_by_its_full_pbs_id_is_not_counted(tmp_path, monkeypatch):
    """Red on aa1782e: the held decoy, excluded as `<id>.pbsserver`, was counted by its row `<id>` (its whole walltime
    committed)."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    decoy = _decoy(w)
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    e = _swarm_envelope(sid)
    assert json.loads(e["excluded"]) == [f"{decoy}.pbsserver"], e["excluded"]  # the baseline, at the open, as printed
    await _stop_ask(w)
    e = _swarm_envelope(sid)
    assert json.loads(e["unledgered"]) == [] and float(e["unledgered_hold"]) == 0.0, e["unledgered"]


@pytest.mark.slow
async def test_the_pilots_swarm_envelope_reads_the_same_with_or_without_a_meter_reading(tmp_path, monkeypatch):
    """The pilot's inconsistency (bug D): job 1's envelope, read once by a stop's ask, showed the history and the decoy;
    job 2's, never read, showed neither. With A and B fixed a reading changes nothing here. Red on aa1782e."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _history(w)
    _decoy(w)
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    _swarm_job_runs(w)
    before = (await _as(w.app, COORD, "status", id=sid)).envelope
    await _stop_ask(w)
    after = (await _as(w.app, COORD, "status", id=sid)).envelope
    assert (after.spent, after.committed, after.remaining, after.unledgered) == (
        before.spent, before.committed, before.remaining, before.unledgered), (before, after)


@pytest.mark.slow
async def test_exclude_jobs_takes_a_pbs_job_by_its_full_id(pbs):  # noqa: F811
    """Red on aa1782e: the user's yes excluded `<id>.pbsserver`, and the envelope still counted the job by `<id>`."""
    theirs = pbs.sched.add_job(name="theirs", state="PENDING", held=True, nodes=1, queue="workq", timelimit_min=60)
    ask = await _submit(pbs.app, command="sleep 60", partition="workq")
    assert ask.reason == "envelope_needed" and theirs in (ask.notice or ""), ask.notice
    yes = await _submit(pbs.app, command="sleep 60", partition="workq", confirm_spend=True,
                        exclude_jobs=[f"{theirs}.pbsserver"])
    assert yes.phase in ("queued", "running"), yes
    assert [u.native_id for u in yes.envelope.unledgered] == [], yes.envelope.unledgered
    assert yes.envelope.committed == pytest.approx(yes.job.worst_case), yes.envelope          # the job alone


async def test_a_hand_submits_job_excluded_by_another_spelling_of_its_id_is_not_adopted(pbs):  # noqa: F811
    """qselect prints the long id; the user excluded the short one. Red on aa1782e: it was still read as the command's."""
    from hpc_bridge import jobs

    raw = ("HPCB_BEFORE_OK\nHPCB_AFTER_OK\nHPCB_CMD_ENDED\nHPCB_NEW_BEGIN\n4242.pbs-0001.example.org\n"
           "HPCB_NEW_END\nHPCB_REQ_END\n")
    res = await jobs._adopt_from(pbs.app, {"token": "t0", "envelope_id": "env-0000000000c1", "created_at": time.time()},
                                 {"id": "env-0000000000c1"}, raw, jobs.HandResult(), final=True, adopt=False,
                                 known=set(), excluded={"4242.pbs-0001"})
    assert res.pending == [], res


@pytest.mark.slow
async def test_a_pbs_hand_submit_past_one_read_is_adopted_by_the_next(pbs, monkeypatch):  # noqa: F811
    """"What one call cannot read (READ_BATCH) the next call adopts": on PBS the login node's filter compared the
    ledger's base ids with qselect's full ones, so the next call read the same jobs again and never the rest. Red on
    aa1782e."""
    from hpc_bridge import jobs, server

    monkeypatch.setattr(jobs, "READ_BATCH", 2)
    first = await _submit(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 40})
    first = await _submit(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 40}, confirm_spend=True)
    assert first.phase in ("queued", "running"), first
    script = pbs.tmp / "home" / "hand.pbs"
    script.write_text("#!/bin/bash\n#PBS -l select=1:ncpus=4\n#PBS -l walltime=01:00:00\nsleep 300\n")
    out = await server._run_shell(pbs.app, f"qsub {script}; qsub {script}; qsub {script}", shape="login",
                                  agent_call=True, confirm_spend=True)
    assert len(out.jobs) == 2, out                                             # one read: two of the three
    await server._status(pbs.app, first.envelope.envelope_id)                  # the next call reads the rest
    led = _ledger()
    try:
        adopted = sorted(j["native_id"] for j in led.jobs() if j.get("source") == "adopt")
    finally:
        led.close()
    hand = sorted(f"{j['id']}.pbsserver" for j in pbs.sched.submitted() if j["id"] != first.job.native_id.split(".")[0])
    assert adopted == hand and len(hand) == 3, (adopted, hand)


# ---- C. no decision reads the stored spent / committed (characterization: green on aa1782e) -----------------------------

def test_the_ceiling_and_admission_read_the_jobs_own_rows_never_the_stored_columns(tmp_path):
    """Stage B's envelope stored spent 0 / committed 0 while its job had charged 0.1883: the stored columns are only
    a meter reading's. The ceiling and admission read each job's own row (its last reading, from any reader), so they
    count what the job charged."""
    from hpc_bridge.ledger import EnvelopeExhausted, Ledger, Owner

    led = Ledger.open()
    owner = Owner.here()
    led.add_envelope("env-0000000000d1", facility="f", account="a", unit="node-hours", cap=1.0,
                     deadline=time.time() + 3600, approved_by="swm-000000000001", owner=owner)
    led.reserve_job("env-0000000000d1", "job-0000000000d1", session="swm-000000000001", worst_case=1.0,
                    state="running", native_id="77.pbs", ignore_owner=True)
    led.update_job("job-0000000000d1", charged=1.5, committed=0.5, meter_source="qstat")   # the swarm's own look
    e = led.envelope("env-0000000000d1")
    assert e is not None and float(e["spent"]) == 0.0 and float(e["committed"]) == 0.0, e    # no meter reading
    assert led.ceiling_share(e) == pytest.approx(2.0)                                       # what it holds, live
    with pytest.raises(EnvelopeExhausted):
        led.reserve_job("env-0000000000d1", "job-0000000000d2", session="swm-000000000001", worst_case=0.1,
                        state="reserved")
