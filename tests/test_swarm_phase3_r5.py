"""Swarm phase 3, stage B round 5: the review of 59ce157 (vault `Planned/Agent swarms.md` §13 "Phase 3, as built"),
each written failing first against 59ce157.

1. The sweeper ends only what this ledger knows: a job named for a swarm of THIS ledger that is closed (or whose claim
   is stuck); a name no row here carries is another ledger's swarm (another machine, another state dir) — never touched.
2. Across a restart or a claimant's death: the qsub task's Globus id is recorded on the claim as soon as it exists, so
   any process can poll it (the REST path); a closed swarm's name is swept until its DEADLINE (no timer); a job that
   lands after its swarm closed is ended by its id and recorded on its job row and envelope (never left misleading).
3. A claim whose task never answers is not stuck: the sweeper adopts and ends a job of its name for a `closing` swarm
   still `submitting`, then closes it honestly; with no job by its deadline, it closes saying none appeared.
4. One unit rule: a PBS queue that states no charge weights (ALCF's) is counted in node-hours, in Jobs mode too, and
   the meter's estimate of the user's own jobs there matches.
"""
from __future__ import annotations

import base64
import re
import subprocess

import pytest

from tests.support.runners import _Res
from tests.swarm_world import BASH, new_server, pbs_world
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _clocked, _dead_claim, _scoped
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_phase3_r1 import _loop, _stop_loop, _until
from tests.test_swarm_phase3_r4 import _LateFuture

pytestmark = _phase3_marks
UUID = "6f1c2a52-9d3e-4f60-8a71-92b3c4d5e6f7"


def _qdeled(w) -> list[str]:
    return sorted(c[1].split(".")[0] for c in w.sched.calls("qdel"))


def _hold_qsub(w) -> list[_LateFuture]:
    """The world's login runner holds the swarm's qsub task (Compute's rate limit) until the test releases it."""
    real, late = w.login.submit, []

    def submit(command):
        inner = " ".join(base64.b64decode(m).decode("utf-8", "replace")
                         for m in re.findall(r"printf %s '?([A-Za-z0-9+/=]{8,})'? \| base64", command))
        if "qsub -o" not in inner:
            return real(command)
        w.login.commands.append(command)

        def run():
            p = subprocess.run([BASH, "-c", command], capture_output=True, text=True, env=w.login.env(), timeout=60)
            return _Res(p.returncode, p.stdout, p.stderr)

        fut = _LateFuture(run)
        fut.task_id = None                                                     # no Globus id yet: still client-side
        late.append(fut)
        w.login.futures.append(fut)
        return fut

    w.login.submit = submit
    return late


async def _collect_held(w, g):
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    late = _hold_qsub(w)
    first = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert first.job is None and _ledger().swarm(sid)["job_id"] == "submitting", first
    return sid, late


# ---- 1. the sweeper ends only what this ledger knows ------------------------------------------------------------------

async def test_the_sweeper_leaves_a_job_named_for_another_ledgers_swarm_alone(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w.sched.knob(lost_submit=True)
    await _as(w.app, COORD, "open_swarm", swarm_id=sid)                        # closed here: the loop sweeps
    theirs = w.sched.add_job(name="hpcb-swm-0123456789ab", state="RUNNING", nodes=2)   # another ledger's swarm
    await swarm_nodes.tick(w.app)
    assert str(theirs) not in _qdeled(w) and w.sched.job(theirs)["state"] == "RUNNING"


# ---- 2. across a restart or a claimant's death ----------------------------------------------------------------------

async def test_the_qsub_tasks_globus_id_is_recorded_on_the_claim_as_soon_as_it_exists(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid, late = await _collect_held(w, g)
    assert _ledger().swarm(sid)["submit_task"] != UUID                         # a handle of this process for now
    late[0].task_id = UUID                                                     # the SDK sends it: the service's id
    await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["submit_task"] == UUID                         # durable: any process can poll it
    assert _ledger().itask(UUID) is not None                                   # …by the REST path (poll_task)


async def test_another_process_decides_the_claim_by_polling_its_task_id(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, task_polls
    from hpc_bridge.models import ShellOutcome

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    # The world's clock from the start: the claimant's heartbeat is on it too, so STALE_S + 1 below is stale whatever
    # the real time the setup took (on the real clock, a setup over 1 s, under load, left the claim fresh).
    _clocked(w, monkeypatch)
    sid, late = await _collect_held(w, g)
    late[0].task_id = UUID
    await swarm_nodes.tick(w.app)                                              # recorded while the claimant lives
    w2 = new_server(w)                                                         # then it dies (the same clock)
    w2.clock.advance(swarm_nodes.STALE_S + 1)
    polled: list[str] = []

    async def rest(app, task_id, collect=None):                                # the service's answer for that id:
        polled.append(task_id)                                                 # the qsub ran; its output is the result
        late[0].release()
        r = late[0].result()
        return ShellOutcome(phase="complete", exit_code=r.returncode, stdout=r.stdout, block_state="warm")

    monkeypatch.setattr(task_polls, "poll_uuid", rest)
    await swarm_nodes.tick(w2.app)
    row = _ledger().swarm(sid)
    assert polled == [UUID] and row["state"] == "open" and row["job_id"] not in (None, "submitting"), (polled, row)
    assert len(w.sched.calls("qsub")) == 1 and w.sched.calls("qdel") == []


async def test_a_job_that_lands_after_a_dead_claimants_swarm_closed_is_swept_and_recorded(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    _dead_claim(sid, reached_qsub=True)                                       # died mid-send: no task id recorded
    w2 = new_server(w)
    _clocked(w2, monkeypatch)
    await swarm_nodes.tick(w2.app)                                             # its name finds nothing: closed
    assert _ledger().swarm(sid)["state"] == "closed"
    late = w.sched.add_job(name=f"hpcb-{sid}", state="PENDING", nodes=4)       # the qsub lands after all
    await swarm_nodes.tick(w2.app)
    assert _qdeled(w) == [str(late)]                                           # ended by its id
    job = next(j for j in _ledger().jobs(envelope_id=_ledger().swarm(sid)["envelope_id"]))
    assert str(job["native_id"]).split(".")[0] == str(late) and job["state"] == "cancelled", job
    env = _ledger().envelope(_ledger().swarm(sid)["envelope_id"])
    assert env["state"] == "closed" and str(late) in (env["close_reason"] or ""), env   # never "nothing billed"
    _scoped(w2.login.commands)


async def test_a_closed_swarms_name_is_swept_until_its_deadline_not_for_an_hour(tmp_path, monkeypatch):

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid = (await _ask(w, walltime="04:00:00")).swarm.swarm_id                  # deadline: 4 h after the sign-in
    assert _user_confirms(g, sid).ok
    w.sched.knob(lost_submit=True)
    await _as(w.app, COORD, "open_swarm", swarm_id=sid)                        # closed
    w.clock.advance(2 * 3600)                                                  # 2 h later, before its deadline
    late = w.sched.add_job(name=f"hpcb-{sid}", state="PENDING", nodes=4)
    _loop(w.app, monkeypatch)
    try:
        await _as(w.app, COORD, "status", id=sid)                              # any swarm call: the loop
        await _until(lambda: _qdeled(w) == [str(late)])                        # (round 6: its first look may end it)
    finally:
        await _stop_loop(w.app)


# ---- 3. a claim whose task never answers ------------------------------------------------------------------------------

async def test_a_closing_swarm_whose_claim_never_answers_has_its_job_adopted_and_ended(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid, _late = await _collect_held(w, g)                                     # its task never comes back
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")                    # the coordinator ends it meanwhile
    assert (_ledger().swarm(sid)["state"], _ledger().swarm(sid)["job_id"]) == ("closing", "submitting")
    job = w.sched.add_job(name=f"hpcb-{sid}", state="PENDING", nodes=4)        # the qsub did run (its answer lost)
    for _ in range(3):
        await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert _qdeled(w) == [str(job)] and row["state"] == "closed", row
    assert "submit outcome unknown" in row["close_reason"] and str(job) in row["close_reason"], row


async def test_a_closing_swarm_whose_claim_never_answers_and_no_job_appears_closes_at_its_deadline(tmp_path,
                                                                                                    monkeypatch):
    from hpc_bridge import live_work, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid, _late = await _collect_held(w, g)
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["state"] == "closing"                          # before its deadline: still looked for
    w.clock.advance(4 * 3600 + 60)                                             # past its deadline (2 h + 2 h for the queue)
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed" and "no job" in row["close_reason"] and live_work.seen(w.app).swarms == [], row


@pytest.mark.parametrize("state", ["closing", "open", "open, its task known"])
async def test_a_claim_nobody_can_look_for_closes_unconfirmed_once_its_job_would_be_over(tmp_path, monkeypatch, state):
    """The sign-in expired: no listing says whether a job of its name ever appeared. The clock says that it is over."""
    from hpc_bridge import swarm_nodes, task_polls

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    _dead_claim(sid, reached_qsub=True)
    w2 = new_server(w)
    _clocked(w2, monkeypatch)

    def expired(command):
        raise RuntimeError("the sign-in expired")

    async def no_answer(app, task_id, collect=None):
        raise RuntimeError("the sign-in expired")

    w2.login.submit = expired
    monkeypatch.setattr(task_polls, "poll_uuid", no_answer)
    if state == "open, its task known":
        _ledger().update_swarm(sid, submit_task=UUID)
    if state == "closing":
        await _as(w2.app, COORD, "cancel", id=sid, mode="abort")
    w2.clock.advance(4 * 3600 + 60)                                            # past its deadline (2 h + 2 h for the queue)
    await swarm_nodes.tick(w2.app)
    assert (_ledger().swarm(sid)["state"], _ledger().swarm(sid)["job_id"]) == ("closing", "submitting")
    w2.clock.advance(2 * 3600)                                                 # …and a job begun just before it is over
    await swarm_nodes.tick(w2.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed" and row["job_id"] != "submitting", row
    assert "closed unconfirmed" in row["close_reason"] and f"a job named hpcb-{sid}," in row["close_reason"], row
    job, = _ledger().jobs(envelope_id=row["envelope_id"])
    assert job["state"] == "cancelled" and _ledger().envelope(row["envelope_id"])["state"] == "closed", job


@pytest.mark.parametrize("left", ["no job", "a refused job"])
async def test_a_claim_that_left_no_job_to_end_closes_by_the_clock_too(tmp_path, monkeypatch, left):
    """Its server died before it wrote the job, or between the job's refusal and the swarm's close."""
    from hpc_bridge import swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    _dead_claim(sid, reached_qsub=left == "a refused job")
    led = _ledger()
    for j in led.jobs(envelope_id=led.swarm(sid)["envelope_id"]) if left == "a refused job" else ():
        led.update_job(j["id"], state="refused")
    led.update_swarm(sid, state="closing", close_reason="cancelled")
    for later, state in ((6 * 3600 - 60, "closing"), (120, "closed")):
        w.clock.advance(later)
        swarm_sched._end_unread(led, w.clock())
        assert led.swarm(sid)["state"] == state
    assert led.swarm(sid)["job_id"] is None


# ---- 4. one unit rule: node-hours on a PBS queue with no charge weights --------------------------------------------------

async def test_jobs_mode_counts_a_pbs_queue_with_no_charge_weights_in_node_hours(tmp_path, monkeypatch):
    from hpc_bridge.models import PartitionShape

    _fake_globus(monkeypatch)
    debug = PartitionShape(name="debug", kind="whole_node", cores=208, memory_gb=1024.0)
    w = pbs_world(tmp_path, partitions=(debug,))
    got = await _as(w.app, None, "submit_job", command="hostname", partition="debug", nodes=2, walltime="00:30:00",
                    whole_node=True, confirm_spend=False, envelope={"deadline_hours": 2})
    t = got.terms
    assert (t.unit, t.rate) == ("node-hours", 2.0), t                          # 2 nodes × 1 per node-hour
    assert abs(t.worst_case - 1.1) < 1e-6, t                                   # 2 × (0.5 h + 3 min)


def test_the_meter_estimates_a_users_own_job_there_in_node_hours():
    from hpc_bridge import meter

    out = (f"{meter.QSTAT_MARK}\n"
           '{"Jobs": {"4242.pbs": {"Job_Name": "mine", "job_state": "Q", "queue": "debug", '
           '"Resource_List": {"walltime": "01:00:00", "nodect": 3, "ncpus": 624}}}}\nHPCB_QSTAT_RC=0\n')
    view = meter.parse_pbs(out)
    rows = meter.unledgered(view, set(), set(), horizon_s=7200.0,
                            rate_of=lambda r: (r.nodes or 1.0, "node-hours") if r.partition == "debug" else
                            (r.cpus or 1.0, "billing units"))
    assert len(rows) == 1 and abs(rows[0]["committed"] - 3.15) < 1e-6, rows   # 3 nodes × 1.05 h, not 624 cores
    assert rows[0]["unit"] == "node-hours", rows
