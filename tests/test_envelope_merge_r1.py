"""The envelope merge, review round 1 (2026-12-05): each finding as a failing test first, then its fix.

1. The operator's ceiling counts what an envelope holds NOW (its jobs, read in the transaction) — never the spent /
   committed columns only a tick writes, which a hand submit's adoption leaves stale.
2. A campaign's yes while the login channel is busy, or the deadline's local-time read fails, answers `busy` with the
   yes kept — never `refused` / `invalid` naming the wrong cause; a job's script write waits for the channel too.
3. Units never mix: (a) a job hpc-bridge did not start whose queue counts another unit than the envelope is never added
   to it, nor converted — the proposal or admission is refused by name; (b) an adopted job is costed by the one rate
   rule, in the envelope's unit (a PBS queue with no weights: its nodes, node-hours), and one in another unit is not
   adopted.
Nits: a unit mismatch answers `refused` (a yes cannot fix it); the shared validators match a whole value (a trailing
newline is not one).
"""
from __future__ import annotations

import shutil
import time
from types import SimpleNamespace

import pytest

from hpc_bridge.models import PartitionShape
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import _app, _confirmed, _hand_script, _submit
from tests.test_server import _Res
from tests.test_sweep_20261102 import _internal_command_still_running

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

WEIGHTED = PartitionShape(name="workq", kind="whole_node", cores=64, billing={"cpu": 1.0})   # 64 billing units an hour
PLAINQ = PartitionShape(name="plainq", kind="whole_node", cores=64)                          # PBS, no weights: node-hours
NH_WORKQ = PartitionShape(name="workq", kind="whole_node", cores=64)                         # the same, named workq


@pytest.fixture
def world(tmp_path):
    sched = FakeSched(tmp_path / "sched", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched))


@pytest.fixture
def mixed(tmp_path):
    """A PBS site with a weighted queue (billing units) and one with no weights (node-hours)."""
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched,
                           app=_app(tmp_path, sched, scheduler="pbs", partitions=[WEIGHTED, PLAINQ]))


@pytest.fixture
def nh(tmp_path):
    """A PBS site whose queue states no weights: everything counts node-hours (ALCF's way)."""
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched, scheduler="pbs", partitions=[NH_WORKQ]))


@pytest.fixture
def camp(tmp_path):
    from tests.test_campaign_phase3a import _world

    return _world(tmp_path)


def _qsub_script(w, select: str, walltime: str = "01:00:00", queue: str | None = None):
    p = w.tmp / "home" / "hand.sh"
    p.write_text("#!/bin/bash\n" + f"#PBS -l select={select}\n#PBS -l walltime={walltime}\n"
                 + (f"#PBS -q {queue}\n" if queue else "") + "sleep 300\n")
    return p


# ---- 1. the ceiling counts what an envelope holds now ----------------------------------------------------------------

@pytest.mark.slow
async def test_the_ceiling_counts_a_hand_submits_jobs_before_any_later_tick(world, monkeypatch):
    """BEFORE: ledger.ceiling_share read the envelope row's spent / committed, written only by a tick; the hand submit's
    adoption ticks BEFORE it reserves, so an envelope of cap 10 holding 44 still counted 10 against a ceiling of 60,
    and an envelope of 20 elsewhere was admitted (64 > 60). AFTER: its holds, read from its jobs."""
    from hpc_bridge import batch, jobs, server
    from hpc_bridge.ledger import EnvelopeCeiling

    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "60")
    first = await _confirmed(world.app, command="sleep 60", partition="main", envelope={"cap": 10})
    eid = first.envelope.envelope_id
    # 10 h × 4 = 40, and 4 × the 3 min a facility may bill past the walltime: 40.2
    script = _hand_script(world, "#!/bin/bash\n#SBATCH -t 10:00:00\n#SBATCH -p main\nsleep 300\n")
    await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True, confirm_spend=True)
    held = jobs.envelope_info(world.app, world.app.ledger.envelope(eid))
    assert held.committed + held.spent == pytest.approx(44.4), held                  # 4.2 + 40.2
    assert jobs._over_ceiling(world.app, [""], "billing units", 20.0) is not None    # 44.4 + 20 > 60
    assert jobs._over_ceiling(world.app, [""], "billing units", 15.6) is None        # 44.4 + 15.6 = 60
    with pytest.raises(EnvelopeCeiling):   # the transaction's own check: the same count
        world.app.ledger.add_envelope("env-0000000000aa", facility=jobs.facility_key(world.app), account=None,
                                      unit="billing units", cap=20.0, deadline=time.time() + 3600,
                                      approved_by="another", owner=batch.owner_of(world.app), ceiling=60.0)


# ---- 2. a transient channel or read failure answers `busy`, never a refusal ------------------------------------------

@pytest.mark.slow
async def test_a_campaign_yes_while_the_login_channel_is_busy_answers_busy_and_keeps_the_yes(camp, monkeypatch):
    """BEFORE: the deadline's local-time read ran before the first reading and did not wait for the channel, so the
    yes answered refused / invalid ("could not say the deadline in its own local time"). AFTER: busy, naming the
    channel, the envelope open with the yes on it; the same call admits once the channel frees."""
    from hpc_bridge import jobs
    from tests.test_campaign_phase3a import _open

    monkeypatch.setattr(jobs, "LOGIN_BUSY_WAIT_S", 0.3, raising=False)
    ask = await _open(camp.app)
    assert ask.phase == "needs_confirmation", ask
    fut = _internal_command_still_running(camp.app)
    yes = await _open(camp.app, confirm_spend=True)
    assert yes.phase == "busy" and yes.reason == "login_channel_busy", yes
    assert "no new yes is needed" in (yes.notice or ""), yes.notice
    assert [e["state"] for e in camp.app.ledger.envelopes()] == ["open"]
    fut.finish(_Res(0, "", ""))
    again = await _open(camp.app, confirm_spend=True)
    assert again.phase == "open", again


@pytest.mark.slow
async def test_a_campaign_whose_deadline_the_login_node_did_not_say_answers_busy(camp, monkeypatch):
    """The local-time read failing with the channel free (the login node did not answer it just now) is transient
    too: busy, `deadline_unread`, the yes kept — the same call opens once it is said."""
    from hpc_bridge import jobs
    from tests.test_campaign_phase3a import _open

    real = jobs.local_time_sh
    monkeypatch.setattr(jobs, "local_time_sh", lambda t: "__dl=")
    await _open(camp.app)
    yes = await _open(camp.app, confirm_spend=True)
    assert yes.phase == "busy" and yes.reason == "deadline_unread", yes
    assert "local time" in (yes.notice or "") and "no new yes is needed" in (yes.notice or ""), yes.notice
    monkeypatch.setattr(jobs, "local_time_sh", real)
    again = await _open(camp.app, confirm_spend=True)
    assert again.phase == "open", again


@pytest.mark.slow
async def test_a_jobs_script_write_waits_for_a_busy_channel_and_answers_busy(world, monkeypatch):
    """A later job of a metered envelope: the reading may fail as busy (it has been read before, so it goes on), and
    the script's write then met the held channel — BEFORE refused ("job.sh could not be written"); AFTER busy, its
    reservation released, and the same call admits once the channel frees."""
    from hpc_bridge import jobs

    await _confirmed(world.app, command="sleep 60", envelope={"cap": 100})
    monkeypatch.setattr(jobs, "LOGIN_BUSY_WAIT_S", 0.3, raising=False)
    fut = _internal_command_still_running(world.app)
    out = await _submit(world.app, command="sleep 61")
    assert out.phase == "busy" and out.reason == "login_channel_busy", out
    assert len(world.sched.calls("sbatch")) == 1
    assert all(j["state"] != "reserved" for j in world.app.ledger.jobs()), world.app.ledger.jobs()
    fut.finish(_Res(0, "", ""))
    again = await _submit(world.app, command="sleep 61")
    assert again.phase in ("queued", "running"), again


# ---- 3a. a job hpc-bridge did not start, in another unit than the envelope --------------------------------------------

@pytest.mark.slow
async def test_a_held_job_in_another_unit_is_never_added_to_a_proposal(mixed):
    """BEFORE: a job of the user's on the node-hours queue was counted at its nodes (10 node-hours) and added to a
    proposal in billing units (64 + 10 = a cap of 74). AFTER: never added nor converted — refused by name, both units
    said; the user's exclude_jobs lets the proposal stand on the rest."""
    native = mixed.sched.add_job(name="mine", state="RUNNING", elapsed=0, timelimit_min=600, queue="plainq",
                                 partition="plainq", ncpus=64, nodes=1)
    out = await _submit(mixed.app, command="sleep 60", partition="workq")
    notice = out.notice or ""
    assert out.phase == "refused" and out.reason == "envelope_unit", out
    assert native in notice and "node-hours" in notice and "billing units" in notice, notice
    assert "exclude_jobs" in notice, notice
    assert mixed.sched.calls("qsub") == []
    out = await _submit(mixed.app, command="sleep 60", partition="workq", exclude_jobs=[native])
    assert out.phase == "needs_confirmation" and out.envelope.cap == pytest.approx(67.2), out   # 64 × 1.05 h


@pytest.mark.slow
async def test_a_job_in_another_unit_found_after_the_envelope_opened_admits_nothing(mixed):
    first = await _confirmed(mixed.app, command="sleep 60", partition="workq", envelope={"cap": 200})
    native = mixed.sched.add_job(name="mine", state="RUNNING", elapsed=0, timelimit_min=600, queue="plainq",
                                 partition="plainq", ncpus=64, nodes=1)
    out = await _submit(mixed.app, command="sleep 61", partition="workq")
    assert out.phase == "refused" and out.reason == "envelope_unit", out
    assert native in (out.notice or ""), out.notice
    assert len(mixed.sched.calls("qsub")) == 1
    held = out.envelope.committed + out.envelope.spent
    assert held == pytest.approx(first.envelope.committed + first.envelope.spent), out.envelope   # never added


# ---- 3b. adoption: the one rate rule, in the envelope's unit ----------------------------------------------------------

@pytest.mark.slow
async def test_a_hand_qsub_on_a_queue_with_no_weights_is_adopted_in_node_hours(nh):
    """BEFORE: a 1-node, 1 h hand qsub was reserved at its 64 ncpus an hour, called "billing units", in a node-hours
    envelope of cap 10 — which went exhausted. AFTER: 1 node-hour, said in node-hours."""
    from hpc_bridge import server

    first = await _confirmed(nh.app, command="sleep 60", partition="workq", envelope={"cap": 10})
    eid = first.envelope.envelope_id
    assert first.envelope.unit == "node-hours"
    out = await server._run_shell(nh.app, f"qsub {_qsub_script(nh, '1:ncpus=64')}", shape="login", agent_call=True,
                                  confirm_spend=True)
    row = next(j for j in nh.app.ledger.jobs(envelope_id=eid) if j.get("source") == "adopt")
    assert row["worst_case"] == pytest.approx(1.05) and row["rate"] == pytest.approx(1.0), row   # 1 h + 3 min
    assert "at most 1.05 node-hours" in (out.notice or "") and "billing units" not in (out.notice or ""), out.notice
    assert (nh.app.ledger.envelope(eid) or {})["state"] == "open"


@pytest.mark.slow
async def test_submit_job_adopt_on_a_queue_with_no_weights_counts_node_hours(nh):
    await _confirmed(nh.app, command="sleep 60", partition="workq", envelope={"cap": 10})
    native = nh.sched.add_job(name="mine", state="PENDING", timelimit_min=60, queue="workq", ncpus=64, nodes=2)
    ask = await _submit(nh.app, adopt=native)
    assert ask.phase == "needs_confirmation" and "at most 2.1 node-hours" in (ask.notice or ""), ask
    out = await _submit(nh.app, adopt=native, confirm_spend=True)
    assert out.phase == "queued" and out.job.worst_case == pytest.approx(2.1), out
    assert "at most 2.1 node-hours" in (out.notice or ""), out.notice


@pytest.mark.slow
async def test_a_hand_job_in_another_unit_is_not_adopted_and_admits_nothing_more(mixed):
    from hpc_bridge import server

    first = await _confirmed(mixed.app, command="sleep 60", partition="workq", envelope={"cap": 500})
    eid = first.envelope.envelope_id
    out = await server._run_shell(mixed.app, f"qsub {_qsub_script(mixed, '1:ncpus=64', queue='plainq')}",
                                  shape="login", agent_call=True, confirm_spend=True)
    notice = out.notice or ""
    assert "node-hours" in notice and "billing units" in notice and "not adopted" in notice, notice
    assert [j["source"] for j in mixed.app.ledger.jobs(envelope_id=eid)] == ["submit_job"]
    nxt = await _submit(mixed.app, command="sleep 61", partition="workq")
    assert nxt.phase == "refused" and nxt.reason == "envelope_unit", nxt


# ---- nits ------------------------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_job_in_another_unit_than_its_envelope_is_refused_not_asked(mixed):
    """A yes cannot add node-hours to billing units, so the answer is `refused` (an agent asking again would loop)."""
    await _confirmed(mixed.app, command="sleep 60", partition="workq", envelope={"cap": 500})
    out = await _submit(mixed.app, command="sleep 60", partition="plainq")
    assert out.phase == "refused" and out.reason == "envelope_unit", out
    assert "node-hours" in (out.notice or "") and "billing units" in (out.notice or ""), out.notice


@pytest.mark.parametrize("bad", ["01:00:00\n", "main\n"])
def test_the_shared_validators_match_the_whole_value(bad):
    from hpc_bridge import models, pool

    assert not models.NAME.fullmatch("main\n") and not models.WALLTIME.fullmatch("01:00:00\n")
    assert not models.NATIVE_ID.fullmatch("123\n")
    spec = {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 60, "partition": "main"}
    key = "walltime" if ":" in bad else "partition"
    with pytest.raises(pool.PoolRefusal):
        pool.parse_pool({**spec, key: bad})
