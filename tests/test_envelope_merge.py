"""The jobs / campaign envelope merge (code review 2026-12, slice 6's "Cut / merge" table): one envelope proposal, one
offer-again, one worst-case formula, one rate rule, for Jobs mode (`submit_job`) and campaigns (`open_campaign`).

Written first against main at a83ec3c as characterization tests: what both paths answer today, side by side, so the
merge cannot drift them apart again. Where an item of the merge changes behaviour on purpose, the test says so (the
item, before → after, and why it never understates).
"""
from __future__ import annotations

import shutil
import time
from types import SimpleNamespace

import pytest

from hpc_bridge.models import PartitionShape
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import PREEMPT, SLICED, WHOLE, _app, _confirmed, _new_session, _submit

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

PLAIN = PartitionShape(name="plain", kind="whole_node", cores=4)                             # no charge weights
THIRDS = PartitionShape(name="thirds", kind="whole_node", cores=4, billing={"cpu": 0.333})   # 1.332 an hour
PLAINQ = PartitionShape(name="plainq", kind="whole_node", cores=4)                           # a PBS queue, no weights


@pytest.fixture
def world(tmp_path):
    sched = FakeSched(tmp_path / "sched", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched,
                           app=_app(tmp_path, sched, partitions=[WHOLE, SLICED, PREEMPT, PLAIN, THIRDS]))


@pytest.fixture
def camp(tmp_path):
    from tests.test_campaign_phase3a import PREEMPT as CPREEMPT
    from tests.test_campaign_phase3a import WHOLE as CWHOLE
    from tests.test_campaign_phase3a import _world

    return _world(tmp_path, partitions=(CWHOLE, CPREEMPT, PLAIN))


async def _camp(app, pool=None, **kw):
    from tests.test_campaign_phase3a import _open

    return await _open(app, pool, **kw)


def _bypass(sched, **kw):
    """A job of the user's that hpc-bridge did not start: running, an hour's limit, 4 billing units an hour."""
    return sched.add_job(**{"name": "bypass", "state": "RUNNING", "elapsed": 0, "timelimit_min": 60, "billing": 4,
                            **kw})


# ---- 1. the proposal: what is held, the need, the proposal's cap or the question again, the ceiling ------------------

async def test_jobs_first_call_proposes_the_job_alone_and_the_yes_opens_at_that_cap(world):
    out = await _submit(world.app, command="sleep 60")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_needed", out
    assert out.envelope.state == "proposed" and out.envelope.cap == pytest.approx(4.0), out.envelope
    assert "needs the user's yes" in (out.notice or ""), out.notice
    assert world.sched.calls("sbatch") == []
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert yes.phase in ("queued", "running") and yes.envelope.cap == pytest.approx(4.0), yes


async def test_campaign_first_call_proposes_the_pool_alone_and_the_yes_opens_at_that_cap(camp):
    out = await _camp(camp.app)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_needed", out
    assert out.envelope.state == "proposed" and out.envelope.cap == pytest.approx(out.terms.worst_case), out.envelope
    assert "needs the user's yes" in (out.notice or ""), out.notice
    yes = await _camp(camp.app, confirm_spend=True)
    assert yes.phase == "open" and yes.envelope.cap == pytest.approx(out.envelope.cap), yes


async def test_jobs_proposal_counts_what_is_held_and_a_minute_of_its_running(world):
    _bypass(world.sched)
    out = await _submit(world.app, command="sleep 60")
    # held 4 (its hour) + the job's 4 + a minute of the running job's billing (4 × 60 ÷ 3600), rounded up
    assert out.envelope.cap == pytest.approx(8.07), out.envelope
    assert "Already held on this facility and account" in (out.notice or ""), out.notice
    assert "exclude_jobs" in (out.notice or ""), out.notice


async def test_campaign_proposal_counts_what_is_held_and_a_minute_of_its_running(camp):
    """Merge item 2 (one proposal): BEFORE, a campaign's cap was what is held + its worst case; AFTER it also carries a
    minute of the running held jobs' billing, as a job's always did (the clock's jitter between the proposal's read and
    the yes's). Higher by 0.07 here, never lower."""
    _bypass(camp.sched)
    out = await _camp(camp.app)
    assert out.envelope.cap == pytest.approx(out.terms.worst_case + 4 + 0.07, abs=0.011), (out.envelope, out.terms)
    assert "Already held on this facility and account" in (out.notice or ""), out.notice
    assert "exclude_jobs" not in (out.notice or ""), out.notice     # open_campaign takes none


async def test_jobs_a_yes_after_what_is_held_grew_is_the_proposal_again(world):
    await _submit(world.app, command="sleep 60")
    _bypass(world.sched)
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_needed", yes
    assert "What is held changed since the proposal" in (yes.notice or ""), yes.notice
    assert world.sched.calls("sbatch") == [] and world.app.ledger.envelopes() == []


async def test_campaign_a_yes_after_what_is_held_grew_is_the_proposal_again(camp):
    await _camp(camp.app)
    _bypass(camp.sched)
    yes = await _camp(camp.app, confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_needed", yes
    assert "What is held changed since the proposal" in (yes.notice or ""), yes.notice
    assert camp.app.ledger.envelopes() == []


async def test_jobs_a_yes_with_no_proposal_before_it_is_the_proposal(world):
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_needed", yes
    assert "No proposal of this server came before this yes" in (yes.notice or ""), yes.notice


async def test_campaign_a_yes_with_no_proposal_before_it_is_the_proposal(camp):
    yes = await _camp(camp.app, confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_needed", yes
    assert "No proposal of this server came before this yes" in (yes.notice or ""), yes.notice


async def test_jobs_a_cap_that_cannot_hold_the_job_says_the_least_it_needs(world):
    out = await _submit(world.app, command="sleep 60", envelope={"cap": 1}, confirm_spend=True)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert "approve at least 4" in (out.notice or ""), out.notice


async def test_campaign_a_cap_that_cannot_hold_the_pool_says_the_least_it_needs(camp):
    out = await _camp(camp.app, envelope={"deadline_hours": 24, "cap": 1}, confirm_spend=True)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert "approve at least" in (out.notice or ""), out.notice


async def test_jobs_the_operator_ceiling_refuses_the_proposal(world, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "2")
    out = await _submit(world.app, command="sleep 60")
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert "HPC_BRIDGE_ENVELOPE_MAX" in (out.notice or ""), out.notice


async def test_campaign_the_operator_ceiling_refuses_the_proposal(camp, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "2")
    out = await _camp(camp.app)
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert "HPC_BRIDGE_ENVELOPE_MAX" in (out.notice or ""), out.notice


async def test_jobs_an_unread_yes_keeps_the_yes_and_is_never_a_new_spend_question(world):
    """E1, decided once for both paths: the yes opens the envelope at the proposal's cap, and its first admission
    waits for one reading — `busy`, the yes kept. Merge item 2: BEFORE, a job answered phase `refused` (reason
    meter_unread) here; AFTER `busy`, as for a busy login channel: nothing was refused, the same call admits later."""
    world.sched.knob(sacct_down=True)
    ask = await _submit(world.app, command="sleep 60")
    assert ask.phase == "needs_confirmation" and "could not be read just now" in (ask.notice or ""), ask.notice
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert yes.phase == "busy" and yes.reason == "meter_unread", yes
    assert "no new yes" in (yes.notice or ""), yes.notice
    assert yes.envelope is not None and yes.envelope.state == "open", yes.envelope    # the yes stands
    assert world.sched.calls("sbatch") == []
    world.sched.knob(sacct_down=False)
    again = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert again.phase in ("queued", "running"), again


async def test_campaign_an_unread_yes_keeps_the_yes_and_is_never_a_new_spend_question(camp):
    """E1 (slice 6): BEFORE, a transient unread turned a campaign's yes into the same spend question again
    (needs_confirmation, envelope_needed), and again, until a read worked. AFTER, as a job's: the yes opens the
    envelope at the proposal's cap and the campaign waits for one reading (`busy`, reason meter_unread) — nothing is
    reserved or started meanwhile, and the same call opens it once the accounting answers."""
    camp.sched.knob(sacct_down=True)
    ask = await _camp(camp.app)
    assert ask.phase == "needs_confirmation" and "could not be read just now" in (ask.notice or ""), ask.notice
    yes = await _camp(camp.app, confirm_spend=True)
    assert yes.phase == "busy" and yes.reason == "meter_unread", yes
    assert "no new yes" in (yes.notice or ""), yes.notice
    (env,) = camp.app.ledger.envelopes()
    assert env["state"] == "open" and camp.app.ledger.campaigns() == [], env           # the yes stands, nothing held
    assert camp.app.ledger.jobs(envelope_id=env["id"]) == []
    again = await _camp(camp.app, confirm_spend=True)                                  # still unread: still busy
    assert again.phase == "busy", again
    camp.sched.knob(sacct_down=False)
    opened = await _camp(camp.app)                                  # the envelope is the approval: no new yes
    assert opened.phase == "open" and opened.envelope.envelope_id == env["id"], opened


# ---- 2. the offer again: an envelope another (dead) session approved ---------------------------------------------------

async def test_jobs_a_dead_sessions_envelope_is_offered_again_and_the_yes_rebinds_it(world):
    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})
    app2 = _new_session(world)
    asked = await _submit(app2, command="sleep 61")
    assert asked.phase == "needs_confirmation" and asked.reason == "envelope_new_session", asked
    assert "approved in an earlier session" in (asked.notice or ""), asked.notice
    assert "6 of 10 billing units left" in (asked.notice or ""), asked.notice
    yes = await _submit(app2, command="sleep 61", confirm_spend=True)
    assert yes.phase in ("queued", "running") and yes.envelope.owned, yes
    assert app2.ledger.envelope(out.envelope.envelope_id)["approved_by"] == app2.session_token


async def test_campaign_a_dead_sessions_envelope_is_offered_again_and_the_yes_rebinds_it(camp):
    from tests.test_campaign_phase3a import _new_app, _opened

    first = await _opened(camp.app, envelope={"deadline_hours": 24, "cap": 1000})
    eid = first.envelope.envelope_id
    w2 = _new_app(camp)
    asked = await _camp(w2.app, envelope={"deadline_hours": 24})
    assert asked.phase == "needs_confirmation" and asked.reason == "envelope_new_session", asked
    assert "approved in an earlier session" in (asked.notice or ""), asked.notice
    assert "billing units left" in (asked.notice or ""), asked.notice
    # merge item 3 (one offer again): BEFORE, the campaign's offer read the ledger's last view and always said
    # "billing units"; AFTER it reads the meter first and says the envelope's own unit and what still bills, as a job's
    assert "what still bills" in (asked.notice or "") and "spent" in (asked.notice or ""), asked.notice
    yes = await _camp(w2.app, envelope={"deadline_hours": 24}, confirm_spend=True)
    assert yes.phase == "open" and yes.envelope.envelope_id == eid, yes
    assert w2.app.ledger.envelope(eid)["approved_by"] == w2.app.session_token


# ---- 3. the worst-case figures (the slice's cases) --------------------------------------------------------------------

def test_the_pools_worst_case_on_the_slices_cases():
    from hpc_bridge import pool

    # probe p5: 1 block of 12 h, a 2 h idle release, drain_period 60, a 2 h minimum, 24 h, 4 an hour
    p5 = pool.worst_case(max_blocks=1, rate=4.0, walltime_s=12 * 3600, idle_s=7200, min_charge_h=2.0,
                         horizon_s=24 * 3600, drain_s=60, after=1)
    assert p5 == pytest.approx(11_672.0)
    # the same with no drain_period (review round 2's example: 62 h a slot)
    nodrain = pool.worst_case(max_blocks=1, rate=4.0, walltime_s=12 * 3600, idle_s=7200, min_charge_h=2.0,
                              horizon_s=24 * 3600, after=1)
    assert nodrain == pytest.approx(248.0)


def test_the_handoffs_worst_case_on_the_slices_case(tmp_path):
    from tests.test_spend_honesty import _WIRE, _handoff_terms

    t = _handoff_terms(tmp_path, {**_WIRE, "drain_period": 60})
    assert t.worst_case == pytest.approx(11_672.0), (t.worst_case, t.basis)


# ---- 4. the rate: one rule for a job, a pool block and a handoff's block ---------------------------------------------

async def test_jobs_rate_with_no_charge_weights_is_its_cpus_on_slurm(world):
    out = await _submit(world.app, command="sleep 60", partition="plain")
    assert out.terms.rate == pytest.approx(4.0) and out.terms.unit == "billing units", out.terms


async def test_jobs_rate_on_a_pbs_queue_with_no_charge_weights_is_node_hours(tmp_path):
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    app = _app(tmp_path, sched, scheduler="pbs", partitions=[PLAINQ])
    out = await _submit(app, command="sleep 60", partition="plainq")
    assert out.terms.rate == pytest.approx(1.0) and out.terms.unit == "node-hours", out.terms


async def test_jobs_rate_is_rounded_to_two_decimals(world):
    """Today a job's rate is `charge(…, 1 h)`, rounded to 2 decimals: 1.33 for 4 cores at 0.333."""
    out = await _submit(world.app, command="sleep 60", partition="thirds")
    assert out.terms.rate == pytest.approx(1.33), out.terms


async def test_campaign_rate_with_no_charge_weights_is_its_cpus_on_slurm(camp):
    out = await _camp(camp.app, {**_pool(), "partition": "plain"})
    assert out.terms.rate == pytest.approx(4.0) and out.terms.unit == "billing units", out.terms


def test_handoff_rate_with_no_charge_weights_is_node_hours_on_slurm(tmp_path):
    """Today a handoff's block on a Slurm partition with no charge weights is stated in node-hours (1 an hour), where a
    job and a pool block on the same partition are stated in billing units (its 4 CPUs)."""
    from hpc_bridge import handoff
    from tests.test_spend_honesty import _DRAIN_TEMPLATE

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"), partitions=[PLAIN])
    wire = {"partition": "plain", "account": "a", "walltime": "01:00:00", "max_blocks": 1, "init_blocks": 0,
            "min_blocks": 0, "max_idletime": 120}
    plan = handoff.Plan(wire=wire, hb=wire, template=_DRAIN_TEMPLATE.replace("@@DRAIN@@", ""), access="mep",
                        scheduler="slurm")
    handoff._facts(plan)
    t = handoff.terms_of(app, plan, 24.0)
    assert t.unit == "node-hours" and t.rate == pytest.approx(1.0), t


def _pool():
    from tests.test_campaign_phase3a import POOL

    return dict(POOL)


# ---- 5. adoption: a hand-submitted job with no time limit ------------------------------------------------------------

async def test_a_hand_submitted_job_with_no_limit_is_dropped_on_another_facility_after_deadline_and_horizon(
        world, monkeypatch):
    from hpc_bridge import jobs, server
    from tests.test_batch_phase2a import _hand_script
    from tests.test_spend_honesty import _unlimited

    first = await _confirmed(world.app, command="sleep 60", partition="main",
                             envelope={"cap": 400, "deadline_hours": 2})
    eid = first.envelope.envelope_id
    _unlimited(monkeypatch)
    await server._run_shell(world.app, f"sbatch {_hand_script(world)}", shape="login", agent_call=True,
                            confirm_spend=True)
    row = next(j for j in world.app.ledger.jobs(envelope_id=eid) if j.get("source") == "adopt")
    real_now = jobs._now
    monkeypatch.setattr(jobs, "_now", lambda: real_now() + 2 * 3600 + float(row["walltime_s"]) + 60)
    world.app.machine = "otherhpc"
    listed = [j["native_id"] for j in await jobs.billing_jobs(world.app)]
    assert row["native_id"] not in listed, listed
    _ = time
