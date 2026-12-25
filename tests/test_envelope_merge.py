"""The jobs / campaign envelope merge (code review 2026-12, slice 6's "Cut / merge" table): one envelope proposal, one
offer-again, one worst-case formula, one rate rule, for Jobs mode (`submit_job`) and campaigns (`open_campaign`).

Written first against main at a83ec3c as characterization tests: what both paths answer today, side by side, so the
merge cannot drift them apart again. Where an item of the merge changes behaviour on purpose, the test says so (the
item, before → after, and why it never understates).
"""
from __future__ import annotations

import shutil
import time

import pytest

from hpc_bridge.models import PartitionShape
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import PREEMPT, SLICED, WHOLE, _app, _confirmed, _new_session, _submit

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

# the charge allowance, in hours: a facility may bill each job 3 min past its end (resources.CHARGE_ALLOWANCE_S)
_ALLOW_H = 3 / 60

PLAIN = PartitionShape(name="plain", kind="whole_node", cores=4)                             # no charge weights
THIRDS = PartitionShape(name="thirds", kind="whole_node", cores=4, billing={"cpu": 0.333})   # 1.332 an hour
PLAINQ = PartitionShape(name="plainq", kind="whole_node", cores=4)                           # a PBS queue, no weights


@pytest.fixture
def world(tmp_path):
    sched = FakeSched(tmp_path / "sched", user="u")
    return _app(tmp_path, sched, partitions=[WHOLE, SLICED, PREEMPT, PLAIN, THIRDS]).test_world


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
    # 4 an hour × (1 h + the 3 min a facility may bill past it)
    assert out.envelope.state == "proposed" and out.envelope.cap == pytest.approx(4.2), out.envelope
    assert "needs the user's yes" in (out.notice or ""), out.notice
    assert world.sched.calls("sbatch") == []
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert yes.phase in ("queued", "running") and yes.envelope.cap == pytest.approx(4.2), yes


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
    # held 4.2 (its hour and the 3 min allowance) + the job's 4.2 + a minute of the running job's billing (4 × 60 ÷
    # 3600), rounded up
    assert out.envelope.cap == pytest.approx(8.47), out.envelope
    assert "Already held on this facility and account" in (out.notice or ""), out.notice
    assert "exclude_jobs" in (out.notice or ""), out.notice


async def test_campaign_proposal_counts_what_is_held_and_a_minute_of_its_running(camp):
    """Merge item 2 (one proposal): BEFORE, a campaign's cap was what is held + its worst case; AFTER it also carries a
    minute of the running held jobs' billing, as a job's always did (the clock's jitter between the proposal's read and
    the yes's). Higher by 0.07 here, never lower."""
    _bypass(camp.sched)
    out = await _camp(camp.app)
    assert out.envelope.cap == pytest.approx(out.terms.worst_case + 4.2 + 0.07, abs=0.011), (out.envelope, out.terms)
    assert "Already held on this facility and account" in (out.notice or ""), out.notice
    assert "pass exclude_jobs" in (out.notice or ""), out.notice    # open_campaign takes it too (review round 2)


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
    assert f"cancel('{env['id']}', 'drain')" in (yes.notice or ""), yes.notice           # …and how to close it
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
    assert "5.8 of 10 billing units left" in (asked.notice or ""), asked.notice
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
    """Merge item 4 (one worst-case formula): BEFORE, pool_terms.worst_case took the tighter of round 2's two bounds — 11,672
    on probe p5, 248 (62 h a slot) without its drain_period; AFTER, the handoff's own bound, drain-aware: 11,568 (1,440
    blocks of 60 s each billed the 2 h minimum, and the one straddling the deadline its 12 h) and 144 (36 h a slot:
    blocks of at least 2 h bill their runs, 24 h of them, plus the last one's 12 h). Never below the simulated cycle
    (`test_one_worst_case_never_below_the_cycle`). With the charge allowance (3 min a facility may bill each block past
    its end, 2026-12-20): 11,568.2 (the straddling block 12.05 h) and 146.6 (a 2 h block bills at most 2.05 h: 24 h ×
    1.025, plus 12.05)."""
    from hpc_bridge import pool_terms

    # probe p5: 1 block of 12 h, a 2 h idle release, drain_period 60, a 2 h minimum, 24 h, 4 an hour
    p5 = pool_terms.worst_case(max_blocks=1, rate=4.0, walltime_s=12 * 3600, idle_s=7200, min_charge_h=2.0,
                         horizon_s=24 * 3600, drain_s=60, after=1)
    assert p5 == pytest.approx(11_568.2)
    # the same with no drain_period (review round 2's example)
    nodrain = pool_terms.worst_case(max_blocks=1, rate=4.0, walltime_s=12 * 3600, idle_s=7200, min_charge_h=2.0,
                              horizon_s=24 * 3600, after=1)
    assert nodrain == pytest.approx(146.6)


def _cycle_max(*, life_s: int, wall_s: int, step_s: int, horizon_s: int, min_charge_h: float, after: int) -> float:
    """The true worst case of ONE slot, rate 1, by search (not the formula): blocks back to back, each living any
    multiple of `step_s` between `life_s` and its walltime, each billed max(its run, the minimum); every block that
    starts before the horizon is billed, and `after` − 1 more after the last of them (PBS: one more for rows out).
    Every time is a multiple of `step_s`."""
    assert life_s % step_s == 0 and wall_s % step_s == 0 and horizon_s % step_s == 0
    lives = [k // step_s for k in range(life_s, wall_s + 1, step_s)]
    slots = horizon_s // step_s
    tail = (after - 1) * max(wall_s / 3600 + _ALLOW_H, min_charge_h)
    best = [0.0] * slots                    # best[t]: the most a slot bills from a block starting at step t
    for t in range(slots - 1, -1, -1):      # each block bills its life and the allowance past its end, or the minimum
        best[t] = max(max(n * step_s / 3600 + _ALLOW_H, min_charge_h) + (best[t + n] if t + n < slots else tail)
                      for n in lives)
    return best[0]


def _handoffs_own(*, walltime_s, idle_s, drain_s, min_charge_h, horizon_s, after) -> float:
    """The handoff's bound before PR A, `hours × max(1, minimum ÷ life) + max(walltime, minimum)` a slot, with
    drain_period counted in the life (review 2026-12 #3) and `after` blocks at the end — and, since 2026-12-20, the
    charge allowance on every block: `hours × max(life + A, minimum) ÷ life + after × max(walltime + A, minimum)`."""
    life_h = min(idle_s, drain_s or walltime_s, walltime_s) / 3600
    factor = max(life_h + _ALLOW_H, min_charge_h) / life_h
    return horizon_s / 3600 * factor + after * max(walltime_s / 3600 + _ALLOW_H, min_charge_h)


@pytest.mark.parametrize("wall,idle,drain,mc,horizon,after,step", [
    (12 * 3600, 7200, 60, 2.0, 24 * 3600, 1, 60),        # probe p5
    (12 * 3600, 7200, None, 2.0, 24 * 3600, 1, 600),     # p5 with no drain_period (review round 2's example)
    (7200, 7200, 4005, 2.0, 24 * 3600, 1, 15),           # phase 3a round 1's case: drain 4005 s
    (3600, 7200, 3405, 2.0, 24 * 3600, 2, 15),           # PBS: one more after the deadline
    (14400, 600, 13665, 0.5, 24 * 3600, 1, 300),         # an idle release under the minimum charge
    (3600, 120, 3405, 0.0, 24 * 3600, 1, 60),            # no minimum charge
    (3600, 120, 3405, 0.0, 24 * 3600, 2, 60),
    (5400, 900, 600, 3.0, 6 * 3600, 2, 60),              # a drain shorter than the idle release, a 3 h minimum
])
def test_one_worst_case_never_below_the_cycle(wall, idle, drain, mc, horizon, after, step):
    """Merge item 4: the one formula is the handoff's own bound (equal to it on every case), never below the true
    worst case of the cycle (searched, not restated), and never above round 2's bound it replaces."""
    import math

    from hpc_bridge import pool_terms

    got = pool_terms.worst_case(max_blocks=1, rate=1.0, walltime_s=wall, idle_s=idle, min_charge_h=mc or None,
                          horizon_s=horizon, drain_s=drain, after=after)
    assert got == pytest.approx(_handoffs_own(walltime_s=wall, idle_s=idle, drain_s=drain, min_charge_h=mc,
                                              horizon_s=horizon, after=after))
    life = int(min(idle, drain or wall, wall))
    truth = _cycle_max(life_s=life, wall_s=wall, step_s=step, horizon_s=horizon, min_charge_h=mc, after=after)
    assert got >= truth - 1e-9, (got, truth)
    n = math.ceil(horizon / life) + after
    # round 2's bound with each block's allowance: n × max(minimum, walltime + A), or every run, the last `after`
    # walltimes and n × (minimum + A)
    round2 = min(n * max(mc, wall / 3600 + _ALLOW_H), horizon / 3600 + after * wall / 3600 + n * (mc + _ALLOW_H))
    assert got <= round2 + 1e-9, (got, round2)


# ---- 4. the rate: one rule for a job and a pool block ----------------------------------------------------------------

async def test_jobs_rate_with_no_charge_weights_is_its_cpus_on_slurm(world):
    out = await _submit(world.app, command="sleep 60", partition="plain")
    assert out.terms.rate == pytest.approx(4.0) and out.terms.unit == "billing units", out.terms


async def test_jobs_rate_on_a_pbs_queue_with_no_charge_weights_is_node_hours(tmp_path):
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    app = _app(tmp_path, sched, scheduler="pbs", partitions=[PLAINQ])
    out = await _submit(app, command="sleep 60", partition="plainq")
    assert out.terms.rate == pytest.approx(1.0) and out.terms.unit == "node-hours", out.terms


async def test_jobs_rate_is_exact(world):
    """Merge item 5 (one rate rule, resources.rate_of): BEFORE, a job's rate was `charge(…, 1 h)`, rounded to cents
    (1.33 for 4 cores at 0.333 — 0.002 an hour under the bill); AFTER the exact rate, as the handoff's always was."""
    out = await _submit(world.app, command="sleep 60", partition="thirds")
    assert out.terms.rate == pytest.approx(1.332), out.terms


async def test_campaign_rate_with_no_charge_weights_is_its_cpus_on_slurm(camp):
    out = await _camp(camp.app, {**_pool(), "partition": "plain"})
    assert out.terms.rate == pytest.approx(4.0) and out.terms.unit == "billing units", out.terms


def test_one_rate_rule():
    """resources.rate_of: the weights (exact), else node-hours on PBS, else the CPUs held × nodes; None when none of
    these is known."""
    from hpc_bridge import resources

    whole = resources._whole(2, PLAIN, None)
    assert resources.rate_of(resources._whole(1, THIRDS, None), THIRDS, "slurm")[:2] == (pytest.approx(1.332),
                                                                                       "billing units")
    assert resources.rate_of(whole, PLAIN, "slurm")[:2] == (8.0, "billing units")
    assert resources.rate_of(whole, PLAIN, "pbs")[:2] == (2.0, "node-hours")
    assert resources.rate_of(resources._whole(1, WHOLE, None), WHOLE, "pbs")[:2] == (4.0, "billing units")
    unknown = PartitionShape(name="x", kind="whole_node")
    assert resources.rate_of(resources._whole(1, unknown, None), unknown, "slurm") is None


async def test_a_job_counted_in_another_unit_than_its_envelope_is_never_added_to_it(tmp_path):
    """Merge item 5: node-hours and billing units are not one count. BEFORE, a job on a PBS queue with no charge
    weights (node-hours: 1 an hour) was admitted into an envelope opened in billing units (a weighted queue's), where
    its 1 understated what its node bills there; AFTER it is refused by name, nothing submitted (round 1: `refused`,
    reason envelope_unit — a yes cannot fix it)."""
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    workq = PartitionShape(name="workq", kind="whole_node", cores=4, billing={"cpu": 1.0})
    app = _app(tmp_path, sched, scheduler="pbs", partitions=[workq, PLAINQ])
    first = await _confirmed(app, command="sleep 60", partition="workq", envelope={"cap": 50})
    assert first.envelope.unit == "billing units"
    out = await _submit(app, command="sleep 60", partition="plainq")
    assert out.phase == "refused" and out.reason == "envelope_unit", out
    assert "node-hours" in (out.notice or "") and "never added together" in (out.notice or ""), out.notice
    assert len(sched.calls("qsub")) == 1


def _pool():
    from tests.test_campaign_phase3a import POOL

    return dict(POOL)


# ---- 5. adoption: a hand-submitted job with no time limit ------------------------------------------------------------

async def _hand_unlimited(world, monkeypatch, at_deadline: str):
    from hpc_bridge import server
    from tests.test_batch_phase2a import _hand_script
    from tests.test_spend_honesty import _unlimited

    first = await _confirmed(world.app, command="sleep 60", partition="main",
                             envelope={"cap": 400, "deadline_hours": 2, "at_deadline": at_deadline})
    eid = first.envelope.envelope_id
    _unlimited(monkeypatch)
    out = await server._run_shell(world.app, f"sbatch {_hand_script(world)}", shape="login", agent_call=True,
                                  confirm_spend=True)
    row = next(j for j in world.app.ledger.jobs(envelope_id=eid) if j.get("source") == "adopt")
    return eid, row, out


async def test_a_hand_submitted_job_with_no_limit_stays_listed_on_another_facility(world, monkeypatch):
    """Merge item 6: BEFORE, such a job carried the envelope's deadline, and a stop bound to another facility dropped it
    from what can still bill once that deadline and its held walltime had passed — as if Slurm had enforced a deadline
    it never carried. AFTER it carries none (the truth) and stays listed until a read shows it ended."""
    from hpc_bridge import sched_channel, sched_jobs

    _eid, row, _out = await _hand_unlimited(world, monkeypatch, "drain")
    assert row["deadline"] is None and not row["unheld"], row
    real_now = sched_channel._now
    monkeypatch.setattr(sched_channel, "_now", lambda: real_now() + 2 * 3600 + float(row["walltime_s"]) + 60)
    world.app.machine = "otherhpc"
    listed = [j["native_id"] for j in await sched_jobs.billing_jobs(world.app)]
    assert row["native_id"] in listed, listed
    _ = time


async def test_under_drain_a_hand_submitted_job_with_no_limit_is_never_called_bounded(world, monkeypatch):
    """Merge item 6: with at_deadline "drain" nothing ends such a job, so no answer calls its figure "at most": the
    adoption says it is counted only to the envelope's deadline and is no bound past it, and the stop's question names
    it as having no time limit of its own. It is never cancelled by hpc-bridge (D2): the user's job runs on."""
    from hpc_bridge import governance, sched_channel, sched_jobs

    eid, row, out = await _hand_unlimited(world, monkeypatch, "drain")
    notice = out.notice or ""
    assert "no bound after it" in notice and f"at most {row['worst_case']:g}" not in notice, notice
    assert "a drain does not end it" in notice, notice
    st = sched_jobs.stop_question(world.app, await sched_jobs.billing_jobs(world.app))
    assert "no time limit of its own" in (st.notice or ""), st.notice
    real_now = sched_channel._now
    monkeypatch.setattr(sched_channel, "_now", lambda: real_now() + 2 * 3600 + 60)
    await governance.tick(world.app, envelope_ids=[eid])                  # the deadline passes: a drain ends nothing
    assert world.sched.job(row["native_id"])["state"] != "CANCELLED", world.sched.calls("scancel")


async def test_an_envelope_held_past_its_cap_counts_what_it_holds_against_the_ceiling(world, monkeypatch):
    """Merge item 6: a hand submit's jobs are reserved even past the cap (and one with no time limit bills on past a
    drain's deadline), so an envelope can hold more than its cap. BEFORE, HPC_BRIDGE_ENVELOPE_MAX summed caps alone,
    and the excess was room another session could open; AFTER an envelope counts its cap or what it holds, if more."""
    from hpc_bridge import governance

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})   # holds 4.2 (1 h + 3 min)
    eid = out.envelope.envelope_id
    world.app.ledger.reserve_job(eid, "job-0000000000ad", session="s", worst_case=25.8, source="adopt",
                                 ignore_owner=True)                       # held past its cap of 10: 30
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "35")
    assert governance._over_ceiling(world.app, [""], "billing units", 10.0) is not None   # 30 + 10 > 35 (caps alone: 20)
    assert governance._over_ceiling(world.app, [""], "billing units", 5.0) is None


async def test_a_draining_envelope_counts_what_it_holds_against_the_ceiling_never_its_dead_headroom(
        world, monkeypatch):
    """G2 (the user's decision, 2026-12-22): a draining envelope admits nothing more, so what is left of its cap is
    never spent — against HPC_BRIDGE_ENVELOPE_MAX it counts what it holds, in the proposal's check and in the
    transaction's own; an open or exhausted one still counts its cap, and a stored cap that is not a finite number
    still fails closed. Red on c6fdee72: it counted its whole cap, and refused budgets that fit."""
    from hpc_bridge import governance, ledger_session, sched_channel
    from hpc_bridge.ledger import EnvelopeCeiling

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 30})   # holds 4.2 (1 h + 3 min)
    eid, led = out.envelope.envelope_id, world.app.ledger
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "35")

    def opens(new: str, cap: float) -> str:
        return led.add_envelope(new, facility=sched_channel.facility_key(world.app), account=None, unit="billing units",
                                cap=cap, deadline=time.time() + 3600, approved_by="another",
                                owner=ledger_session.owner_of(world.app), ceiling=35.0)

    for state in ("open", "exhausted"):                                            # its cap: 30 + 10 > 35
        led.update_envelope(eid, state=state)
        assert led.ceiling_share(led.envelope(eid)) == 30.0, state
        assert governance._over_ceiling(world.app, [""], "billing units", 10.0) is not None, state
        with pytest.raises(EnvelopeCeiling):
            opens("env-0000000000a1", 10.0)
    led.update_envelope(eid, state="draining")                                     # what it holds: 4.2 + 10 <= 35
    assert led.ceiling_share(led.envelope(eid)) == pytest.approx(4.2)
    assert governance._over_ceiling(world.app, [""], "billing units", 10.0) is None
    assert governance._over_ceiling(world.app, [""], "billing units", 31.0) is not None  # 4.2 + 31 > 35: its hold counts
    with pytest.raises(EnvelopeCeiling):
        opens("env-0000000000a1", 31.0)
    led.update_envelope(eid, cap=float("inf"))
    assert led.ceiling_share(led.envelope(eid)) == float("inf")
    with pytest.raises(EnvelopeCeiling):
        opens("env-0000000000a1", 1.0)
    led.update_envelope(eid, cap=30.0)
    assert opens("env-0000000000a1", 10.0) == "env-0000000000a1"


async def test_a_hand_submit_adopted_past_the_cap_never_reopens_an_envelope_drained_meanwhile(world, monkeypatch):
    """A draining envelope never admits again, which counting it at its hold rests on (G2): one another call drained
    while the user's approved command ran stays `draining` though its adopted jobs pass its cap. Red on 566cf015: it
    was marked `exhausted`, which admits again once a job ends."""
    from hpc_bridge import server
    from hpc_bridge.ledger import Ledger
    from tests.test_batch_phase2a import _hand_script

    first = await _confirmed(world.app, command="sleep 60", partition="main", envelope={"cap": 10})
    eid, reserve = first.envelope.envelope_id, Ledger.reserve_job

    def drained_meanwhile(self, envelope_id, *a, **kw):
        self.update_envelope(envelope_id, state="draining")
        return reserve(self, envelope_id, *a, **kw)

    monkeypatch.setattr(Ledger, "reserve_job", drained_meanwhile)
    script = _hand_script(world, "#!/bin/bash\n#SBATCH -t 10:00:00\n#SBATCH -p main\nsleep 300\n")
    await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True, confirm_spend=True)
    assert world.app.ledger.envelope_held(eid) == pytest.approx(44.4)            # adopted: 4.2 + 40.2, past 10
    assert world.app.ledger.envelope(eid)["state"] == "draining"


async def test_under_abort_a_hand_submitted_job_with_no_limit_is_ended_at_the_deadline(world, monkeypatch):
    from hpc_bridge import governance, sched_channel

    eid, row, out = await _hand_unlimited(world, monkeypatch, "abort")
    assert "cancels it" in (out.notice or ""), out.notice
    real_now = sched_channel._now
    monkeypatch.setattr(sched_channel, "_now", lambda: real_now() + 2 * 3600 + 60)
    await governance.tick(world.app, envelope_ids=[eid])
    assert world.sched.job(row["native_id"])["state"] == "CANCELLED", world.sched.calls("scancel")
