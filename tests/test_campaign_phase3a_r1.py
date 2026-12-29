"""Batch phase 3a, fix round 1 (the review of ce4daab): each test is red on ce4daab and green with its fix.

1. cancel("env-…") acts on the envelope's campaigns and never says nothing can bill while a pool can; admission
   refuses while the envelope is not open.
2. A yes after what is held grew is proposed again (never opened at a cap no answer showed).
3. A call cannot raise the envelope's max_concurrent_blocks without a yes; the reservation checks it in its own
   transaction.
4. The worst case bounds a pool whose busy blocks drain and restart, each charged a queue's minimum (a simulation of
   block cycling, not the formula restated); on PBS (no --deadline) one more block after the deadline.
6. A campaign is resumed only on its own endpoint: bound elsewhere, refused by name, nothing sent anywhere.
7. Task ids the SDK sets late are recorded; after a restart a resume reconciles the dead server's chunks (by id, and by
   the task group for one whose id was never recorded) and admits again; a drain can reach `down`.
9. A yes with no proposal before it asks (phase 2a's rule).
Nits: a resume never takes a live session's envelope; a duplicate result holds its slot (submit_unknown); at_deadline
"abort" acts from the background loop.

`world` is a personal route, `mep` a facility's own endpoint (tests/test_campaign_phase3a.py says which is for what).
"""
from __future__ import annotations

import asyncio
import json
import math
import random
import shutil
import time
import uuid

import pytest

from tests.fakes import MEP_UUID
from tests.support.facility_pool import _BlockRunner, _new_app, _pool_runners, _rows, _sent, facility_world
from tests.support.facility_pool import _opened as mep_opened
from tests.support.runners import _PendingFuture, _Res
from tests.test_campaign_phase3a import POOL, _blocks_asked, _open, _opened, _world

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]


@pytest.fixture
def world(tmp_path):
    return _world(tmp_path)


@pytest.fixture
def mep(tmp_path):
    return facility_world(tmp_path)


# ---- 1. an envelope's cancel reaches its campaigns -------------------------------------------------------------------

@pytest.mark.slow
async def test_an_envelope_abort_aborts_its_campaigns_and_never_says_nothing_can_bill(world):
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 10)
    job, = await _blocks_asked(world)
    world.sched.set(job, state="RUNNING", reason="None")
    world.sched.knob(cancel_lag=50)
    res = await server._cancel(world.app, c.envelope_id, "abort")
    assert res.status == "draining" and c.campaign_id in (res.notice or ""), res
    assert "Nothing of it can bill now" not in (res.notice or "")
    st = await server._status(world.app, c.campaign_id)
    assert st.campaign.state in ("aborting", "closed"), st
    more = await _rows(world.app, c.campaign_id, 4)
    assert more.phase in ("refused", "needs_confirmation") and list(world.sched.jobs()) == [job], more
    assert world.sched.calls("scancel"), "the block's job was never ended"


async def test_an_envelope_drain_pauses_its_campaigns(mep):
    from hpc_bridge import server

    c = (await mep_opened(mep.app)).campaign
    await _rows(mep.app, c.campaign_id, 10)
    res = await server._cancel(mep.app, c.envelope_id, "drain")
    assert res.status == "draining" and c.campaign_id in (res.notice or ""), res
    st = await server._status(mep.app, c.campaign_id)
    assert st.campaign.state == "paused", st


@pytest.mark.slow
async def test_admission_refuses_while_the_envelope_is_not_open(mep):
    from hpc_bridge import server

    c = (await mep_opened(mep.app)).campaign
    b = await _rows(mep.app, c.campaign_id, 10)
    mep.app.ledger.update_envelope(c.envelope_id, state="draining")
    runner = _pool_runners(mep, c.token)[0]
    runner.run_queued(mep)
    sent = _sent(mep)
    await server._status(mep.app, b.batch_id)
    assert _sent(mep) == sent


# ---- 2 and 9. a yes opens only at a figure an answer showed -----------------------------------------------------------

async def test_a_yes_after_what_is_held_grew_is_proposed_again(world, monkeypatch):
    from hpc_bridge import governance

    held: list[dict] = []

    async def fake_held(app, accts, exclude, horizon, wait_s=0):
        return True, list(held), ""

    monkeypatch.setattr(governance, "_held_now", fake_held)
    ask = await _open(world.app)
    held.append({"native_id": "999", "name": "x", "state": "RUNNING", "charged": 0.0, "committed": 150.0})
    yes = await _open(world.app, confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.campaign is None, yes
    assert yes.envelope.cap > ask.envelope.cap and "held" in (yes.notice or "").lower(), yes
    assert world.app.ledger.campaigns() == []
    again = await _open(world.app, confirm_spend=True)
    assert again.phase == "open" and again.envelope.cap == pytest.approx(yes.envelope.cap), again


async def test_a_yes_with_no_proposal_before_it_asks(world):
    yes = await _open(world.app, confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_needed" and yes.campaign is None, yes
    assert world.app.ledger.campaigns() == [] and world.app.ledger.envelopes() == []
    again = await _open(world.app, confirm_spend=True)
    assert again.phase == "open", again


# ---- 3. max_concurrent_blocks is the envelope's ----------------------------------------------------------------------

async def test_a_call_cannot_raise_max_concurrent_blocks_without_a_yes(world):
    a = await _opened(world.app, envelope={"deadline_hours": 24, "cap": 1000, "max_concurrent_blocks": 2})
    out = await _open(world.app, {**POOL, "max_blocks": 2}, envelope={"deadline_hours": 24, "max_concurrent_blocks": 64})
    assert out.phase == "needs_confirmation" and out.reason == "envelope_limit", out
    assert [x["max_blocks"] for x in world.app.ledger.campaigns(envelope_id=a.campaign.envelope_id)] == [2]


def test_the_reservation_checks_max_concurrent_blocks_in_its_transaction(tmp_path):
    from hpc_bridge.ledger import EnvelopeLimit, Ledger, Owner

    led = Ledger.open(tmp_path / "state")
    own = Owner("h", 1)
    led.add_envelope("env-000000000001", facility="f", account=None, unit="u", cap=1000.0,
                     deadline=time.time() + 3600, approved_by="s", owner=own, max_concurrent_blocks=3)
    led.reserve_job("env-000000000001", "job-000000000001", session="s", worst_case=10.0, source="campaign", blocks=2)
    with pytest.raises(EnvelopeLimit, match="max_concurrent_blocks"):
        led.reserve_job("env-000000000001", "job-000000000002", session="s", worst_case=10.0, source="campaign",
                        blocks=2)
    led.reserve_job("env-000000000001", "job-000000000003", session="s", worst_case=10.0, source="campaign", blocks=1)


# ---- 4. the worst case against a simulation of block cycling ------------------------------------------------------------

def _simulated(lives_s: list[float], *, horizon_s: float, min_charge_h: float, rate: float, extra: int) -> float:
    """One slot of the pool: blocks back to back, each living the next life of `lives_s` (cycled), each billed
    max(its life + the 3 min a facility may bill past its end, the minimum charge); every block that starts before the
    horizon counts (the last one runs past it), and `extra` more after it (on PBS, which has no --deadline, one can
    start after it for rows already out)."""
    allow_h = 3 / 60   # the charge allowance (resources.CHARGE_ALLOWANCE_S)
    t, total, k = 0.0, 0.0, 0
    while t < horizon_s:
        life = lives_s[k % len(lives_s)]
        total += rate * max(life / 3600 + allow_h, min_charge_h)
        t += life
        k += 1
    for j in range(extra):
        total += rate * max(lives_s[(k + j) % len(lives_s)] / 3600 + allow_h, min_charge_h)
    return total


@pytest.mark.parametrize("wall,tw,idle,mc,sched", [
    (7200, 3000, 7200, 2.0, "slurm"),      # the review's case: drain 4005 s, each block billed 2 h
    (7200, 300, 7200, 2.0, "slurm"),
    (3600, 300, 7200, 2.0, "pbs"),
    (14400, 600, 600, 0.5, "slurm"),
    (3600, 300, 120, 0.0, "slurm"),
    (3600, 300, 120, 0.0, "pbs"),
])
def test_the_worst_case_bounds_a_simulated_block_cycle(wall, tw, idle, mc, sched):
    from hpc_bridge import pool_terms, row_engine

    day = 24 * 3600.0
    d = pool_terms.drain_period_s(wall, tw)
    shortest = min(idle, d)
    bound = pool_terms.worst_case(max_blocks=1, rate=4.0, walltime_s=wall, idle_s=idle, min_charge_h=mc or None,
                            horizon_s=day, drain_s=d, scheduler=sched)
    rng = random.Random(7)
    extra = 1 if sched == "pbs" else 0
    cases = [[shortest], [wall], [shortest, wall], [d + row_engine.chunk_bound_s(tw)]]
    cases += [[rng.uniform(shortest, wall) for _ in range(9)] for _ in range(20)]
    worst = max(_simulated(lives, horizon_s=day, min_charge_h=mc, rate=4.0, extra=extra) for lives in cases)
    assert bound >= worst - 1e-6, (bound, worst)
    if (wall, tw, mc) == (7200, 3000, 2.0):
        # the review's case: blocks of at least 4005 s, each billed the 2 h minimum at 4 an hour — 22 start before the
        # deadline (176); the bound is 24 h × 2 ÷ (4005 s) + one block of 2 h: 180.58 (the 2026-12 merge: one formula,
        # the handoff's own; this floor was 181, set above that count by hand) — the last block 2.05 h since the charge
        # allowance (its 2 h walltime and the 3 min a facility may bill past it, over the minimum)
        assert bound >= 4 * 2 * 22 and bound == pytest.approx(4 * (24 * 2 / (4005 / 3600) + 2.05))


async def test_the_terms_count_the_drain_cycle(tmp_path):
    w = _world(tmp_path)
    out = await _open(w.app, {**POOL, "partition": "preempt", "walltime": "02:00:00", "task_walltime_s": 3000})
    assert out.phase == "needs_confirmation", out
    from hpc_bridge import work_queue

    d = out.terms.drain_period_s
    lives = [min(max(out.terms.max_idletime_s, out.terms.min_life_s), d)]
    # Slurm: every block that starts before the deadline counts (the last straddles it), none after — as the
    # simulation above (extra 0 on Slurm). This had passed extra=1, one block past the model, which the 2026-12 merge's
    # one formula (the handoff's own) no longer adds.
    sim = 2 * _simulated(lives, horizon_s=24 * 3600, min_charge_h=2.0, rate=4.0, extra=0)
    assert out.terms.worst_case >= sim, (out.terms.worst_case, sim)
    _ = work_queue


# ---- 6. a resume runs only on the campaign's own endpoint ------------------------------------------------------------------

async def test_a_resume_bound_to_another_endpoint_is_refused_and_sends_nothing(mep):
    from hpc_bridge import server

    c = (await mep_opened(mep.app)).campaign
    b = await _rows(mep.app, c.campaign_id, 30)
    await server._cancel(mep.app, c.campaign_id, "drain")
    for r in _pool_runners(mep, c.token):
        r.run_queued(mep)
    await server._status(mep.app, b.batch_id)
    w2 = _new_app(mep)
    w2.app.state.endpoint_id = "11111111-2222-4333-8444-555555555555"
    n0, sent = len(mep.compute), _sent(mep)
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "refused" and MEP_UUID in (yes.notice or ""), yes
    assert all(r.endpoint_id == MEP_UUID for r in mep.compute[n0:]) and _sent(mep) == sent


def test_the_pools_runner_is_built_for_its_own_endpoint(mep):
    from hpc_bridge import mep_pool

    camp = {"id": "camp-000000000001", "endpoint_id": MEP_UUID, "uec": json.dumps({"hpcb_pool": 5}),
            "task_walltime_s": 60.0, "uec_hash": "x"}
    mep.app.state.endpoint_id = "11111111-2222-4333-8444-555555555555"
    r = mep_pool.runner_for(mep.app, camp)
    assert r.endpoint_id == MEP_UUID


# ---- 7. late task ids, and the restart's reconciliation ------------------------------------------------------------------

class _LateRunner(_BlockRunner):
    """As the SDK's Executor: a submit's task id is set later, by its submitter thread (`flush`); the service keeps every
    result for REST (`rest`) and lists every task in the runner's task group."""

    def submit(self, command):
        fut = _PendingFuture()
        fut.task_id = None
        self.commands.append(command)
        self.futures.append(fut)
        return fut

    def flush(self):
        for fut in self.futures:
            if fut.task_id is None:
                fut.task_id = str(uuid.uuid4())
                self.group_tasks.append(fut.task_id)

    def run_queued(self, w, **kw):
        self.flush()
        n = super().run_queued(w, **kw)
        for fut in self.futures:
            if fut.done() and fut.task_id:
                _SERVICE[fut.task_id] = fut.result()
        return n

    def task_client(self):
        """The web service as any client sees it: every runner's tasks by id, every task group by its id."""
        from types import SimpleNamespace

        from tests.test_batch_phase1 import _GROUPS

        def batch(ids):
            return {"results": {i: {"task_id": i, "status": "success", "result": _SERVICE[i]} for i in ids
                                if i in _SERVICE}}

        def group(tg):
            tasks = self.group_tasks if str(tg) == str(self.task_group_id) else _GROUPS.get(str(tg), [])
            return {"taskgroup_id": str(tg), "tasks": [{"id": t} for t in tasks]}

        v2 = SimpleNamespace(get_task_group=group, get_task_batch=batch)
        return SimpleNamespace(_compute_web_client=SimpleNamespace(v2=v2), get_task=lambda tid: {"pending": True},
                               fx_serializer=SimpleNamespace(deserialize=lambda r: r))


_SERVICE: dict[str, object] = {}   # every result the service holds, by task id (shared by every client)


def _late(w):
    def factory(eid, user_endpoint_config=None, **_kw):
        r = _LateRunner()
        r.endpoint_id, r.user_endpoint_config = eid, dict(user_endpoint_config or {})
        w.compute.append(r)
        return r

    w.app.runner_factory = factory
    return w


async def test_task_ids_set_late_are_recorded(mep):
    from hpc_bridge import server

    _late(mep)
    c = (await mep_opened(mep.app)).campaign
    b = await _rows(mep.app, c.campaign_id, 10)
    led = mep.app.ledger
    assert all(not t.get("task_id") for t in led.campaign_holding(c.campaign_id))
    _pool_runners(mep, c.token)[0].flush()
    await server._status(mep.app, b.batch_id)
    assert all(t.get("task_id") for t in led.campaign_holding(c.campaign_id))


async def test_a_resume_after_a_restart_reconciles_the_dead_servers_chunks_and_admits(mep):
    from hpc_bridge import server

    _late(mep)
    c = (await mep_opened(mep.app)).campaign
    b = await _rows(mep.app, c.campaign_id, 10)
    first = _pool_runners(mep, c.token)[0]
    first.flush()
    await server._status(mep.app, b.batch_id)                  # the ids are on the record
    first.run_queued(mep)                                       # the chunks ran; the server died before collecting
    w2 = _late(_new_app(mep))
    sent = _sent(mep)
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes
    st = await server._status(w2.app, b.batch_id)
    assert st.counts.done == 2 and _sent(mep) > sent, st


async def test_a_dead_servers_chunk_whose_id_was_never_recorded_is_found_in_its_task_group(mep):
    from hpc_bridge import server

    _late(mep)
    c = (await mep_opened(mep.app)).campaign
    b = await _rows(mep.app, c.campaign_id, 10)
    first = _pool_runners(mep, c.token)[0]
    first.run_queued(mep)          # ids set and the chunks ran, but no pass of the first server saw the ids
    w2 = _late(_new_app(mep))
    sent = _sent(mep)
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes
    st = await server._status(w2.app, b.batch_id)
    assert st.counts.done == 2 and _sent(mep) > sent, st


async def test_a_drain_after_a_restart_collects_and_closes_at_the_deadline(mep, monkeypatch):
    """Nothing can read a facility endpoint's blocks: it is drained, with nothing out, until its deadline."""
    from hpc_bridge import server

    _late(mep)
    c = (await mep_opened(mep.app)).campaign
    await _rows(mep.app, c.campaign_id, 2)
    first = _pool_runners(mep, c.token)[0]
    first.flush()
    await server._status(mep.app, c.campaign_id)
    first.run_queued(mep)
    w2 = _late(_new_app(mep))
    await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    d = await server._cancel(w2.app, c.campaign_id, "drain")
    assert d.status == "draining" and d.in_flight == 0, d
    assert w2.app.ledger.campaign_counts(c.campaign_id).get("done") == 2
    _later(monkeypatch, 25 * 3600)
    st = await server._status(w2.app, c.campaign_id)
    assert st.phase == st.campaign.state == "closed", st


def _later(monkeypatch, seconds: float) -> None:
    from hpc_bridge import pool_terms, work_queue

    real = time.time
    for clock in (work_queue, pool_terms):   # the queue's own, and what the pools' backends read
        monkeypatch.setattr(clock, "_now", lambda: real() + seconds)


# ---- nits -----------------------------------------------------------------------------------------------------------

async def test_a_resume_never_takes_a_live_sessions_envelope(world):
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    await server._cancel(world.app, c.campaign_id, "drain")
    w2 = _new_app(world)
    w2.app.ledger.pid_alive = lambda pid: True          # the first server still runs
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "refused", yes
    assert w2.app.ledger.envelope(c.envelope_id)["approved_by"] == world.app.session_token


async def test_a_duplicate_result_holds_its_slot_as_submit_unknown(mep):
    from hpc_bridge import server

    c = (await mep_opened(mep.app)).campaign
    b = await _rows(mep.app, c.campaign_id, 10)
    runner = _pool_runners(mep, c.token)[0]
    t = mep.app.ledger.campaign_holding(c.campaign_id)[0]
    rep = {"index": t["idx"], "attempt": t["attempt"], "rc": 0, "duplicate": True}
    runner.futures[0].finish(_Res(0, f"HPCB_CHUNK {t['chunk']}\nHPCB_RESULT {json.dumps(rep)}\n", ""))
    await server._status(mep.app, b.batch_id)
    row = mep.app.ledger.task(b.batch_id, t["idx"])
    assert row["state"] == "submit_unknown", row


async def test_at_deadline_abort_acts_from_the_background_loop(world, monkeypatch):
    from hpc_bridge import work_queue

    monkeypatch.setattr(work_queue, "TICK_S", 0.05)
    monkeypatch.setattr(work_queue, "IDLE_TICK_S", 0.05)
    world.app.batch_autoloop = True
    c = (await _opened(world.app, envelope={"deadline_hours": 24, "cap": 1000, "at_deadline": "abort"})).campaign
    _later(monkeypatch, 25 * 3600)
    for _ in range(40):
        await asyncio.sleep(0.05)
        if world.app.ledger.campaign(c.campaign_id)["state"] in ("aborting", "closed"):
            break
    assert world.app.ledger.campaign(c.campaign_id)["state"] in ("aborting", "closed")
    live = world.app.campaigns.get(c.campaign_id)
    if live is not None and live.loop is not None:
        live.loop.cancel()


_ = math
