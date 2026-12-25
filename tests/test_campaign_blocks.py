"""A campaign pool's blocks, each a ledger row of its own (`Ledger.reserve_block`), billed by the scheduler's own
accounting (vault `Modules/ledger.md`, `Modules/governance.md`).

The rule every step keeps: a campaign holds the larger of its worst case and what its blocks hold, never the two added.
Its reservation row holds what its blocks do not (`job_hold`), counted in the transaction that changes a block's hold.
And a block is its campaign's: no list, cancel or question of Jobs mode takes one for a job.

The meter is read as Jobs mode's tests read it: a login shape of real bash with a fake Slurm / PBS on its PATH
(tests/fake_sched.py)."""
from __future__ import annotations

import json
import math
import random
import threading
import time
import uuid

import pytest

from hpc_bridge import governance, ledger_listing, ledger_session, live_work, meter, sched_jobs, server, spend_view
from hpc_bridge.ledger import (
    JOB_LIVE,
    CampaignNotOpen,
    EnvelopeClosed,
    EnvelopeExhausted,
    EnvelopeLimit,
    Ledger,
    LedgerError,
    Owner,
    RetiredConfig,
    job_hold,
)
from tests.test_batch_phase2a import pbs, world  # noqa: F401 - fixtures

UEC = "0" * 16   # the config the campaign's pool has


def _id(kind: str) -> str:
    return f"{kind}-{uuid.uuid4().hex[:12]}"


def _campaign(led, *, worst=12.6, max_blocks=3, session="s1", cap=100.0, endpoint="fake-eid", scheduler="slurm",
              partition="main", deadline_h=24.0, env=None, walltime_s=3600.0, rate=4.0, **envelope):
    """A campaign open in an envelope, as `work_queue` records one: its pool's whole-life worst case reserved, then the
    campaign's own record. (its id, its reservation's row id, its envelope's id)"""
    now = time.time()
    if env is None:
        env = _id("env")
        led.add_envelope(env, facility="fakehpc", account=None, unit=governance.UNIT, cap=cap,
                         deadline=now + deadline_h * 3600, approved_by=session, owner=Owner.here(), endpoint_id=endpoint,
                         **envelope)
    cid, res = _id("camp"), _id("job")
    led.reserve_job(env, res, session=session, worst_case=worst, source="campaign", blocks=max_blocks, rate=rate,
                    walltime_s=walltime_s, partition=partition, scheduler=scheduler, deadline=now + 86400,
                    endpoint_id=endpoint)
    led.add_campaign(cid, facility="fakehpc", endpoint_id=endpoint, scheduler=scheduler, session=session,
                     owner=Owner.here(), uec={}, uec_hash=UEC, pool={}, terms={}, task_walltime_s=60,
                     walltime_s=walltime_s, max_blocks=max_blocks, nodes=1, workers_per_node=1, drain_period_s=0,
                     max_idletime_s=300, deadline=now + 86400, at_deadline="drain", envelope_id=env, job_id=res,
                     block_request=7)
    return cid, res, env


def _block(led, cid, *, worst=4.2, session="s1", **fields):
    jid = _id("job")
    led.reserve_block(cid, jid, session=session, worst_case=worst, **fields)
    return jid


def _read(led, jid, *, charged=0.0, committed=0.0, state="RUNNING", source="sacct"):
    """One meter reading of row `jid`, written by the rule every reading is (`governance.record_reading`)."""
    governance.record_reading(led, led.job(jid),
                              meter.Reading(charged=charged, committed=committed, state=state, source=source,
                                            live=state in ("PENDING", "RUNNING")), time.time())


def _submitted(led, sched, jid, **fields):
    """Block row `jid`'s job in the fake scheduler, its receipt on the row."""
    native = sched.add_job(**{"name": f"hpcb-{jid}", "timelimit_min": 60, **fields})
    assert led.move_job(jid, only_from=("reserved",), state="queued", native_id=native, scheduler=led.job(jid)["scheduler"])
    return native


def _here(w, **kw):
    """A campaign of this server's own session on the facility it is bound to."""
    led = ledger_session.ledger_of(w.app)
    return (led, *_campaign(led, session=w.app.session_token, **kw))


# ---- the hold: the larger of the worst case and what the blocks hold ---------------------------------------------------

def test_a_block_is_reserved_inside_what_its_campaign_already_holds(tmp_path):
    led = Ledger.open(tmp_path)
    cid, res, env = _campaign(led, worst=12.6)
    before = led.envelope_held(env)
    jid = _block(led, cid, worst=4.2, script_path="/scratch/x/job.sh", script_hash="abc", mailbox="m-1", nodes=2)
    assert led.envelope_held(env) == pytest.approx(before) == pytest.approx(12.6)
    assert job_hold(led.job(res)) == pytest.approx(8.4) and led.job(res)["worst_case"] == pytest.approx(12.6)
    j = led.job(jid)
    assert (j["source"], j["state"], j["campaign_job"], j["envelope_id"]) == ("campaign_block", "reserved", res, env)
    assert (j["approved_by"], j["native_id"], j["tasks"], j["nodes"]) == ("s1", None, 1, 2)
    assert (j["script_path"], j["script_hash"], j["mailbox"]) == ("/scratch/x/job.sh", "abc", "m-1")
    # what it does not say for itself is its campaign's
    assert (j["partition"], j["scheduler"], j["rate"], j["walltime_s"]) == ("main", "slurm", 4.0, 3600.0)


@pytest.mark.parametrize("seed", range(12))
def test_whatever_happens_to_its_blocks_a_campaign_holds_the_larger_of_the_two(tmp_path, seed):
    """Any sequence of block steps, against the rule written out: the campaign holds max(W, Σ blocks) until its close
    and Σ blocks after it, beside what everything else in the envelope holds. A second server reads the same."""
    rng = random.Random(seed)
    led, other = Ledger.open(tmp_path), Ledger.open(tmp_path)
    worst = rng.choice([10.0, 17.5])
    cid, res, env = _campaign(led, worst=worst, max_blocks=3, cap=60.0)
    led.reserve_job(env, _id("job"), session="s1", worst_case=5.0)
    holds: dict[str, float] = {}   # the model: what each block holds…
    live: dict[str, str] = {}      # …and which still can bill: reserved, unknown, up
    asked: dict[str, float] = {}
    closed = False

    def reserve():
        need = round(rng.uniform(1.0, 8.0), 2)
        jid = _id("job")
        fits = not closed and len(live) < 3 and sum(holds.values()) + need <= worst
        if fits:
            led.reserve_block(cid, jid, session="s1", worst_case=need)
            holds[jid], live[jid], asked[jid] = need, "reserved", need
        else:
            with pytest.raises(LedgerError):
                led.reserve_block(cid, jid, session="s1", worst_case=need)
            assert led.job(jid) is None

    def refuse(jid):
        if rng.random() < 0.5:
            led.drop_reservation(jid, reason="the scheduler refused it")
        else:
            assert led.move_job(jid, only_from=("reserved", "submit_unknown"), state="refused")
        holds[jid] = 0.0
        del live[jid]

    def submit(jid):   # its receipt, or none (found by its name later)
        if live[jid] == "reserved" and rng.random() < 0.4:
            assert led.move_job(jid, only_from=("reserved",), state="submit_unknown")
            live[jid] = "unknown"
        else:
            led.update_job(jid, state="queued", native_id=str(1000 + len(asked)))
            live[jid] = "up"

    def read(jid, *, ends):   # below its worst case or above it: what a node billed past its walltime
        total = round(asked[jid] * rng.choice([0.1, 0.5, 1.0, 1.7]), 3)
        charged = total if ends else round(total * rng.random(), 3)
        _read(led, jid, charged=charged, committed=0.0 if ends else total - charged,
              state="COMPLETED" if ends else "RUNNING")
        holds[jid] = total
        if ends:
            del live[jid]

    def cancelled_unread(jid):   # the cancel's own listing: ended, and no reading said what it billed
        governance._end_unlisted(led, [led.job(jid)], set())
        del live[jid]

    for _ in range(60):
        step = rng.random()
        waiting = [j for j, s in live.items() if s != "up"]
        up = [j for j, s in live.items() if s == "up"]
        if step < 0.35:
            reserve()
        elif step < 0.55 and waiting:
            submit(rng.choice(waiting))
        elif step < 0.62 and waiting:
            refuse(rng.choice(waiting))
        elif step < 0.9 and up:
            read(rng.choice(up), ends=rng.random() < 0.4)
        elif step < 0.94 and up:
            cancelled_unread(rng.choice(up))
        elif step > 0.985:
            led.update_campaign(cid, state="closed")
            governance.close_by_blocks(led, led.campaign(cid))
            closed = True
        blocks = sum(holds.values())
        for one in (led, other):
            rows = one.campaign_blocks(cid)
            assert {j["id"]: pytest.approx(job_hold(j)) for j in rows} == holds
            assert {j["id"] for j in rows if j["state"] in JOB_LIVE} == set(live)
            assert job_hold(one.job(res)) == pytest.approx(0.0 if closed else max(0.0, worst - blocks))
            assert one.envelope_held(env) == pytest.approx(5.0 + (blocks if closed else max(worst, blocks)))


def test_a_hold_that_cannot_be_read_never_makes_room(tmp_path):
    led = Ledger.open(tmp_path)
    cid, res, env = _campaign(led)
    jid = _block(led, cid)
    led.update_job(jid, meter_source="sacct", charged=1.0, committed=math.inf)
    assert led.envelope_held(env) == math.inf and job_hold(led.job(res)) == 0.0
    with pytest.raises(EnvelopeExhausted):
        _block(led, cid, worst=0.1)
    with pytest.raises(ValueError):
        _block(led, cid, worst=math.nan)


# ---- the admission: one transaction, a typed refusal each ----------------------------------------------------------------

def _count(led, cid):
    return len(led.campaign_blocks(cid))


def test_no_more_blocks_at_once_than_its_pool_may_have(tmp_path):
    led = Ledger.open(tmp_path)
    cid, _res, _env = _campaign(led, worst=100.0, max_blocks=2)
    first = _block(led, cid)
    _block(led, cid)
    with pytest.raises(EnvelopeLimit):
        _block(led, cid)
    assert _count(led, cid) == 2
    _read(led, first, charged=1.0, state="COMPLETED")   # an ended one makes room for the next
    _block(led, cid)
    assert len(led.campaign_blocks(cid, states=JOB_LIVE)) == 2 and _count(led, cid) == 3


def test_a_submit_of_unknown_fate_counts_as_a_live_block(tmp_path):
    led = Ledger.open(tmp_path)
    cid, _res, _env = _campaign(led, max_blocks=1)
    jid = _block(led, cid)
    assert led.move_job(jid, only_from=("reserved",), state="submit_unknown")
    with pytest.raises(EnvelopeLimit):
        _block(led, cid)


def test_a_block_past_the_campaigns_worst_case_is_refused_with_the_figures(tmp_path):
    """What its ended blocks billed counts with what its live ones hold: its yes was for the worst case, not a block
    more."""
    led = Ledger.open(tmp_path)
    cid, _res, _env = _campaign(led, worst=9.0, max_blocks=3)
    _read(led, _block(led, cid, worst=4.2), charged=3.0, state="COMPLETED")
    _block(led, cid, worst=4.2)
    with pytest.raises(EnvelopeExhausted) as no:
        _block(led, cid, worst=4.2)
    assert (no.value.held, no.value.need, no.value.cap) == (pytest.approx(7.2), 4.2, 9.0) and _count(led, cid) == 2
    _block(led, cid, worst=1.8)   # what is left exactly


@pytest.mark.parametrize("why", ["paused", "closed", "another session", "envelope drained", "past its deadline",
                                 "retired", "unknown", "its reservation settled"])
def test_a_campaign_that_may_start_nothing_reserves_no_block(tmp_path, why):
    led = Ledger.open(tmp_path)
    cid, res, env = _campaign(led)
    session, error = "s1", CampaignNotOpen
    if why in ("paused", "closed"):
        led.update_campaign(cid, state=why)
    elif why == "another session":
        session = "s2"
    elif why == "envelope drained":
        led.update_envelope(env, state="draining")
    elif why == "past its deadline":
        led.update_envelope(env, deadline=time.time() - 1)
        error = EnvelopeClosed
    elif why == "retired":
        led.retire("fake-eid", UEC, why="stopped")
        error = RetiredConfig
    elif why == "its reservation settled":
        led.update_job(res, state="done", charged=0.0, committed=0.0, meter_source=meter.BY_BLOCKS)
    before = led.envelope_held(env)
    with pytest.raises(error):
        _block(led, "camp-000000000000" if why == "unknown" else cid, session=session)
    assert _count(led, cid) == 0 and led.envelope_held(env) == pytest.approx(before)


def test_an_envelope_with_nothing_left_still_admits_its_campaigns_blocks(tmp_path):
    """The campaign's yes reserved them: a full envelope (`exhausted`) has room for a block, and stays as it is."""
    led = Ledger.open(tmp_path)
    cid, _res, env = _campaign(led, worst=12.6, cap=12.6, max_jobs=1, max_concurrent_blocks=3)
    led.exhaust_envelope(env)
    for _ in range(3):
        _block(led, cid)
    assert led.envelope(env)["state"] == "exhausted" and led.envelope_held(env) == pytest.approx(12.6)


def test_its_blocks_are_not_counted_among_the_envelopes_jobs(tmp_path):
    """`max_jobs` and `max_concurrent_blocks` counted the campaign when it opened: its blocks are not counted again."""
    led = Ledger.open(tmp_path)
    cid, _res, env = _campaign(led, max_blocks=2, max_jobs=2, max_concurrent_blocks=4)
    _block(led, cid)
    _block(led, cid)
    led.reserve_job(env, _id("job"), session="s1", worst_case=1.0)   # the second job of two
    led.update_envelope(env, max_jobs=None)
    led.reserve_job(env, _id("job"), session="s1", worst_case=1.0, source="campaign", blocks=2)   # four blocks of four


def test_two_servers_at_once_never_pass_the_campaigns_limits(tmp_path):
    """Many reservations at one time from two ledgers on one file: never more live blocks than the pool may have, nor
    more held than the worst case, and each refusal is one of the two it can be."""
    Ledger.open(tmp_path).close()
    led = Ledger.open(tmp_path)
    many, _res, _env = _campaign(led, worst=100.0, max_blocks=4)
    dear, _res2, _env2 = _campaign(led, worst=10.0, max_blocks=50)
    start, errors = threading.Barrier(2), []

    def server():
        mine = Ledger.open(tmp_path)
        try:
            start.wait(timeout=10)
            for _ in range(15):
                for cid, worst, error in ((many, 1.0, EnvelopeLimit), (dear, 3.0, EnvelopeExhausted)):
                    try:
                        _block(mine, cid, worst=worst)
                    except error:
                        pass
        except Exception as exc:  # noqa: BLE001 - said below, on the test's own thread
            errors.append(exc)
        finally:
            mine.close()

    threads = [threading.Thread(target=server) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert not errors, errors
    assert _count(led, many) == 4 and _count(led, dear) == 3
    assert sum(job_hold(j) for j in led.campaign_blocks(dear)) == pytest.approx(9.0)


def test_a_block_names_its_campaign(tmp_path):
    led = Ledger.open(tmp_path)
    cid, res, env = _campaign(led)
    other, _res2, _env2 = _campaign(led, env=env)
    jid = _block(led, cid)
    _block(led, other)
    assert led.campaign_of_block(led.job(jid))["id"] == cid
    assert led.campaign_of_block(led.job(res)) is None
    assert [j["id"] for j in led.campaign_blocks(cid)] == [jid]
    assert led.campaign_blocks(cid, states=("queued",)) == [] and led.campaign_blocks("camp-000000000000") == []


def test_a_block_keeps_which_lead_runs_it_for_the_next_server(tmp_path):
    led = Ledger.open(tmp_path)
    cid, _res, _env = _campaign(led)
    jid = _block(led, cid)
    led.update_job(jid, lead_agent="agent-1", lead_started_at=12.5)
    j = Ledger.open(tmp_path).job(jid)
    assert (j["lead_agent"], j["lead_started_at"]) == ("agent-1", 12.5)


# ---- the meter: the scheduler's own figures, as for any job --------------------------------------------------------------

async def test_a_tick_reads_a_block_on_slurm_from_its_start_to_its_end(world):  # noqa: F811
    led, cid, res, env = _here(world)
    jid = _block(led, cid, session=world.app.session_token)
    native = _submitted(led, world.sched, jid)
    t = await governance.tick(world.app)
    assert t.ok and led.job(jid)["state"] == "queued" and led.envelope_held(env) == pytest.approx(12.6)
    world.sched.set(native, state="RUNNING", elapsed=1800, billing=4)
    t = await governance.tick(world.app)
    j = led.job(jid)
    assert t.readings[jid].source == "sacct" and j["state"] == "running" and j["charged"] == pytest.approx(2.0), j
    assert j["run_started_at"] == pytest.approx(time.time() - 1800, abs=30)
    assert led.envelope_held(env) == pytest.approx(12.6)
    world.sched.set(native, state="COMPLETED", elapsed=2700, billing=4)
    await governance.tick(world.app)
    j = led.job(jid)
    assert (j["state"], j["charged"], j["committed"]) == ("done", pytest.approx(3.0), 0.0) and j["ended_at"], j
    e = led.envelope(env)   # what the tick itself wrote: the campaign's worst case, of which 3 are spent
    assert e["spent"] == pytest.approx(3.0) and e["spent"] + e["committed"] == pytest.approx(12.6), e
    assert json.loads(e["unledgered"]) == [] and job_hold(led.job(res)) == pytest.approx(9.6)
    assert world.sched.calls("scancel") == []


async def test_a_tick_reads_a_block_on_pbs(pbs):  # noqa: F811
    led, cid, _res, env = _here(pbs, scheduler="pbs", partition="workq")
    jid = _block(led, cid, session=pbs.app.session_token)
    native = _submitted(led, pbs.sched, jid, queue="workq", ncpus=4)
    now = time.time()
    pbs.sched.set(native, state="RUNNING", elapsed=1800, start_time=now - 1800)
    await governance.tick(pbs.app)
    j = led.job(jid)
    assert j["state"] == "running" and j["meter_source"] == "qstat" and j["charged"] >= 2.0 - 0.01, j
    pbs.sched.set(native, state="COMPLETED", elapsed=2700, start_time=now - 2700, end_time=now, exit=0)
    await governance.tick(pbs.app)
    j = led.job(jid)
    assert j["state"] == "done" and j["charged"] == pytest.approx(3.0, abs=0.05) and j["committed"] == 0.0, j
    assert json.loads(led.envelope(env)["unledgered"]) == [] and led.envelope_held(env) == pytest.approx(12.6)


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
async def test_a_block_whose_receipt_was_lost_is_found_by_its_name(world, pbs, scheduler, request):  # noqa: F811
    w = pbs if scheduler == "pbs" else world
    led, cid, _res, env = _here(w, scheduler=scheduler, partition="workq" if scheduler == "pbs" else "main")
    jid = _block(led, cid, session=w.app.session_token)
    assert led.move_job(jid, only_from=("reserved",), state="submit_unknown")
    t = await governance.tick(w.app)
    assert t.ok and led.job(jid)["state"] == "submit_unknown"   # not listed yet: held, never written off
    native = w.sched.add_job(name=f"hpcb-{jid}", timelimit_min=60, state="RUNNING", elapsed=900, billing=4, ncpus=4)
    await governance.tick(w.app)
    j = led.job(jid)
    assert str(j["native_id"]).split(".")[0] == native and j["state"] == "running" and j["charged"] >= 1.0 - 0.01, j
    assert json.loads(led.envelope(env)["unledgered"]) == []


async def test_a_reading_past_the_worst_case_is_said_in_full(world):  # noqa: F811
    """Its nodes billed more than it was held at: the campaign holds what its blocks do, never the smaller figure."""
    led, cid, res, env = _here(world, worst=4.2, max_blocks=1)
    jid = _block(led, cid, session=world.app.session_token)
    _submitted(led, world.sched, jid, state="COMPLETED", elapsed=5400, billing=4)
    await governance.tick(world.app)
    assert led.job(jid)["charged"] == pytest.approx(6.0) and job_hold(led.job(res)) == 0.0
    e = led.envelope(env)
    assert led.envelope_held(env) == pytest.approx(6.0) == pytest.approx(e["spent"] + e["committed"])


async def test_the_deadline_abort_of_an_envelope_cancels_no_block(world):  # noqa: F811
    """It ends the envelope's jobs; a campaign's blocks are ended by the campaign's own abort."""
    led, cid, _res, env = _here(world, at_deadline="abort")
    jid = _block(led, cid, session=world.app.session_token)
    _submitted(led, world.sched, jid, state="RUNNING", elapsed=60, billing=4)
    await governance.tick(world.app)
    led.update_envelope(env, deadline=time.time() - 5)
    assert not governance.abort_waits(led.envelope(env), led.jobs(envelope_id=env))
    await governance.tick(world.app)
    assert world.sched.calls("scancel") == [] and led.job(jid)["state"] == "running"
    assert led.envelope(env)["state"] == "draining"


def test_a_block_nobody_can_read_ends_by_its_walltime_as_a_job_does(tmp_path):
    led = Ledger.open(tmp_path)
    cid, _res, _env = _campaign(led)
    jid = _block(led, cid, native_id="77", no_requeue=1)
    _read(led, jid, charged=1.0, committed=3.2)
    j = led.job(jid)
    bound = governance.ran_out_at(j)
    assert bound == pytest.approx(j["metered_at"] + 3600 + governance.RAN_OUT_GRACE_S)
    governance.end_ran_out(led, [j], bound + 1)
    assert led.job(jid)["state"] == "ended" and job_hold(led.job(jid)) == pytest.approx(4.2)


# ---- the close -----------------------------------------------------------------------------------------------------------

def _closed(led, cid):
    led.update_campaign(cid, state="closed")
    governance.close_by_blocks(led, led.campaign(cid))


def _spent(led, env):
    return sum(float(governance.row_billed(led, j).amount or 0.0) for j in led.jobs(envelope_id=env))


def test_a_campaign_no_block_of_which_was_submitted_bills_nothing(tmp_path):
    led = Ledger.open(tmp_path)
    cid, res, env = _campaign(led)
    led.drop_reservation(_block(led, cid), reason="the scheduler refused it")
    led.update_envelope(env, state="draining")
    _closed(led, cid)
    assert led.job(res)["state"] == "done" and led.job(res)["ended_at"]
    assert led.envelope_held(env) == 0.0 == _spent(led, env) and led.envelope(env)["state"] == "closed"
    b = governance.row_billed(led, led.job(res))
    assert (b.amount, b.basis, b.final) == (0.0, meter.SCHEDULER, True)


def test_a_closed_campaign_bills_what_the_scheduler_says_its_blocks_did(tmp_path):
    led = Ledger.open(tmp_path)
    cid, res, env = _campaign(led)
    _read(led, _block(led, cid), charged=1.5, state="COMPLETED")
    _read(led, _block(led, cid), charged=0.25, state="CANCELLED")
    _closed(led, cid)
    s = governance.campaign_spend(led, led.campaign(cid))
    assert (s.spent, s.held, s.worst) == (pytest.approx(1.75), pytest.approx(1.75), 0.0)
    assert led.envelope_held(env) == pytest.approx(1.75) == pytest.approx(_spent(led, env))
    ended = led.job(res)["ended_at"]
    governance.close_by_blocks(led, led.campaign(cid), now=time.time() + 60)   # asked again: nothing moves
    assert led.job(res)["ended_at"] == ended and led.envelope_held(env) == pytest.approx(1.75)


def test_a_block_no_reading_ever_read_keeps_its_worst_case_past_the_close(tmp_path):
    """The accounting never said what it billed: up to its worst case, as a job of Jobs mode's says."""
    led = Ledger.open(tmp_path)
    cid, _res, env = _campaign(led)
    _read(led, _block(led, cid), charged=1.0, state="COMPLETED")
    jid = _block(led, cid, native_id="77")
    governance._end_unlisted(led, [led.job(jid)], set())
    _closed(led, cid)
    s = governance.campaign_spend(led, led.campaign(cid))
    assert led.envelope_held(env) == pytest.approx(5.2) == pytest.approx(s.held)
    b = governance.row_billed(led, led.job(jid))
    assert (b.amount, b.basis) == (pytest.approx(4.2), meter.WORST_CASE)
    assert (s.spent, s.worst) == (pytest.approx(5.2), pytest.approx(4.2))


@pytest.mark.parametrize("ran", [2.0, 0.0])
def test_a_block_last_read_in_the_queue_keeps_its_worst_case_until_it_is_listed(tmp_path, ran):
    """Its campaign was closed and its job cancelled, and the last reading had found it waiting: it may have started
    since. The campaign says up to its worst case, never 0, until the accounting lists what it ran — or that it never
    did."""
    led = Ledger.open(tmp_path)
    cid, _res, env = _campaign(led)
    jid = _block(led, cid, native_id="77")
    governance.record_reading(led, led.job(jid), meter.Reading(0.0, 4.2, "PENDING", "sacct", counts={"PENDING": 1}),
                              time.time() - 60)
    governance._end_unlisted(led, [led.job(jid)], set())
    led.update_envelope(env, state="draining")
    _closed(led, cid)
    s = governance.campaign_spend(led, led.campaign(cid))
    assert (s.spent, s.worst, s.held, led.envelope_held(env)) == (pytest.approx(4.2),) * 4, s
    _read(led, jid, charged=ran, state="COMPLETED" if ran else "CANCELLED")
    governance.close_settled(led, {env}, time.time())
    s = governance.campaign_spend(led, led.campaign(cid))
    assert (s.spent, s.worst, s.held) == (pytest.approx(ran), 0.0, pytest.approx(ran)), s
    assert led.envelope(env)["state"] == "closed" and led.envelope_held(env) == pytest.approx(ran)


def test_the_envelope_waits_for_a_block_that_can_still_bill(tmp_path):
    led = Ledger.open(tmp_path)
    cid, _res, env = _campaign(led)
    jid = _block(led, cid, native_id="77")
    _read(led, jid, charged=1.0, committed=3.2)
    led.update_envelope(env, state="draining")
    _closed(led, cid)
    assert led.envelope(env)["state"] == "draining" and led.envelope_held(env) == pytest.approx(4.2)
    _read(led, jid, charged=2.0, state="COMPLETED")   # read after the close: still its campaign's figure
    governance.close_settled(led, {env}, time.time())
    assert led.envelope(env)["state"] == "closed" and led.envelope_held(env) == pytest.approx(2.0)


def test_what_a_campaign_spent_and_holds_so_far(tmp_path):
    """One figure for its answers: what is billed is its blocks', each labelled as any row is; the rest of its worst
    case is held."""
    led = Ledger.open(tmp_path)
    cid, _res, _env = _campaign(led, worst=12.6)
    s = governance.campaign_spend(led, led.campaign(cid))
    assert (s.spent, s.clock, s.worst, s.held) == (0.0, 0.0, 0.0, pytest.approx(12.6))
    jid = _block(led, cid, native_id="77")
    now = time.time()
    governance.record_reading(led, led.job(jid), meter.Reading(charged=1.0, committed=3.2, state="RUNNING",
                                                               source="sacct", ran_s=900.0, counted_s=900.0), now)
    s = governance.campaign_spend(led, led.campaign(cid), now=now)
    assert (s.spent, s.clock, s.held) == (pytest.approx(1.0), pytest.approx(0.0, abs=1e-6), pytest.approx(12.6))
    s = governance.campaign_spend(led, led.campaign(cid), now=now + 900)   # its clock ran on past the reading (D4)
    assert (s.spent, s.clock, s.held) == (pytest.approx(2.0), pytest.approx(1.0), pytest.approx(12.6))


# ---- a block is its campaign's, never a job of Jobs mode's ------------------------------------------------------------------

async def _up(w, **kw):
    """A campaign with one block running, read once."""
    led, cid, res, env = _here(w, **kw)
    jid = _block(led, cid, session=w.app.session_token)
    native = _submitted(led, w.sched, jid, state="RUNNING", elapsed=900, billing=4)
    await governance.tick(w.app)
    return led, cid, res, env, jid, native


async def test_status_and_cancel_of_a_block_name_its_campaign_and_change_nothing(world):  # noqa: F811
    led, cid, _res, env, jid, _native = await _up(world)
    before = led.jobs(envelope_id=env), led.envelope(env), led.campaign(cid), len(world.sched.calls())
    st = await sched_jobs.status(world.app, jid)
    assert st.job is None and st.phase == "refused" and cid in (st.notice or ""), st
    for mode in ("drain", "abort"):
        out = await sched_jobs.cancel(world.app, jid, mode)
        assert out.status == "refused" and cid in (out.notice or ""), out
    assert (led.jobs(envelope_id=env), led.envelope(env), led.campaign(cid), len(world.sched.calls())) == before


async def test_an_envelopes_cancel_leaves_a_block_to_its_campaign_and_is_not_down_while_one_is_live(world):  # noqa: F811
    led, cid, _res, env, jid, native = await _up(world)
    led.update_campaign(cid, state="closed")   # (its close came before its last block's end)
    governance.close_by_blocks(led, led.campaign(cid))
    out = await sched_jobs.cancel(world.app, env, "abort")
    assert out.status == "draining" and out.in_flight == 0 and world.sched.calls("scancel") == [], out
    assert led.envelope(env)["state"] == "draining" and led.job(jid)["state"] == "running"
    world.sched.set(native, state="COMPLETED", elapsed=1800)
    out = await sched_jobs.cancel(world.app, env, "abort")
    assert out.status == "down" and led.envelope(env)["state"] == "closed", out


async def test_a_stop_asks_about_the_campaign_and_never_about_its_block_as_a_job(world):  # noqa: F811
    led, cid, _res, _env, jid, _native = await _up(world)
    work = live_work.read(world.app)
    assert [c["id"] for c in work.campaigns] == [cid] and (work.jobs, work.blocks, work.swarms) == ([], [], [])
    assert live_work.KINDS["campaign_block"] == "campaigns"
    assert await sched_jobs.billing_jobs(world.app) == []
    # a closed campaign whose block is still up still bills: named, until that block ends
    led.update_campaign(cid, state="closed")
    governance.close_by_blocks(led, led.campaign(cid))
    assert [c["id"] for c in live_work.read(world.app).campaigns_on("fake-eid")] == [cid]
    _read(led, jid, charged=2.0, state="COMPLETED")
    assert live_work.read(world.app).campaigns == []


async def test_an_envelopes_answer_counts_a_block_in_its_spend_alone(world):  # noqa: F811
    led, _cid, _res, env, jid, _native = await _up(world)
    info = governance.envelope_info(world.app, led.envelope(env))
    assert info.jobs == [] and jid not in info.job_ids and info.tasks == 1, info   # the campaign's own
    assert info.spent == pytest.approx(1.0, abs=0.01) and info.committed + info.spent == pytest.approx(12.6), info


async def test_a_sessions_bill_counts_a_block_once(world):  # noqa: F811
    led, cid, _res, _env, jid, _native = await _up(world)
    assert sum(spend_view.session_bill(world.app).amounts.values()) == pytest.approx(1.0, abs=0.01)
    _read(led, jid, charged=2.0, state="COMPLETED")
    led.update_campaign(cid, state="closed")
    governance.close_by_blocks(led, led.campaign(cid))
    assert sum(spend_view.session_bill(world.app).amounts.values()) == pytest.approx(2.0)


async def test_the_listing_and_the_telemetry_name_the_campaign_alone(world):  # noqa: F811
    led, cid, _res, _env, jid, _native = await _up(world)
    assert ("job", jid) not in led.live_records() and ("campaign", cid) in led.live_records()
    ids = [e.id for e in ledger_listing.listing(world.app).entries]
    assert cid in ids and jid not in ids, ids


async def test_blocks_are_not_what_a_full_envelope_waits_for(world):  # noqa: F811
    """The room an ended block leaves goes back to its campaign's worst case: no wait for a reading makes a job fit."""
    led, cid, _res, env = _here(world, worst=12.6, cap=14.0)
    jid = _block(led, cid, session=world.app.session_token, state="running", native_id="77")
    _read(led, jid, charged=0.1, committed=4.1)
    assert not governance._fits_at_last_charge(led, led.envelope(env), 4.2)


async def test_a_job_a_full_envelope_refuses_is_not_told_to_wait_for_an_ended_block(world):  # noqa: F811
    """…so the refusal says how much more is needed, and never that a reading of the block would make room."""
    led, cid, _res, env = _here(world, worst=12.6, cap=14.0)
    jid = _block(led, cid, session=world.app.session_token)
    native = _submitted(led, world.sched, jid, state="COMPLETED", elapsed=60)
    world.sched.knob(hide_sacct=[native])   # ended, and the accounting does not list it yet
    led.update_job(jid, state="ended")
    out = await server._submit_job(world.app, command="sleep 3600", partition="main", walltime="01:00:00")
    assert out.reason == "envelope_exhausted" and out.envelope.envelope_id == env, out
    assert led.job(jid)["state"] == "ended" and job_hold(led.job(jid)) == pytest.approx(4.2)
    assert f"status('{env}')" not in out.notice, out.notice   # the reading a job that would fit after it is told to wait for
