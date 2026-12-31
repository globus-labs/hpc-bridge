"""The charge allowance (the user's decision of 2026-12-20): a facility may bill a job past its walltime — ALCF bills a
job from its start to its end, and an observed 20-minute job was charged 21 min 13 s — so every worst case hpc-bridge
states or enforces counts each billed job 3 minutes past its walltime, FLAT: at every facility, on every scheduler,
never a registry field. What a job has billed (the meter's charged, the session's running clock) is the time it ran and
does not change.

One test per path a worst case is figured on or checked against, each red on origin/main (bfab500a): the constant and
its words; a REPL compute block's terms; the session spend's walltime bounds (a presumed block, a block a facility stop
leaves, a batch's switch to the next block); a block admitted against an envelope; submit_job's terms and envelope
proposal, an array, an adopted job; the meter's committed (a ledger job's, a job hpc-bridge did not start); the
operator's ceiling (HPC_BRIDGE_ENVELOPE_MAX); a campaign pool's worst case and its words (hpc-bridge's own endpoint and a
facility's); a swarm's terms, its cap check and the confirm screen; status() and
the dashboard's hold."""
from __future__ import annotations

import re
import time

import pytest

from tests.fake_sched import FakeSched
from tests.support import node_block
from tests.test_batch_phase2a import _app as _jobs_app
from tests.test_batch_phase2a import _confirmed, _submit
from tests.test_counterpart_driver import rows_quick  # noqa: F401 - a pytest fixture, by name
from tests.test_mep_stop_names_block import clock  # noqa: F401 - a pytest fixture, by name

ALLOW = "3 min a facility may bill past it"


@pytest.fixture
def world(tmp_path, monkeypatch):
    node_block.quick(monkeypatch, tmp_path)
    return _jobs_app(tmp_path, FakeSched(tmp_path / "sched", user="u")).test_world


def _flat(text: str | None) -> str:
    return " ".join((text or "").split())


# ---- the one constant -----------------------------------------------------------------------------------------------

def test_the_allowance_is_three_minutes_flat_on_every_walltime_and_never_below_a_minimum():
    from hpc_bridge import resources

    assert resources.CHARGE_ALLOWANCE_MIN == 3 and resources.CHARGE_ALLOWANCE_S == 180.0
    assert resources.bill_bound_s(3600) == 3780.0
    assert resources.billed_hours(3600) == pytest.approx(1.05)
    assert resources.billed_hours(1200) == pytest.approx(23 / 60)
    assert resources.billed_hours(600, 2.0) == 2.0                    # a queue's minimum charge still stands over it
    assert resources.billed_hours(7200, 2.0) == pytest.approx(2.05)   # …and the allowance over the minimum
    assert resources.hours_words(3600) == f"(1 h walltime + {ALLOW})"
    assert resources.hours_words(5400) == f"(1 h 30 min walltime + {ALLOW})"
    assert resources.hours_words(1200, 2.0) == f"2 h (the queue's minimum charge, more than 20 min walltime + {ALLOW})"


# ---- a REPL compute block's terms --------------------------------------------------------------------------------------

async def test_a_compute_blocks_terms_count_the_walltime_and_the_allowance_said_once(tmp_path, monkeypatch):
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.test_resource_requests import _app

    node_block.quick(monkeypatch, tmp_path)
    w = node_block.equip(_app(), tmp_path, FakeSched(tmp_path / "sched", user="u"))
    res = await _ensure_endpoint_up(w.app, shape="compute", walltime="01:00:00")
    b = res.block
    assert (b.walltime, b.max_node_hours, b.max_charge, b.charge_basis) == ("01:00:00", 1.05, 8.4, "8 cores × 1.05 h")
    said = f"at most 1.05 node-hours: the walltime and {ALLOW}; at most 8.4 billing units: 8 cores × 1.05 h"
    assert said in res.notice and res.notice.count(ALLOW) == 1, res.notice


# ---- a minimum charge that is an amount (SDSC Expanse: no job is charged less than 1 SU) ----------------------------------
# `min_charge`, in the partition's billing units. A job reaches it after a time that depends on its own rate, so every
# figure counts it as hours of that job's billing (`resources.min_hours`), as it counts a `min_charge_h`.

def _floor(**kw):
    """A partition of 4-core nodes where a core bills 1 an hour, and no job less than 2."""
    from hpc_bridge.models import PartitionShape

    return PartitionShape(**{"name": "floor", "kind": "per_core", "cores": 4, "billing": {"cpu": 1.0}, "min_charge": 2.0, **kw})


@pytest.fixture
def floored(tmp_path, monkeypatch):
    node_block.quick(monkeypatch, tmp_path)
    return _jobs_app(tmp_path, FakeSched(tmp_path / "sched", user="u"), partitions=[_floor()]).test_world


def test_an_amount_is_the_time_a_job_takes_to_bill_it():
    from hpc_bridge import resources
    from hpc_bridge.models import PartitionShape

    assert resources.min_hours(_floor(), 1.0) == pytest.approx(2.0)
    assert resources.min_hours(_floor(), 4.0) == pytest.approx(0.5)
    assert resources.min_hours(_floor(min_charge_h=1.0), 4.0) == pytest.approx(1.0)      # both: the longer
    assert resources.min_hours(_floor(min_charge_h=1.0), None) == pytest.approx(1.0)     # billing not known: the time alone
    assert resources.min_hours(_floor(), None) is None and resources.min_hours(None, 4.0) is None
    # with no weights a rate is Slurm's default billing, its CPUs: not the unit the amount is in
    assert resources.min_hours(_floor(billing=None), 4.0) is None
    assert resources.min_hours(PartitionShape(name="p", billing={"cpu": 1.0}), 4.0) is None
    for bad in ("soon", -1, 0, True):
        assert PartitionShape.model_validate({"name": "p", "min_charge": bad}).min_charge is None, bad


async def test_a_short_blocks_terms_are_never_under_the_least_a_job_is_charged(tmp_path, monkeypatch):
    from hpc_bridge import governance
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.test_resource_requests import _app

    node_block.quick(monkeypatch, tmp_path)
    w = node_block.equip(_app(partitions=(_floor(name="shared"),)), tmp_path, FakeSched(tmp_path / "sched", user="u"))
    res = await _ensure_endpoint_up(w.app, shape="compute", walltime="00:10:00", cores=1)
    b = res.block
    assert (b.max_charge, b.charge_basis, b.max_node_hours, b.min_charge_h) == (2.0, "1 core × 2 h", 2.0, 2.0), b
    said = (f"at most 2 node-hours: 2 h, the queue's minimum charge for this size, more than the walltime and {ALLOW}; "
            "at most 2 billing units: 1 core × 2 h")
    assert said in res.notice, res.notice
    price, _wall = governance._block_price(w.app, {"partition": "shared", "cores_per_node": 1, "exclusive": False,
                                                   "walltime": "00:10:00", "compute": True})
    assert (price.worst, price.min_h) == (2.0, 2.0), price                       # what the budget keeps for it
    long = (await _ensure_endpoint_up(w.app, shape="compute", walltime="02:00:00", cores=2)).block
    assert (long.max_charge, long.max_node_hours) == (4.1, 2.05), long           # past the minimum: the walltime's


async def test_a_minimum_in_hours_raises_a_blocks_terms_too(tmp_path, monkeypatch):
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.test_batch_phase2a import PREEMPT
    from tests.test_resource_requests import _app

    node_block.quick(monkeypatch, tmp_path)
    w = node_block.equip(_app(partitions=(PREEMPT,)), tmp_path, FakeSched(tmp_path / "sched", user="u"))
    b = (await _ensure_endpoint_up(w.app, shape="compute", partition="preempt", walltime="00:30:00")).block
    assert (b.max_charge, b.max_node_hours) == (8.0, 2.0), b                     # 4 an hour, for at least 2 h


async def test_a_job_an_array_and_an_adopted_job_are_held_and_charged_at_the_least(floored):
    from hpc_bridge import server

    ask = {"command": "sleep 60", "partition": "floor", "walltime": "00:10:00"}
    one = await _submit(floored.app, cores=1, **ask)
    assert (one.terms.worst_case, one.terms.min_charge_h) == (2.0, 2.0), one.terms
    assert f"× 2 h (the queue's minimum charge, more than 10 min walltime + {ALLOW})" in one.terms.basis, one.terms.basis
    assert (await _submit(floored.app, cores=2, **ask)).terms.worst_case == pytest.approx(2.0)
    assert (await _submit(floored.app, cores=1, array="0-2", **ask)).terms.worst_case == pytest.approx(6.0)   # each its own
    out = await _confirmed(floored.app, cores=1, envelope={"cap": 20}, **ask)
    floored.sched.set(out.job.native_id, state="COMPLETED", elapsed=60, billing=1)
    job = (await server._status(floored.app, out.job.job_id)).job
    assert (job.charged, job.committed) == (2.0, 0.0), job
    native = floored.sched.add_job(name="mine", state="PENDING", timelimit_min=10, billing=1, partition="floor")
    mine = await _submit(floored.app, adopt=native, confirm_spend=True)
    assert mine.phase == "queued" and mine.job.worst_case == pytest.approx(2.0), mine
    either = floored.sched.add_job(name="mine", state="PENDING", timelimit_min=10, billing=1, partition="other,floor")
    mine = await _submit(floored.app, adopt=either, confirm_spend=True)
    assert mine.phase == "queued" and mine.job.worst_case == pytest.approx(2.0), mine


async def test_a_job_the_user_started_is_counted_at_the_least_too(floored):
    """hpc-bridge's budgets count the user's own jobs on the account: each at what the site will charge for it."""
    from hpc_bridge import governance, server

    ask = {"command": "sleep 60", "partition": "floor", "walltime": "00:10:00", "cores": 1}
    theirs = floored.sched.add_job(name="theirs", state="PENDING", timelimit_min=10, billing=1, partition="floor")
    q = await _submit(floored.app, **ask)
    assert [(u.native_id, u.charged, u.committed) for u in q.envelope.unledgered] == [(theirs, 0.0, 2.0)], q.envelope
    floored.sched.set(theirs, partition="other,floor")                            # it may start on either: the dearer
    q = await _submit(floored.app, **ask)
    assert [u.committed for u in q.envelope.unledgered] == [2.0], q.envelope
    floored.sched.set(theirs, partition="floor")
    assert q.envelope.cap == pytest.approx(2.0 + 2.0), q.envelope                 # its 2 and this job's 2
    out = await _submit(floored.app, confirm_spend=True, **ask)
    for state, elapsed, charged, committed in (("RUNNING", 60, 2.0, 0.0), ("COMPLETED", 60, 2.0, 0.0)):
        floored.sched.set(theirs, state=state, elapsed=elapsed)
        await governance.tick(floored.app)
        (u,) = (await server._status(floored.app, out.envelope.envelope_id)).envelope.unledgered
        assert (u.state, u.charged, u.committed) == (state, charged, committed), u


def test_each_row_of_a_job_the_user_started_is_counted_at_the_least():
    from hpc_bridge import meter
    from tests.test_envelope_sweep_20261208_r1 import _slurm

    def one(sacct, squeue, least=2.0):
        got = meter.unledgered(meter.parse_slurm(_slurm(sacct, squeue)), set(), set(), horizon_s=3600.0,
                               min_h=lambda partition, rate, unit: least if partition == "floor" else None)
        return [(u["charged"], u["committed"]) for u in got]

    tres = "billing=1,cpu=1,node=1"
    row = "|theirs|{}|{}|10|" + f"{tres}|{tres}|floor|hpcb|0:0|None|Unknown"
    assert one(["9" + row.format("CANCELLED", 0)], []) == [(0.0, 0.0)]            # it never ran: nothing
    assert one(["9" + row.format("COMPLETED", 0)], []) == [(2.0, 0.0)]            # over within a second
    assert one(["9_0" + row.format("COMPLETED", 60)], ["9_[1-3]|PENDING|0:00|10:00|1|floor|None|theirs"]) == [(2.0, 6.0)]
    assert one([], ["9|PENDING|0:00|10:00|1|floor|None|theirs"]) == [(0.0, 2.0)]  # in squeue alone
    assert one(["9" + row.format("RUNNING", 60).replace("floor", "main")], []) == [
        (pytest.approx(60 / 3600, abs=1e-6), pytest.approx(720 / 3600, abs=1e-6))]   # another partition: as it was


async def test_a_budget_in_node_hours_holds_a_short_block_for_as_long_as_it_is_charged(floored, monkeypatch):
    from hpc_bridge import governance, sched_channel

    uec = {"compute": True, "partition": "floor", "walltime": "00:10:00"}        # a node of 4 cores bills 2 in half an hour
    assert sched_channel._priced(floored.app, uec, 600.0).worst == pytest.approx(2.0)
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "10 node-hours")
    price, _wall = governance._block_price(floored.app, uec)
    assert (price.unit, price.worst) == ("node-hours", 0.5), price


async def test_a_campaigns_blocks_are_each_charged_the_least(tmp_path):
    from tests.test_campaign_phase3a import _open, _world

    # a block of 4 cores bills the least in 2 h, and lives its 1 h of walltime at most
    w = _world(tmp_path, partitions=(_floor(name="main", kind="whole_node", min_charge=8.0),))
    t = (await _open(w.app)).terms
    assert t.min_charge_h == pytest.approx(2.0) and t.min_life_s == 3600, t


# ---- the session spend: where a walltime bounds a bill ------------------------------------------------------------------

async def test_a_blocks_release_bound_and_its_walltime_presumption_bill_to_the_walltime_and_the_allowance():
    from hpc_bridge import warmth
    from tests.test_reap_reask import _warm_app

    app, rt, _runner = await _warm_app()
    now = time.monotonic()
    rt.user_endpoint_config["walltime"] = "00:30:00"
    rt.block.since = now - 1500
    rt.block.warm_confirmed_at = now - 50                             # its idle bound lies past its walltime's end
    assert warmth._release_bound(app, "compute", rt) == pytest.approx(now - 1500 + 1800 + 180)
    rt.block.since = rt.block.warm_confirmed_at = now - 1900          # past its walltime: presumed gone
    why, billed_until = warmth._presumed_past_walltime(app, "compute", rt)
    assert "reached its walltime" in why and billed_until == pytest.approx(now - 1900 + 1800 + 180)


async def test_a_facility_stop_banks_a_busy_block_to_its_walltime_and_the_allowance_and_says_so(monkeypatch, clock):  # noqa: F811
    """(The stop's own words — "until … at the latest (its walltime and the 3 min a facility may bill past it: work of
    ours may still be running on it)" — are pinned in tests/test_mep_stop_names_block.py.)"""
    from hpc_bridge.server import _ensure_endpoint_up, _run_shell
    from tests.test_mep_stop_names_block import _attached, _billed_s, _now_ok, _reconnect

    app, runner = await _attached(monkeypatch, canary=_now_ok(clock))
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    runner.pending = True
    assert (await _run_shell(app, "sleep 3000")).phase == "running"
    since = app.shapes["compute"].block.since
    await _reconnect(app)
    left = app.left_blocks[-1]
    assert left.bound == "busy" and left.until == pytest.approx(since + 7200 + 180)
    assert left.ends_by == pytest.approx(since + 7200)                # when it can no longer RUN: its walltime alone
    assert _billed_s(app) == pytest.approx(7380, abs=0.01)


async def _next_block_due(kind, tmp_path):
    """A batch on a node job of its own whose first row is done and whose second does not fit in the ~60 s left: the
    world, the batch and the job. The batch asks for the next block."""
    from hpc_bridge import governance
    from tests.test_counterpart_driver import HOUR, _aged, _held, _row, _shares, _until

    w = _shares(kind, tmp_path)
    got, _go = await _held(w, tmp_path, 1, more=1, own=True)
    native = _row(w)["native_id"]
    _aged(w, native, HOUR - 60)
    await governance.tick(w.app)
    (tmp_path / "go.0").touch()
    await _until(w, got.batch_id, lambda got: got.phase == "needs_confirmation" and got.counts.done == 1)
    return w, got.batch_id, native


@pytest.mark.slow
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_batch_moving_to_its_next_block_banks_the_old_ones_rest_and_the_allowance(
        kind, tmp_path, monkeypatch, rows_quick):  # noqa: F811
    """Until the old block's end is confirmed it counts to its walltime's end (its ~60 s left) and the 3 min a facility
    may bill past it."""
    from tests.test_counterpart_driver import _batch, _jobs, _until

    node_block.quick(monkeypatch, tmp_path)
    w, bid, _native = await _next_block_due(kind, tmp_path)
    rt = w.app.shapes["compute"]
    left, before = rt.block.driver.remaining_s(), rt.spend_accrued
    assert 0 < left <= 60
    await _batch(w, batch_id=bid, confirm_spend=True)
    await _until(w, bid, lambda _got: _jobs(w) == 2)
    assert w.app.shapes["compute"] is not rt                           # moved on
    assert rt.spend_accrued - before >= (left - 5 + 180) / 3600, (left, before, rt.spend_accrued)


# ---- a block admitted against an envelope --------------------------------------------------------------------------------

def test_a_block_admitted_against_an_envelope_reserves_its_walltime_and_the_allowance(world):
    from hpc_bridge import sched_channel

    p = sched_channel._priced(world.app, {"compute": True, "partition": "main"}, 3600.0)
    assert p is not None and p.worst == pytest.approx(4.2)            # 4 an hour × 1.05 h
    pre = sched_channel._priced(world.app, {"compute": True, "partition": "preempt"}, 3600.0)
    assert pre is not None and pre.worst == pytest.approx(8.0)        # its 2 h minimum stands over 1.05 h


# ---- submit_job: the terms, the proposal, an array, an adopted job --------------------------------------------------------

async def test_a_jobs_terms_and_the_envelope_it_proposes_count_the_allowance(world):
    out = await _submit(world.app, command="sleep 60")
    assert out.phase == "needs_confirmation" and out.terms.worst_case == pytest.approx(4.2), out.terms
    assert f"× (1 h walltime + {ALLOW})" in out.terms.basis, out.terms.basis
    assert out.envelope.cap == pytest.approx(4.2), out.envelope
    arr = await _submit(world.app, command="sleep 60", array="0-19%4")
    assert arr.terms.worst_case == pytest.approx(84.0), arr.terms      # every task: 20 × 4 × 1.05 h


async def test_an_adopted_job_is_held_at_its_limit_and_the_allowance(world):
    await _confirmed(world.app, command="sleep 60", envelope={"cap": 20})
    native = world.sched.add_job(name="mine", state="PENDING", timelimit_min=120, billing=4)
    out = await _submit(world.app, adopt=native, confirm_spend=True)
    assert out.phase == "queued" and out.job.worst_case == pytest.approx(4 * 2.05), out


# ---- the meter's committed ----------------------------------------------------------------------------------------------

async def test_the_meter_commits_a_running_jobs_rest_and_the_allowance_and_charges_what_ran(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=1800, billing=4)
    st = await server._status(world.app, out.job.job_id)
    assert st.job.charged == pytest.approx(2.0), st.job               # what ran: unchanged
    assert st.job.committed == pytest.approx(4 * (1800 + 180) / 3600), st.job


def test_a_job_hpc_bridge_did_not_start_is_committed_to_its_limit_and_the_allowance():
    from hpc_bridge import meter
    from tests.test_envelope_sweep_20261208_r1 import _slurm

    tres = "billing=4,cpu=4,node=1"
    raw = _slurm([f"9|theirs|RUNNING|600|60|{tres}|{tres}|main|hpcb|0:0|None|Unknown"],
                 ["9|RUNNING|10:00|1:00:00|4|main|None|theirs"])
    (row,) = meter.unledgered(meter.parse_slurm(raw), set(), set(), horizon_s=3600.0)
    assert row["charged"] == pytest.approx(4 * 600 / 3600)            # what ran: unchanged
    assert row["committed"] == pytest.approx(4 * (3600 + 180 - 600) / 3600)


# ---- the operator's ceiling and status() ---------------------------------------------------------------------------------

async def test_the_ceiling_refuses_a_job_whose_worst_case_with_the_allowance_passes_it(world, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "4.1")              # the bare hour (4) would fit; 4.2 does not
    out = await _submit(world.app, command="sleep 60")
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out


async def test_status_and_the_dashboard_hold_a_reserved_job_at_its_worst_case_with_the_allowance(world):
    from hpc_bridge import ledger_session, server, telemetry

    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 10})
    world.sched.knob(sacct_down=True)                                 # nothing read: the reservation holds
    env = await server._status(world.app, out.envelope.envelope_id)
    assert env.envelope.spent + env.envelope.committed == pytest.approx(4.2), env.envelope
    led = ledger_session.ledger_of(world.app)
    rec = telemetry._record(led, "job", out.job.job_id, time.time())
    assert re.match(r"holds 4\.2 billing units", rec["billing"]), rec["billing"]


# ---- a campaign pool -----------------------------------------------------------------------------------------------------

def test_a_pools_worst_case_bills_each_block_the_allowance_past_its_end():
    from hpc_bridge import pool_terms

    day = 24 * 3600
    # blocks as short as a 120 s idle release, each billing up to 300 s: 2.5× the horizon, and the last 1 h + 3 min
    assert pool_terms.worst_case(max_blocks=1, rate=1.0, walltime_s=3600, idle_s=120, min_charge_h=None,
                           horizon_s=day) == pytest.approx(24 * 2.5 + 1.05)
    # a facility's pool (two blocks after the deadline), a 2 h minimum over 1 h blocks: the minimum decides
    assert pool_terms.worst_case(max_blocks=1, rate=1.0, walltime_s=3600, idle_s=7200, min_charge_h=2.0, horizon_s=day,
                           after=2) == pytest.approx(24 * 2 + 2 * 2)
    assert pool_terms.slot_factor(600, None) == pytest.approx(1.3)
    assert pool_terms.slot_words(120, None, "01:00:00") == (f"its run + {ALLOW}", "01:00:00 walltime + 3 min")


async def test_a_campaigns_terms_say_what_each_block_is_charged(tmp_path):
    from tests.test_campaign_phase3a import _open, _world

    w = _world(tmp_path)
    out = await _open(w.app)
    t = out.terms
    assert t.worst_case == pytest.approx(2 * 4 * (24 * 2.5 + 1.05), abs=0.05), t
    assert f"is charged its run + {ALLOW}, so the" in t.basis and "2.5× their hours" in t.basis, t.basis
    assert "each charged 01:00:00 walltime + 3 min" in t.basis, t.basis


# ---- a swarm ---------------------------------------------------------------------------------------------------------------

async def test_a_swarms_terms_cap_check_and_confirm_screen_count_the_allowance(tmp_path, monkeypatch):
    from hpc_bridge import confirm, swarm
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import _fake_globus, _ledger
    from tests.test_swarm_phase3 import _ask

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w, agents=2, walltime="01:00:00")
    t = ask.terms
    assert t.worst_case == pytest.approx(2 * 1.05 * t.rate) and t.hours_per_agent == pytest.approx(1.05), t
    assert f"× (1 h walltime + {ALLOW})" in t.basis, t.basis
    with pytest.raises(swarm.SwarmRefusal, match="below its first job's worst case"):
        swarm.terms_for(w.app, agents=2, walltime="01:00:00", cap=2 * t.rate)   # the bare walltime's figure
    row = _ledger().swarm(ask.swarm.swarm_id)
    screen = _flat(re.sub(r"[│╭╮╰╯─]", " ", confirm._plain(confirm._terms_screen(row["id"], row, t.model_dump(
        mode="json")))))
    assert f"1 h walltime + {ALLOW}" in screen, screen


# ---- review round 1 (C1): every "the latest it can bill to" counts the allowance -------------------------------------
# BlockLeft.bill_until is "the latest it can bill to": the reviewer's probes, made tests (red on d935fa77).

def _epoch(iso: str) -> float:
    import calendar

    return float(calendar.timegm(time.strptime(iso, "%Y-%m-%dT%H:%M:%SZ")))


@pytest.mark.slow
async def test_a_facility_campaigns_block_bills_until_its_walltime_and_the_allowance(tmp_path, monkeypatch):
    from hpc_bridge import ledger_session, resources, server
    from tests.test_campaign_phase3b import JOB, _opened, _polaris, _rows, _until_done

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    b = await _rows(app, cid, n=3)
    assert (await _until_done(app, b.batch_id)).phase == "done"
    r = await server._cancel(app, cid, "drain")
    left = next(x for x in r.blocks_left if x.job_id == JOB)
    led = ledger_session.ledger_of(app)
    wall = float(led.campaign(cid)["walltime_s"])
    first = min(float(t["started_at"]) for bb in led.campaign_batches(cid) for t in led.tasks(bb["id"])
                if t.get("job_id") == JOB and t.get("started_at"))
    assert abs(_epoch(left.bill_until) - (first + wall + resources.CHARGE_ALLOWANCE_S)) <= 1.0, left


@pytest.mark.slow
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_batchs_block_and_the_one_it_moved_on_from_bill_until_their_end_and_the_allowance(
        kind, tmp_path, monkeypatch, rows_quick):  # noqa: F811
    """The block a batch runs on, and the one before it whose node does not answer: that one may still run something,
    so it is not cancelled, and it is named for as long as the scheduler lists its job."""
    from hpc_bridge import resources, sched_channel
    from hpc_bridge.ledger_session import ledger_of
    from tests.test_counterpart_driver import _batch, _jobs, _until

    node_block.quick(monkeypatch, tmp_path)
    w, bid, native = await _next_block_due(kind, tmp_path)
    q, driver = w.app.batches[bid], w.app.shapes["compute"].block.driver

    def named():
        [mine] = [b for b in q.backend.blocks_left(w.app, q, ledger_of(w.app).batch(bid)) if b.job_id == native]
        end = sched_channel._now() + driver.remaining_s()
        assert abs(_epoch(mine.bill_until) - (end + resources.CHARGE_ALLOWANCE_S)) <= 2.0, mine
        return mine

    assert 0 < driver.remaining_s() <= 60 and "stop_endpoint() releases it" in named().how_to_end
    w.exchange.dead.update(w.exchange.nodes)
    await _batch(w, batch_id=bid, confirm_spend=True)
    await _until(w, bid, lambda _got: _jobs(w) == 2)
    assert w.app.shapes["compute"].block.driver is not driver
    assert "the block before" in named().how_to_end


def test_a_job_and_a_swarms_job_bill_until_their_deadline_and_the_allowance(tmp_path):
    from hpc_bridge import sched_channel, sched_jobs, swarm_nodes
    from hpc_bridge.ledger import Ledger, Owner

    deadline = 1_800_000_000.0
    assert sched_jobs.job_bill_until(deadline) == sched_channel.iso_utc(deadline + 180) and sched_jobs.job_bill_until(None) is None
    (row,) = sched_jobs._left([{"id": "job-aaaaaaaaaaaa", "native_id": "77", "deadline": deadline, "state": "running",
                                "worst_case": 1.0, "unit": "node-hours"}])
    assert row.bill_until == sched_channel.iso_utc(deadline + 180), row
    led = Ledger.open(tmp_path)
    led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=50.0,
                     deadline=deadline, approved_by="s1", owner=Owner.here())
    led.reserve_job("env-0123456789ab", "job-bbbbbbbbbbbb", session="s1", worst_case=1.0, native_id="88",
                    deadline=deadline, source="swarm")
    sid = led.ask_swarm("swm-0123456789ab", facility="f", endpoint_id="ep", root_id=None, coordinator="c", identity="i",
                        terms={}, digest="d", owner=Owner.here())["id"]
    led.update_swarm(sid, job_id="job-bbbbbbbbbbbb")
    (sw,) = swarm_nodes._left(led, led.swarm(sid))
    assert sw.bill_until == sched_channel.iso_utc(deadline + 180), sw


def test_an_earlier_sessions_block_is_named_billing_until_its_walltime_and_the_allowance():
    from hpc_bridge import earlier
    from hpc_bridge.context import EarlierBlock
    from hpc_bridge.notices.stop import _UNTIL_WHY

    b = EarlierBlock(endpoint_id="e1", request="1", facility="f", partition="debug", account=None, uec_hash=None,
                     scheduler="slurm", job="99", up_at=time.time() - 600, confirmed_at=time.time() - 600,
                     walltime_s=1800.0, mep=True)
    left = earlier._left(b)
    assert left.until - left.ends_by == pytest.approx(180.0), left    # it can no longer run at ends_by; bills to until
    assert ALLOW in _UNTIL_WHY["earlier"], _UNTIL_WHY


def test_the_live_runners_job_price_counts_the_allowance():
    import sys
    from pathlib import Path
    from types import SimpleNamespace as NS

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # `live` is a top-level folder, beside src/
    from live import steward_checks

    terms = NS(walltime="00:03:00", nodes=1, partition=None, worst_case=0.1, unit="node-hours", cores_per_node=1,
               whole_node=False, gpus_per_node=0)
    price = steward_checks.job_price(terms, "node-hours", NS(partitions=None, allocation_units=None))
    assert price is not None and price.worst == pytest.approx(0.1) and price.node_hours == pytest.approx(0.1), price


# ---- review round 2 (C1): "can it still RUN?" keeps the walltime alone -------------------------------------------------
# `Presumed.until` is the latest the presumed block can BILL to (its walltime's end and the allowance); whether a block
# that answers is that one reads when it can still RUN. The reviewer's probes, made tests (red on 8e285e28 and
# d935fa77, green on origin/main and here).

def _presumed_past_its_walltime(app, rt):
    """The block's walltime (30 min) ended 10 s ago; its idle bound (last activity + idle window + 65 s) is 45 s ahead
    — so its `Presumed.until` reaches past the walltime's end, into the allowance."""
    rt.user_endpoint_config["walltime"] = "00:30:00"
    now = time.monotonic()
    rt.block.since = now - 1800 - 10
    rt.block.warm_confirmed_at = now - (app.profile.max_idletime_s + 20)
    return now


@pytest.mark.parametrize(("old", "new"), [(None, None), (None, "202")], ids=["no-ids", "old-id-unknown"])
async def test_a_block_answering_after_the_presumed_ones_walltime_is_a_new_block(old, new):
    from hpc_bridge.server import _ensure_endpoint_up, _run_shell
    from tests.test_reap_reask import _job, _warm_app

    app, rt, runner = await _warm_app(job=old)
    now = _presumed_past_its_walltime(app, rt)
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"
    runner._canary = _job(new)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    assert rt.block.since > now - 1, (now - rt.block.since)        # dated from its answer, never the old block's age
    out = await _run_shell(app, "true")
    assert out.phase == "complete", out.notice


async def test_a_fresh_block_after_a_yes_is_never_refused_for_a_walltime_it_has_not_reached():
    from hpc_bridge.server import _ensure_endpoint_up, _run_shell
    from tests.test_reap_reask import _job, _warm_app

    app, rt, runner = await _warm_app(job=None)
    _presumed_past_its_walltime(app, rt)
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"
    runner._canary = _job(None)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    out = await _run_shell(app, "true")
    assert out.phase == "complete" and "reached its walltime" not in (out.notice or ""), out.notice
