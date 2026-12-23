"""The session's spend, read from its ledger rows (hpc_bridge.spend_view; the one spend system, step 4: vault
`Planned/One spend system.md` §6).

`session_spend` is the billed figures of what this session's yeses started, on every facility it was bound to, in the
unit each allocation counts in (the user's D3: one unit per answer, never added across units) — a running row's the
larger of the scheduler's reading and its clock (D4), said so beside it. It outlives a stop, a re-bind and a reaped
block, and falls back to the in-memory clock where no ledger can be read."""
from __future__ import annotations

import json
import re
import time
from dataclasses import replace

import pytest

from hpc_bridge import batch, display, governance, sched_channel, server, spend_view, warmth
from hpc_bridge.context import FacilityContext
from hpc_bridge.ledger import Ledger, LedgerError, Owner, job_hold
from hpc_bridge.models import AllocationUnits, PartitionShape, ShellOutcome
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import (  # noqa: F401 - the fixtures
    _app,
    _block_in_envelope,
    _confirmed,
    _reservation,
    pbs,
    world,
)
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_block_budget import _block, _rows
from tests.test_mep_stop_names_block import _age, _attached

pytestmark = _phase2a_marks

# Delta's shape: a GPU partition whose billing is a thousand to the allocation's GPU-hour
GPU = PartitionShape(name="gpuA", kind="whole_node", cores=64, gpus=4, billing={"gpu": 1000.0})


def _said(app) -> dict:
    """What an answer says of the session's spend, as the agent reads it: the tool boundary (calls._fills_spend)."""
    spend_view.write_clocks(app)
    out = spend_view.with_session_spend(app, ShellOutcome(phase="complete", block_state="warm"))
    return {k: v for k, v in json.loads(out.model_dump_json()).items() if k.startswith("session_spend")}


def _held(app, s: float) -> None:
    """The block up now has held its nodes `s` seconds longer."""
    app.shapes["compute"].warm_since -= s


def _row(app, *, unit: str = "node-hours", facility: str | None = None, charged: float = 1.0, session: str | None = None,
         source: str = "submit_job", n: int = 0, **fields) -> str:
    """One of the session's rows on `facility`, ended, `charged` in `unit` by the scheduler's accounting."""
    led = batch.ledger_of(app)
    eid, jid = f"env-{n:012x}", f"job-{n:012x}"
    led.add_envelope(eid, facility=facility or app.machine, account=None, unit=unit, cap=100.0, deadline=4e9,
                     approved_by=session or app.session_token, owner=Owner.here())
    led.reserve_job(eid, jid, session=session or app.session_token, worst_case=5.0, rate=1.0, walltime_s=3600,
                    source=source, native_id=str(1000 + n), **fields)
    led.update_job(jid, state="done", charged=charged, committed=0.0, meter_source="sacct", metered_at=time.time())
    return jid


# ---- D3: the allocation's own unit, and never one figure of two units -----------------------------------------------

async def test_a_blocks_spend_is_in_the_unit_its_terms_named(tmp_path, monkeypatch):
    """Delta: the terms say GPU-hours, so `session_spend_unit` does — and the budget, as its answer states it. The
    terms' node-hours bound stays beside them."""
    from tests.test_campaign_phase3a import _world

    app = _world(tmp_path, partitions=(GPU,)).app
    app.facility.profile = replace(app.facility.profile, allocation_units=AllocationUnits(billing_per_unit=1000,
                                                                                          gpu="GPU-hours"))
    asked = await _block(app, yes=False, partition="gpuA", nodes=1, whole_node=True)
    assert (asked.envelope.unit, asked.envelope.cap) == ("GPU-hours", pytest.approx(4.2)), asked.envelope   # 4 × 1.05 h
    assert asked.block.charge_unit == "GPU-hours" and asked.block.max_node_hours == pytest.approx(1.05), asked.block
    await _block(app, partition="gpuA", nodes=1, whole_node=True)
    [row] = _rows(app)
    assert (row["own_unit"], row["own_rate"]) == ("GPU-hours", pytest.approx(0.001)), row
    _held(app, 1800)
    said = _said(app)
    assert said["session_spend_unit"] == "GPU-hours", said
    assert said["session_spend"] == pytest.approx(2.0, abs=0.01), said                 # 0.5 h of 4 GPUs


@pytest.mark.parametrize("unit,label", [("GPU-hours", "GPU-hours"), ("SU", "SU"), ("node-hours", "NH"),
                                        ("billing units", "billing units")])
def test_every_unit_reads_as_one_in_the_plugins_summary_line(unit, label):
    """display.py puts a unit in a terminal line only when it reads as a unit's name; hooks/answer.ts holds the same."""
    out = ShellOutcome(phase="complete", block_state="warm", session_spend=1.5, session_spend_unit=unit)
    assert display._spend(out) == f"session 1.5 {label}"


def test_two_facilities_that_bill_in_two_units_are_two_figures(world):  # noqa: F811
    """1000 billing units of Delta's are 1 GPU-hour, beside 2.5 node-hours elsewhere: never 3.5 of anything. The
    figure is the bound facility's; the other's is beside it."""
    app = world.app
    _row(app, unit="billing units", facility="delta", charged=1000.0, n=1, own_unit="GPU-hours", own_rate=0.001)
    _row(app, unit="node-hours", facility=app.machine, charged=2.5, n=2)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(2.5), "node-hours"), said
    assert said["session_spend_other"] == {"GPU-hours": pytest.approx(1.0)}, said
    app.machine = "delta"                                              # bound there: its own unit leads
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(1.0), "GPU-hours"), said
    assert said["session_spend_other"] == {"node-hours": pytest.approx(2.5)}, said


def test_one_unit_on_two_facilities_is_one_figure(world):  # noqa: F811
    """The sum of node-hours is node-hours, whichever machines held them."""
    _row(world.app, facility="polaris", charged=1.25, n=1)
    _row(world.app, facility="aurora", charged=0.5, n=2)
    said = _said(world.app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(1.75), "node-hours"), said
    assert "session_spend_other" not in said, said


# ---- the ledger's rows, of every kind and channel ---------------------------------------------------------------------

async def test_the_session_spend_is_its_ledgered_rows(world, tmp_path):  # noqa: F811
    """A Slurm job read by the meter, a swarm's job of this server, and a campaign's block: each counted once. Another
    session's row is not this one's."""
    app = world.app
    job = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    world.sched.set(job.job.native_id, state="COMPLETED", elapsed=1800, billing=4)
    await server._status(app, job.job.job_id)
    _row(app, unit="billing units", charged=3.0, n=1, source="campaign")
    _row(app, unit="billing units", charged=50.0, n=2, session="another-session")
    led = batch.ledger_of(app)
    assert _said(app)["session_spend"] == pytest.approx(5.0)            # 4/h × 0.5 h, and the campaign's 3
    figures = [float(r["charged"]) for r in led.session_rows(app.session_token, [])]
    assert _said(app)["session_spend"] == pytest.approx(sum(figures)), figures


async def test_a_pbs_jobs_node_hours_are_the_sessions(pbs):  # noqa: F811
    """qstat's own reading, through the meter, on a queue with charge weights."""
    app = pbs.app
    job = await _confirmed(app, command="sleep 3600", partition="workq", envelope={"cap": 20})
    pbs.sched.set(job.job.native_id.split(".")[0], state="COMPLETED", elapsed=900)
    read = (await server._status(app, job.job.job_id)).job
    assert _said(app)["session_spend"] == pytest.approx(read.billed) and read.billed == pytest.approx(1.0), read


async def test_a_facility_endpoints_block_bills_by_its_clock_and_its_row_says_the_same(monkeypatch):
    """No scheduler can be read through a facility endpoint: the clock is the evidence, and the row holds it."""
    app, _runner = await _attached(monkeypatch)
    assert (await _block(app, partition=None, wall=None)).status == "up"
    _held(app, 900)
    said = _said(app)
    assert (said["session_spend_unit"], said["session_spend_basis"]) == ("node-hours", "clock"), said
    [row] = _rows(app)
    assert said["session_spend"] == pytest.approx(row["clock_h"], abs=1e-3) == pytest.approx(0.25, abs=1e-3), row


# ---- D4: the larger of the scheduler's reading and the clock ------------------------------------------------------------

@pytest.mark.parametrize("charged,clock_h,billed,basis", [
    (1.0, 0.5, 2.0, "clock"),         # 0.5 h at 4/h: the accounting lags
    (3.0, 0.5, 3.0, "scheduler"),     # its accounting is ahead: a start-up our clock never saw
])
async def test_a_running_blocks_figure_is_the_larger_and_says_which(world, charged, clock_h, billed, basis):  # noqa: F811
    app = world.app
    await _block(app)
    [row] = _rows(app)
    led = batch.ledger_of(app)
    now = sched_channel._now()
    led.update_job(row["id"], state="running", native_id="77", charged=charged, committed=1.0, meter_source="sacct",
                   metered_at=now, clock_h=clock_h, clock_at=None)
    clock = app.block_clocks[row["id"]]
    clock.hours, clock.settled = clock_h, True                          # (its row is as set here)
    app.shapes["compute"].warm_since = None
    said = _said(app)
    assert (said["session_spend"], said["session_spend_basis"]) == (pytest.approx(billed, abs=0.01), basis), said


# ---- it outlives the block, the binding and the endpoint ----------------------------------------------------------------

async def _ran(app) -> str:
    """A block up, its clock at a quarter of an hour (1 billing unit at 4/h). Its row's id."""
    assert (await _block(app)).status == "up"
    rid = _rows(app)[-1]["id"]
    _held(app, 900)
    assert _said(app)["session_spend"] == pytest.approx(1.0, abs=0.01)
    return rid


@pytest.mark.parametrize("how", ["stop", "rebind", "reaped"])
async def test_the_figure_outlives_a_stop_a_rebind_and_a_reaped_block(world, how):  # noqa: F811
    app = world.app
    rid = await _ran(app)
    if how == "stop":
        assert (await server._stop_endpoint(app)).status == "down"
    elif how == "rebind":
        warmth._drop_all_shapes(app, bank=True)
        app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine="elsewhere"), default=True)
    else:
        warmth._mark_reaped(app, app.shapes["compute"], "it idled out", None)
    said = _said(app)
    assert said["session_spend"] == pytest.approx(1.0, abs=0.02) and said["session_spend_unit"] == "billing units", said
    again = _said(app)
    assert again["session_spend"] == pytest.approx(said["session_spend"], abs=1e-3), (said, again)   # nor counted twice
    row = batch.ledger_of(app).job(rid)
    assert float(row["charged"] or 0) or float(row["clock_h"] or 0), row


@pytest.mark.parametrize("read", [False, True])
async def test_a_block_that_idled_out_unseen_is_not_billed_to_its_walltime(world, monkeypatch, read):  # noqa: F811
    """The accounting last read it running (`read`), and nobody looked for five hours: what is counted until it is read
    again ends when the block did, never at its walltime (16 of 4/h × 4 h), and the reading that follows never lowers
    the figure by hours nobody held."""
    app = world.app
    await _block(app, wall="04:00:00")
    uep = f"/home/u/.globus_compute/uep.{app.state.endpoint_id}.0123/submit_scripts"
    t0 = sched_channel._now()
    job = world.sched.add_job(name="parsl.slurm.1", state="RUNNING", elapsed=300, timelimit_min=240, billing=4,
                              stdout=f"{uep}/parsl.slurm.1.submit.stdout")
    rt, now = app.shapes["compute"], time.monotonic()
    rt.block.job, rt.block.since, rt.block.warm_confirmed_at, rt.warm_since = job, now, now, now
    _age(rt, 300)
    spend_view.write_clocks(app)
    if read:
        await governance.tick(app)
    world.sched.set(job, state="COMPLETED", elapsed=900)                    # idle-released: 1.0
    monkeypatch.setattr(sched_channel, "_now", lambda: t0 + 5 * 3600)
    _age(rt, 5 * 3600)
    assert (await server._run_shell(app, "true")).phase == "needs_confirmation"
    assert _said(app)["session_spend"] <= 2.0, _said(app)
    await governance.tick(app)
    assert _said(app)["session_spend"] == pytest.approx(1.0, abs=0.01)


@pytest.mark.parametrize("how,jobs,charged", [("stop", 1, 1.0), ("stop", 2, 4.2), ("teardown", 1, 4.2)])
async def test_a_block_that_ran_with_no_worker_answering_is_never_free(world, monkeypatch, how, jobs, charged):  # noqa: F811
    """Its job ran 15 minutes (1.0) and the release cancelled it. One job: the accounting says what it billed — or, with
    the endpoint gone before it is read, its worst case stands. Two, and nothing says which was its own: its worst
    case. (It had been "no block came of it", charged 0.)"""
    _out, blk = await _block_in_envelope(world, monkeypatch, linked=False)
    uep = f"/home/u/.globus_compute/uep.{world.app.state.endpoint_id}.0123/submit_scripts"
    for _ in range(jobs - 1):
        world.sched.add_job(name="parsl.slurm.1", state="RUNNING", elapsed=900, timelimit_min=60, billing=4,
                            stdout=f"{uep}/parsl.slurm.1.submit.stdout")
    act = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    assert (await act(world.app, jobs="cancel")).status == "down"
    spend_view.write_clocks(world.app)
    row = _reservation(world)
    assert row["state"] != "refused" and job_hold(row) == pytest.approx(charged, abs=0.01), row
    assert row["native_id"] == (blk if jobs == 1 else None), row


async def test_the_next_block_adds_to_the_last_ones_figure(world):  # noqa: F811
    app = world.app
    await _ran(app)
    await server._stop_endpoint(app)
    assert (await _block(app)).status == "up"
    _held(app, 1800)
    assert _said(app)["session_spend"] == pytest.approx(3.0, abs=0.02)     # 0.25 h and 0.5 h at 4/h


# ---- where no ledger can be read --------------------------------------------------------------------------------------

async def test_a_ledger_that_cannot_be_read_leaves_the_clocks_own_figure(world, monkeypatch):  # noqa: F811
    """Another process holds it, or it went: the answer is never lost, and the block is never said to be free."""
    app = world.app
    await _ran(app)

    def held(*_a, **_k):
        raise LedgerError("another hpc-bridge process holds the ledger")

    monkeypatch.setattr(batch, "ledger_if_any", held)
    said = _said(app)
    assert (said["session_spend_unit"], said["session_spend_basis"]) == ("node-hours", "clock"), said
    assert said["session_spend"] == pytest.approx(0.25, abs=0.01), said


async def test_a_session_with_no_ledger_makes_none_to_say_its_spend(world):  # noqa: F811
    from hpc_bridge.state import _state_dir

    said = _said(world.app)
    assert said["session_spend"] == 0.0 and not (_state_dir() / "ledger.sqlite3").exists(), said


# ---- a set charge factor --------------------------------------------------------------------------------------------------

async def test_a_set_charge_factor_prices_the_blocks_hours_as_it_always_did(world):  # noqa: F811
    app = world.app
    app.charge_factor = 2.0
    await _block(app)
    _held(app, 900)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(0.5, abs=0.01), "billing units"), said


def test_the_bill_in_words_keeps_each_unit_apart():
    bill = spend_view.Bill("GPU-hours")
    bill.add("GPU-hours", 0.53, "scheduler")
    bill.add("node-hours", 1.2, "clock")
    assert re.fullmatch(r"≈ 0\.53 GPU-hours and ≈ 1\.2\d* node-hours", bill.words()), bill.words()
    assert bill.basis == {"GPU-hours": "scheduler", "node-hours": "clock"}


def test_a_ledger_reopened_by_the_next_server_is_not_this_sessions(world):  # noqa: F811
    """`session_spend` is this session's: what an earlier one billed stays in the ledger, under its own token."""
    _row(world.app, charged=9.0, session="an-earlier-server", n=3)
    assert Ledger.open().job("job-000000000003") is not None and _said(world.app)["session_spend"] == 0.0


async def test_a_swarm_its_user_confirmed_here_is_in_the_sessions_spend(tmp_path, monkeypatch):
    """A swarm's row stands under the swarm's own id, not the session's: it is the session's all the same while this
    server runs it — by its job's clock (nothing of the swarm reads the accounting while its nodes answer)."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import _fake_globus
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _running(w, g, monkeypatch)
    [row] = [j for j in batch.ledger_of(w.app).jobs() if j["source"] == "swarm"]
    batch.ledger_of(w.app).update_job(row["id"], state="done", charged=1.5, committed=0.0, meter_source="qstat")
    said = _said(w.app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(1.5), "billing units"), (said, row)
