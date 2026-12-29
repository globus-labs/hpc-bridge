"""The session's spend, read from its ledger rows (hpc_bridge.spend_view; the one spend system, step 4: vault
`Planned/One spend system.md` §6).

`session_spend` is the billed figures of what this session's yeses started, on every facility it was bound to, in the
unit each allocation counts in (the user's D3: one unit per answer, never added across units) — a running row's the
larger of the scheduler's reading and its clock (D4), said so beside it. It outlives a stop, a re-bind and a reaped
block, and falls back to the in-memory clock where no ledger can be read."""
from __future__ import annotations

import json
import os
import re
import time
from dataclasses import replace

import pytest

from hpc_bridge import (
    cost,
    counterpart_driver,
    display,
    governance,
    ledger_session,
    meter,
    sched_channel,
    server,
    spend_view,
    stopping,
    warmth,
)
from hpc_bridge.context import BlockClock, FacilityContext
from hpc_bridge.core import Core
from hpc_bridge.facility import remote
from hpc_bridge.ledger import (
    JOB_LIVE,
    Ledger,
    LedgerBusy,
    LedgerError,
    NetworkFilesystemError,
    Owner,
    envelope_hold,
    job_hold,
)
from hpc_bridge.models import AllocationUnits, EndpointStatus, PartitionShape, ShellOutcome
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.support import node_block
from tests.support.node_block import node_jobs  # noqa: F401 - a fixture
from tests.test_batch_phase2a import (  # noqa: F401 - the fixtures
    _app,
    _confirmed,
    _new_session,
    _submit,
    pbs,
    world,
)
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_counterpart_driver import _deletes
from tests.test_mep_stop_names_block import _TIMEOUT, _age, _attached, _ok

pytestmark = _phase2a_marks

# Delta's shape: a GPU partition whose billing is a thousand to the allocation's GPU-hour
GPU = PartitionShape(name="gpuA", kind="whole_node", cores=64, gpus=4, billing={"gpu": 1000.0})


def _gpu_sched(root) -> FakeSched:
    """A scheduler that bills a node of `GPU` as its accounting does: 4000 units an hour."""
    return FakeSched(root, cores_per_node=4000)


def _said(app) -> dict:
    """What an answer says of the session's spend, as the agent reads it: the tool boundary (calls._fills_spend)."""
    spend_view.write_clocks(app)
    out = spend_view.with_session_spend(app, ShellOutcome(phase="complete", block_state="warm"))
    return {k: v for k, v in json.loads(out.model_dump_json()).items() if k.startswith("session_spend")}


async def _block(app, *, yes: bool = True, partition: str | None = "main", wall: str | None = "01:00:00", **kw):
    """`ensure_endpoint_up` of a compute block: on `main`, one hour — 4 billing units an hour, 4.2 with the 3 minutes a
    facility may bill past its walltime."""
    if wall is not None:
        server._shape_runtime(app, "compute").user_endpoint_config["walltime"] = wall
    return await server._ensure_endpoint_up(app, "compute", partition=partition, confirm_spend=yes, **kw)


def _rows(app) -> list[dict]:
    return [j for j in ledger_session.ledger_of(app).jobs() if j["source"] == "pool_block"]


async def _up(w, **kw):
    """The user's yes to a block, its job running and its node up: `ensure_endpoint_up`'s answer."""
    st = await node_block.came_up(w, await _block(w.app, **kw))
    assert st.status == "up", st
    return st


def _held(app, s: float) -> None:
    """The block up now has held its nodes `s` seconds longer."""
    app.shapes["compute"].warm_since -= s


async def _read(w, job: str, seconds: float, *, billing: float = 4) -> None:
    """The scheduler says that block `job` has run `seconds` so far, at `billing` units an hour, and the meter reads it."""
    w.sched.set(job, start_time=w.clock.t - seconds)
    node_block.ran(w, job, seconds, billing=billing)
    await governance.tick(w.app)


def _starts_unheard(w, job: str, seconds: float = 900) -> None:
    """Block `job` has run `seconds`, and no node of it has said a word."""
    w.sched.set(job, state="RUNNING", start_time=w.clock.t - seconds, elapsed=seconds, billing=4)


def _row(app, *, unit: str = "node-hours", facility: str | None = None, charged: float = 1.0, session: str | None = None,
         source: str = "submit_job", n: int = 0, rate: float = 1.0) -> str:
    """One of the session's rows on `facility`, ended, `charged` in `unit` by the scheduler's accounting."""
    led = ledger_session.ledger_of(app)
    eid, jid = f"env-{n:012x}", f"job-{n:012x}"
    led.add_envelope(eid, facility=facility or app.machine, account=None, unit=unit, cap=100.0, deadline=4e9,
                     approved_by=session or app.session_token, owner=Owner.here())
    led.reserve_job(eid, jid, session=session or app.session_token, worst_case=5.0, rate=rate, walltime_s=3600,
                    source=source, native_id=str(1000 + n))
    led.update_job(jid, state="done", charged=charged, committed=0.0, meter_source="sacct", metered_at=time.time())
    return jid


# ---- D3: the allocation's own unit, and never one figure of two units -----------------------------------------------

async def test_a_blocks_spend_is_in_the_unit_its_terms_named(tmp_path, node_jobs):  # noqa: F811
    """Delta: the terms say GPU-hours, so `session_spend_unit` does — and the budget, as its answer states it. The
    terms' node-hours bound stays beside them."""
    app = _app(tmp_path, _gpu_sched(tmp_path / "sched"), partitions=[GPU])
    app.facility.allocation_units = AllocationUnits(billing_per_unit=1000, gpu="GPU-hours")
    app.facility.block_size = remote.SlurmFacility(remote.MachineProfile(
        name="fakehpc", endpoint_name="hpc-bridge-fakehpc", env_setup="true", interface="eth0", partition="gpuA",
        account="", worker_init="true", partitions=(GPU,)), cli=None).block_size          # a size is asked for below
    asked = await _block(app, yes=False, partition="gpuA", nodes=1, whole_node=True)
    assert (asked.envelope.unit, asked.envelope.cap) == ("GPU-hours", pytest.approx(4.2)), asked.envelope   # 4 × 1.05 h
    assert asked.block.charge_unit == "GPU-hours" and asked.block.max_node_hours == pytest.approx(1.05), asked.block
    await _up(app.test_world, partition="gpuA", nodes=1, whole_node=True)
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


async def test_a_block_on_each_of_two_facilities_is_two_figures_and_the_calls_own_leads(tmp_path, node_jobs):  # noqa: F811
    """One session on two facilities, a block confirmed on each: half an hour at 4 billing units an hour on one, a
    quarter of an hour of 4 GPUs on the other, whose allocation counts GPU-hours. An answer's figure is its own
    facility's; the other's is beside it, never added."""
    worlds: list = []
    for name in ("anvil", "delta"):
        (tmp_path / name).mkdir()
        sched = _gpu_sched if name == "delta" else FakeSched
        app = _app(tmp_path / name, sched(tmp_path / name / "sched"),
                   exchange=worlds[0].exchange if worlds else None)
        app.machine, app.state.endpoint_id = name, f"ep-{name}"
        worlds.append(app.test_world)
    anvil, delta = worlds
    session, logins = anvil.app, {f"ep-{w.app.machine}": w.login for w in worlds}
    session.runner_factory = lambda eid, user_endpoint_config=None, **_kw: logins[eid]
    anvil.app, delta.app = session.on(session.here), session.on(session.facility_manager.bind(delta.app.here))
    delta.app.facility.partitions = [GPU]
    delta.app.facility.allocation_units = AllocationUnits(billing_per_unit=1000, gpu="GPU-hours")
    blocks = [(anvil, "main", 2.0, "billing units"), (delta, "gpuA", 1.0, "GPU-hours")]
    for w, partition, spent, _unit in blocks:
        await _up(w, partition=partition)
        _held(w.app, 3600 * spent / 4)
    for (w, partition, spent, unit), (_, _, others, other) in zip(blocks, reversed(blocks), strict=True):
        out = await _block(w.app, partition=partition)                 # a poll of the block up there
        assert (out.session_spend, out.session_spend_unit) == (pytest.approx(spent, abs=0.05), unit), out
        assert out.session_spend_other == {other: pytest.approx(others, abs=0.05)}, out


def test_one_unit_on_two_facilities_is_one_figure(world):  # noqa: F811
    """The sum of node-hours is node-hours, whichever machines held them."""
    _row(world.app, facility="polaris", charged=1.25, n=1)
    _row(world.app, facility="aurora", charged=0.5, n=2)
    said = _said(world.app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(1.75), "node-hours"), said
    assert "session_spend_other" not in said, said


# ---- the ledger's rows, of every kind and channel ---------------------------------------------------------------------

async def test_the_session_spend_is_its_ledgered_rows(world, tmp_path):  # noqa: F811
    """A Slurm job read by the meter and a campaign's blocks: each counted once. Another session's row is not this
    one's."""
    app = world.app
    job = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    world.sched.set(job.job.native_id, state="COMPLETED", elapsed=1800, billing=4)
    await server._status(app, job.job.job_id)
    _row(app, unit="billing units", charged=3.0, n=1, source="campaign")
    _row(app, unit="billing units", charged=50.0, n=2, session="another-session")
    led = ledger_session.ledger_of(app)
    assert _said(app)["session_spend"] == pytest.approx(5.0)            # 4/h × 0.5 h, and the campaign's 3
    figures = [float(r["charged"]) for r in led.session_rows(app.session_token, [])]
    assert _said(app)["session_spend"] == pytest.approx(sum(figures)), figures


async def test_a_pbs_jobs_billing_units_are_the_sessions(pbs):  # noqa: F811
    """qstat's own reading, through the meter, on a queue with charge weights: 4 billing units an hour."""
    app = pbs.app
    job = await _confirmed(app, command="sleep 3600", partition="workq", envelope={"cap": 20})
    pbs.sched.set(job.job.native_id.split(".")[0], state="COMPLETED", elapsed=900)
    read = (await server._status(app, job.job.job_id)).job
    said = _said(app)
    assert said["session_spend"] == pytest.approx(read.billed) and read.billed == pytest.approx(1.0), read
    assert (said["session_spend_unit"], said["session_spend_basis"]) == ("billing units", "scheduler"), said


async def test_a_pbs_blocks_spend_is_its_clock_while_it_runs_and_its_stops_reading_after(pbs):  # noqa: F811
    """A compute block on PBS, on the same queue: its clock's 15 minutes while it runs, then the 20 that qstat says the
    job its stop cancelled ran."""
    app = pbs.app
    job = (await _up(pbs, partition="workq")).block_job_id
    _held(app, 900)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"], said["session_spend_basis"]) == (
        pytest.approx(1.0, abs=0.01), "billing units", "clock"), said
    pbs.sched.set(job, start_time=pbs.clock.t - 1200)
    out = await server._stop_endpoint(app)
    assert (out.status, out.session_spend_unit, out.session_spend_basis) == ("down", "billing units", "scheduler"), out
    assert out.session_spend == pytest.approx(4 * 1200 / 3600, abs=0.01), out
    [row] = _rows(app)
    assert (row["state"], row["meter_source"], row["native_id"]) == ("cancelled", "qstat", job), row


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
    await _up(world)
    [row] = _rows(app)
    led = ledger_session.ledger_of(app)
    led.update_job(row["id"], state="running", charged=charged, committed=1.0, meter_source="sacct",
                   metered_at=sched_channel._now(), clock_h=clock_h, clock_at=None)
    clock = app.block_clocks[row["id"]]
    clock.hours, clock.settled = clock_h, True                          # (its row is as set here)
    app.shapes["compute"].warm_since = None
    said = _said(app)
    assert (said["session_spend"], said["session_spend_basis"]) == (pytest.approx(billed, abs=0.01), basis), said


# ---- it outlives the block, the binding and the endpoint ----------------------------------------------------------------

async def _ran(w) -> str:
    """A block up, a quarter of an hour of it (1 billing unit at 4/h) by its clock and by the scheduler. Its row's id."""
    job = (await _up(w)).block_job_id
    rid = _rows(w.app)[-1]["id"]
    _held(w.app, 900)
    assert _said(w.app)["session_spend"] == pytest.approx(1.0, abs=0.01)
    w.sched.set(job, start_time=w.clock.t - 900)
    node_block.ran(w, job, 900, billing=4)
    return rid


@pytest.mark.parametrize("how", ["stop", "rebind", "reaped"])
async def test_the_figure_outlives_a_stop_a_rebind_and_a_reaped_block(world, how):  # noqa: F811
    app = world.app
    rid = await _ran(world)
    if how == "stop":
        assert (await server._stop_endpoint(app)).status == "down"
    elif how == "rebind":
        warmth._drop_all_shapes(app, bank=True)
        app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine="elsewhere"), default=True)
    else:
        await node_block.ended(world)
    said = _said(app)
    assert said["session_spend"] == pytest.approx(1.0, abs=0.02) and said["session_spend_unit"] == "billing units", said
    again = _said(app)
    assert again["session_spend"] == pytest.approx(said["session_spend"], abs=1e-3), (said, again)   # nor counted twice
    row = ledger_session.ledger_of(app).job(rid)
    assert float(row["charged"] or 0) or float(row["clock_h"] or 0), row


@pytest.mark.parametrize("read", [False, True])
async def test_a_block_that_idled_out_unseen_is_not_billed_to_its_walltime(world, monkeypatch, read):  # noqa: F811
    """The accounting last read it running (`read`), and nobody looked for five hours: what is counted until it is read
    again ends when the block did, never at its walltime (16 of 4/h × 4 h), and the reading that follows never lowers
    the figure by hours nobody held."""
    app = world.app
    job = (await _up(world, wall="04:00:00")).block_job_id
    rt = app.shapes["compute"]
    _age(rt, 300)
    spend_view.write_clocks(app)
    if read:
        await _read(world, job, 300)
    began = world.clock.t - 300
    world.sched.set(job, start_time=began)
    world.exchange.dead.update(world.exchange.nodes)
    world.sched.set(job, state="COMPLETED", end_time=began + 900)                    # idle-released: 1.0
    node_block.ran(world, job, 900, billing=4)
    world.clock.advance(5 * 3600)
    monkeypatch.setattr(sched_channel, "_now", lambda: world.clock.t)
    _age(rt, 5 * 3600)
    assert (await _block(app, yes=False, wall="04:00:00")).status == "needs_confirmation"
    assert _said(app)["session_spend"] <= 2.0, _said(app)
    await governance.tick(app)
    assert _said(app)["session_spend"] == pytest.approx(1.0, abs=0.01)


@pytest.mark.parametrize("how", ["stop", "teardown"])
async def test_a_block_that_ran_with_no_node_answering_is_never_free(world, how):  # noqa: F811
    """Its job ran 15 minutes (1.0) and the stop cancelled it: the accounting says what it billed, a teardown's before
    the login node is out of reach."""
    app = world.app
    _deletes(world)
    job = (await _block(app)).block_job_id
    _starts_unheard(world, job)
    act = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    out = await act(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(1.0, abs=0.01),
                                                                       "scheduler"), out
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, pytest.approx(1.0, abs=0.01))], _rows(app)


async def test_jobs_cancelled_before_they_ran_bill_nothing(world):  # noqa: F811
    """A yes, and another for a block of other terms, which cancels the first one's job; then a stop."""
    app = world.app
    waiting = [(await _block(app)).block_job_id]
    await _block(app, partition="shared", yes=False)
    waiting.append((await _block(app, partition="shared")).block_job_id)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    await governance.tick(app)
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, 0.0) for job in waiting], _rows(app)
    assert len(set(waiting)) == 2 and _said(app)["session_spend"] == 0.0


async def test_a_stop_that_could_not_confirm_loses_nothing_of_the_next_ones_figure(world, monkeypatch):  # noqa: F811
    """The first stop let go of the block with its cancel unconfirmed; the second one's cancelled its job."""
    app = world.app
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.5)               # how long it waits for the job to go
    await _ran(world)
    [row] = _rows(app)
    world.sched.knob(down=["scancel"])
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    assert [job_hold(r) for r in _rows(app)] == [pytest.approx(4.2)], _rows(app)      # it may run on: held
    world.sched.knob(down=[])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(1.0, abs=0.01),
                                                                       "scheduler"), out
    assert [r["native_id"] for r in _rows(app)] == [row["native_id"]], _rows(app)


# ---- which job was the block's, and what one that never ran, or that no accounting lists, has billed -----------------

async def test_two_blocks_nobody_answered_on_are_each_given_their_own_job(world):  # noqa: F811
    """A CPU block, then a GPU block on another account instead, no node of either heard of. Each yes's job is on its own
    row, at its rate, on its account's budget."""
    app = world.app
    app.facility.partitions = [*app.facility.partitions, GPU]
    app.facility.allocation_units = AllocationUnits(billing_per_unit=1000, gpu="GPU-hours", cpu="CPU-hours")
    cpu = (await _block(app)).block_job_id
    await _block(app, partition="gpuA", account="gpu-acct", yes=False)
    gpu = (await _block(app, partition="gpuA", account="gpu-acct")).block_job_id
    _starts_unheard(world, gpu, 1800)
    world.sched.set(gpu, billing=4000)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_unit) == (pytest.approx(2.0, abs=0.01), "GPU-hours"), out
    assert {r["account"]: (r["native_id"], job_hold(r)) for r in _rows(app)} == {
        None: (cpu, 0.0), "gpu-acct": (gpu, pytest.approx(2000.0, abs=5))}, _rows(app)


async def test_a_block_still_up_after_a_restart_is_counted_on_one_row(world):  # noqa: F811
    """The next server's yes is answered by the block the last one left up: its job is that session's now, whole, and
    the row it had holds nothing."""
    job = (await _up(world)).block_job_id
    await _read(world, job, 600)
    app = _new_session(world)
    w = app.test_world
    assert (await _block(app)).block_job_id == job
    _said(app)
    old, new = _rows(app)
    assert (old["state"], old["native_id"], job_hold(old)) == ("refused", job, 0.0), old
    assert (new["state"] in JOB_LIVE, new["native_id"], job_hold(new)) == (True, job, pytest.approx(4.2)), new
    w.sched.set(job, start_time=w.clock.t - 1800)
    node_block.ran(w, job, 1800, billing=4)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(2.0, abs=0.01),
                                                                       "scheduler"), out
    assert sum(job_hold(r) for r in _rows(app)) == pytest.approx(2.0, abs=0.01), _rows(app)


async def test_a_live_servers_block_stays_on_its_own_row(world):  # noqa: F811
    """Two servers, a block each: the other's row still counts its job, and a stop here neither ends that nor bills it."""
    theirs = (await _up(world)).block_job_id
    app = _new_session(world, owner_gone=False)
    mine = (await _up(app.test_world)).block_job_id
    assert mine != theirs
    await _read(app.test_world, mine, 900)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert out.session_spend == pytest.approx(1.0, abs=0.01), out
    assert world.sched.job(theirs)["state"] == "RUNNING"
    assert [(r["state"] in JOB_LIVE, r["native_id"], job_hold(r)) for r in _rows(app)] == [
        (True, theirs, pytest.approx(4.2)), (False, mine, pytest.approx(1.0, abs=0.01))], _rows(app)


async def _may_have_billed_until_listed(w, job: str, out) -> None:
    """`out`: the stop cancelled block `job` in the queue, and the accounting does not list it. All that is known is that
    it waited when it was last read, and that the queue lists it no more: it may have started in between. So it says and
    holds its worst case, however often it is read, until a reading lists it."""
    app = w.app
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(4.2), "worst_case"), out
    await governance.tick(app)
    [row] = _rows(app)
    assert (row["native_id"], row["state"], job_hold(row)) == (job, "ended", pytest.approx(4.2)), row
    info = governance.envelope_info(app, ledger_session.ledger_of(app).envelope(row["envelope_id"]))
    assert (info.spent, info.spent_worst_case, info.committed) == (pytest.approx(4.2), pytest.approx(4.2), 0.0), info
    w.sched.knob(hide_sacct=[])
    await governance.tick(app)


@pytest.mark.parametrize("listed", [True, False])
async def test_a_job_last_seen_in_the_queue_is_free_once_the_accounting_says_so(world, listed):  # noqa: F811
    """Its job waits, and the user asks what another partition would cost, which ends it, then stops. The accounting may
    list no job that was never eligible to start (`listed`: a later start time, a hold), and the queue none that is
    cancelled."""
    app = world.app
    job = (await _block(app)).block_job_id
    if not listed:
        world.sched.knob(hide_sacct=[job])
    out = await _block(app, partition="shared", yes=False)
    assert (out.status, out.session_spend) == ("needs_confirmation", 0.0 if listed else pytest.approx(4.2)), out
    out = await server._stop_endpoint(app, jobs="cancel")
    if listed:
        assert (out.status, out.session_spend, out.session_spend_basis) == ("down", 0.0, None), out
    else:
        await _may_have_billed_until_listed(world, job, out)
    assert _said(app)["session_spend"] == 0.0
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, 0.0)], _rows(app)


async def test_a_job_that_started_after_it_was_last_seen_waiting_is_never_free(world):  # noqa: F811
    """It started a moment before the stop cancelled it: until the accounting lists it, its worst case."""
    app = world.app
    job = (await _block(app)).block_job_id
    assert (await _block(app)).status == "provisioning"                      # a poll: the scheduler says it waits
    _starts_unheard(world, job, 30)
    world.sched.knob(hide_sacct=[job])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_basis) == (pytest.approx(4.2), "worst_case"), out


async def test_a_job_last_seen_waiting_that_a_stop_could_not_cancel_is_never_free(world, monkeypatch):  # noqa: F811
    """It started since the last poll, and the cancel did not go through: it may bill on, and the accounting does not
    list it. The answer says so, with its worst case."""
    app = world.app
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.5)
    job = (await _block(app)).block_job_id
    assert (await _block(app)).status == "provisioning"
    _starts_unheard(world, job, 30)
    world.sched.knob(hide_sacct=[job], down=["scancel"])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("draining", pytest.approx(4.2), "worst_case"), out
    assert [(r["state"] in JOB_LIVE, job_hold(r)) for r in _rows(app)] == [(True, pytest.approx(4.2))], _rows(app)


@pytest.mark.parametrize("listed", [True, False])
async def test_a_block_cancelled_before_it_started_is_free_once_the_accounting_says_so(world, listed):  # noqa: F811
    """No poll came before the stop, and the accounting may be late to list the job (`listed`). The reading that lists it
    cancelled with no start, the stop's own or a later one, leaves nothing billed and nothing held, and its budget is
    closed."""
    app = world.app
    job = (await _block(app)).block_job_id
    if not listed:
        world.sched.knob(hide_sacct=[job])
    out = await server._stop_endpoint(app, jobs="cancel")
    if listed:
        assert (out.status, out.session_spend, out.session_spend_basis) == ("down", 0.0, None), out
        await governance.tick(app)
    else:
        await _may_have_billed_until_listed(world, job, out)
    assert _said(app)["session_spend"] == 0.0
    assert not ledger_session.ledger_of(app).envelopes(facility=governance.facility_key(app), states=("open", "draining"))
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, 0.0)], _rows(app)


# ---- one block after another, and the budget they share ----------------------------------------------------------------

async def test_every_block_that_ran_on_the_sessions_yeses_is_in_its_spend(world):  # noqa: F811
    """One is killed from outside, one is let go of for a block of other terms, one is stopped: the spend is what the
    scheduler says the three jobs ran, each on one row."""
    app, jobs = world.app, []
    jobs.append((await _up(world)).block_job_id)
    await _read(world, jobs[0], 440)
    await node_block.ended(world, state="CANCELLED")
    jobs.append((await _up(world)).block_job_id)
    await _read(world, jobs[1], 90)
    await _block(app, partition="shared", yes=False)
    jobs.append((await _up(world, partition="shared")).block_job_id)
    await _read(world, jobs[2], 360)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == (
        "down", pytest.approx((440 + 90 + 360) / 3600 * 4, abs=0.01), "scheduler"), out
    assert [r["native_id"] for r in _rows(app)] == jobs and len(set(jobs)) == 3, _rows(app)


async def test_a_yes_adds_its_own_block_alone_whatever_the_accounting_has_yet_to_say(world):  # noqa: F811
    """A budget of the session's jobs, with no room for a block beside its one job. Two blocks that are over are not in
    the accounting yet, so each holds its worst case. The next block's yes adds that block's worst case and no more:
    once they are read, a job still needs a yes of its own."""
    app = world.app
    eid = (await _confirmed(app, envelope={"cap": 8})).envelope.envelope_id
    led = ledger_session.ledger_of(app)
    more = []
    for _ in range(2):
        more.append((await _up(world)).block_job_id)
        await _read(world, more[-1], 90)
        world.sched.knob(hide_sacct=more)
        await node_block.ended(world)
        await governance.tick(app)
    assert {r["envelope_id"] for r in _rows(app)} == {eid}, _rows(app)
    before = led.envelope(eid)["cap"]
    assert (await _block(app, yes=False)).envelope.cap == pytest.approx(before)
    await _up(world)
    held = envelope_hold(led._con, eid)[0]
    assert (before, held) == (pytest.approx(8 + 2 * 4.2), pytest.approx(4 * 4.2)), led.envelope(eid)   # the job, 3 blocks
    assert led.envelope(eid)["cap"] == led.ceiling_share(led.envelope(eid)) == pytest.approx(before + 4.2), held
    out = await _submit(app)
    assert out.reason == "envelope_exhausted" and "8.2 of it by ended jobs" in out.notice and "-" not in re.findall(
        r"; (\S+) is left", out.notice)[0], out.notice
    world.sched.knob(hide_sacct=[])
    await governance.tick(app)
    assert led.envelope(eid)["cap"] == pytest.approx(8 + 2 * 0.1 + 4.2)                 # each block's yes: what it billed
    out = await _submit(app)
    assert (out.phase, out.reason) == ("needs_confirmation", "envelope_exhausted"), out


@pytest.mark.parametrize("why", ["busy", "no walltime"])
async def test_the_block_of_a_yes_with_no_row_is_counted_once(monkeypatch, why):
    """A facility's own endpoint. The first block has its row. The second yes gets none (the ledger is busy, or nothing
    bounds the block), so its block's hours are the in-memory clock's, beside the first's figure and counted once. (A
    job of hpc-bridge's own that no row counts is never submitted: the test after this one.)"""
    app, _runner = await _attached(monkeypatch)
    assert (await _block(app, partition=None, wall=None)).status == "up"
    _held(app, 360)
    first = await server._stop_endpoint(app)
    assert (first.session_spend_unit, len(_rows(app))) == ("node-hours", 1), first
    if why == "busy":
        def busy(*_a, **_k):
            raise LedgerBusy("another hpc-bridge process holds the ledger")

        monkeypatch.setattr(Ledger, "reserve_job", busy)
    else:
        server._shape_runtime(app, "compute").user_endpoint_config.pop("walltime")
    up = await _block(app, partition=None, wall=None)
    assert up.status == "up" and up.envelope is None, up
    _held(app, 1800)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_basis"]) == (
        pytest.approx(first.session_spend + 0.5, abs=0.01), "clock"), (said, first)
    assert len(_rows(app)) == 1 and _said(app)["session_spend"] == pytest.approx(said["session_spend"], abs=0.01)


@pytest.mark.parametrize("why", ["busy", "no walltime"])
async def test_a_block_no_row_can_count_is_not_submitted(world, monkeypatch, why):  # noqa: F811
    """A block that is a job of hpc-bridge's own: with no row for its yes there is no job, and nothing is billed."""
    app = world.app
    if why == "busy":
        def busy(*_a, **_k):
            raise LedgerBusy("another hpc-bridge process holds the ledger")

        monkeypatch.setattr(Ledger, "reserve_job", busy)
    st = await _block(app, wall="01:00:00" if why == "busy" else None)
    assert st.status != "up" and st.block_job_id is None, st
    assert not world.sched.jobs() and _said(app)["session_spend"] == 0.0, st


async def test_a_block_the_accounting_does_not_list_yet_reads_its_worst_case(world):  # noqa: F811
    """No node of it was heard of, it ran and was cancelled; Slurm's accounting lags. Until a reading lists it, it holds
    its worst case, and the answer says so. (It had read 0, with nothing to say so.)"""
    app = world.app
    first = (await _up(world)).block_job_id
    await _read(world, first, 360)
    await node_block.ended(world)
    second = (await _block(app)).block_job_id
    _starts_unheard(world, second, 1800)
    world.sched.knob(hide_sacct=[second])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(0.4 + 4.2, abs=0.01),
                                                                       "worst_case"), out
    world.sched.knob(hide_sacct=[])
    await governance.tick(app)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_basis"]) == (pytest.approx(2.4, abs=0.01), "scheduler"), said
    assert {r["native_id"]: job_hold(r) for r in _rows(app)} == {first: pytest.approx(0.4, abs=0.01),
                                                                 second: pytest.approx(2.0, abs=0.01)}, _rows(app)


async def test_a_block_no_accounting_will_ever_list_reads_its_worst_case(pbs):  # noqa: F811
    """PBS with no job history: nothing says what a job that is over billed, and no node of this one was heard of."""
    app = pbs.app
    first = (await _up(pbs, partition="workq")).block_job_id
    pbs.sched.set(first, start_time=pbs.clock.t - 360)
    assert (await server._stop_endpoint(app)).session_spend == pytest.approx(0.4, abs=0.01)
    second = (await _block(app, partition="workq")).block_job_id
    _starts_unheard(pbs, second, 1800)
    pbs.sched.knob(no_history=True)
    out = await server._stop_endpoint(app)
    assert (out.status, out.session_spend_basis) == ("down", "worst_case"), out
    [_first, row] = _rows(app)
    assert job_hold(row) == pytest.approx(float(row["worst_case"])) and out.session_spend == pytest.approx(
        0.4 + job_hold(row), abs=0.01), (out, row)


async def test_what_a_block_may_have_billed_keeps_its_room_until_it_is_read(world):  # noqa: F811
    """Two blocks were admitted inside an envelope of the session's jobs, whose cap each yes raised for its block alone.
    Both are over and not in the accounting yet, so each holds its worst case there: the operator's ceiling counts them,
    and the cap is what was approved. Once they are read, their room is the envelope's again."""
    app = world.app
    eid = (await _confirmed(app, envelope={"cap": 9})).envelope.envelope_id
    more: list[str] = []
    for _ in range(2):
        more.append((await _up(world)).block_job_id)
        await _read(world, more[-1], 90)
        world.sched.knob(hide_sacct=more)
        await node_block.ended(world)
        await governance.tick(app)
    led = ledger_session.ledger_of(app)
    assert [(r["envelope_id"], r["native_id"]) for r in _rows(app)] == [(eid, job) for job in more], _rows(app)

    def cap_and_share() -> tuple[float, float]:
        e = led.envelope(eid)
        return e["cap"], led.ceiling_share(e)

    capped, held = led.envelope(eid)["cap"], pytest.approx(3 * 4.2, abs=0.01)     # the job, the two blocks
    assert cap_and_share() == (capped, pytest.approx(max(capped, 3 * 4.2), abs=0.01))
    assert envelope_hold(led._con, eid)[0] == held
    led.reserve_job(eid, "job-x", session=app.session_token, worst_case=4.2, source="pool_block", raise_cap=True)
    led.drop_reservation("job-x", reason="no block came of it")
    assert led.envelope(eid)["cap"] == pytest.approx(capped)        # one more yes, given back: nothing of it stays
    world.sched.knob(hide_sacct=[])
    await governance.tick(app)
    assert envelope_hold(led._con, eid)[0] == pytest.approx(4.2 + 2 * 0.1, abs=0.01)
    out = await _submit(app)
    assert out.phase in ("queued", "running") and led.envelope(eid)["state"] == "open", (out, led.envelope(eid))


async def test_a_refused_block_takes_no_other_blocks_job(world):  # noqa: F811
    """The scheduler refused the first block's submission: no job of it ever was, whatever ran on the next yes."""
    app = world.app
    world.sched.knob(refuse=True)
    assert (await _block(app)).status == "down"
    world.sched.knob(refuse=False)
    job = (await _up(world)).block_job_id
    await _read(world, job, 900)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend) == ("down", pytest.approx(1.0, abs=0.01)), out
    assert [(r["state"], r["native_id"], job_hold(r)) for r in _rows(app)] == [
        ("refused", None, 0.0), ("cancelled", job, pytest.approx(1.0, abs=0.01))], _rows(app)


async def test_a_facility_block_that_answered_with_nobody_waiting_is_billed_by_its_clock(monkeypatch):
    """The stop's answer names its job as still billing, so its row says what its clock does, to the latest it can live.
    (The same answer had closed its budget at 0: "no block came of it".)"""
    app, runner = await _attached(monkeypatch, canary=_TIMEOUT)
    assert (await _block(app, partition=None, wall=None)).status == "provisioning"
    runner.canary_answer = lambda: replace(_ok("555"), answered_at=time.monotonic() - 300)
    out = await server._stop_endpoint(app)
    assert (out.block_state, out.block_job_id, out.spend_stopped) == ("warm", "555", False), out
    [row] = _rows(app)
    assert (row["state"], row["meter_source"]) == ("ended", "clock") and job_hold(row) == pytest.approx(
        out.session_spend) and out.session_spend > 300 / 3600, row


@pytest.mark.parametrize("job,billed", [(None, None), ("1001", 4.2)])
def test_a_worst_case_is_what_a_block_that_came_billed_at_most(job, billed):
    """A row ended at its bound, never read: with its job known a block came, and billed at most what the row holds;
    with none known it may still wait in the queue, and what it billed is not known. (It had read as 4.2 spent, for a
    job cancelled before it ran.)"""
    row = {"id": "job-1", "source": "pool_block", "state": "ended", "meter_source": "released", "worst_case": 4.2,
           "charged": 0.0, "committed": 4.2, "native_id": job, "released_at": 1.0}
    assert (meter.billed(row, 9e9).amount, meter.billed(row, 9e9).basis) == (billed, "worst_case")


async def test_a_teardown_that_stops_halfway_does_not_say_that_no_block_came(world, monkeypatch):  # noqa: F811
    """It waits for a one-time code: the endpoint is still up and so may the block be, whose job is held or billed until
    the next teardown has its last word."""
    app, asked = world.app, []
    _deletes(world)
    job = (await _block(app)).block_job_id

    async def gate(app_, eid, *, fac=None):
        asked.append(eid)
        if len(asked) > 1:
            return None
        app_.teardown_asked_code = True
        return EndpointStatus(status="up", block_state="cold", endpoint_id=eid, notice="the one-time code, please")

    monkeypatch.setattr(stopping, "_teardown_preauth_gate", gate)
    _starts_unheard(world, job, 1800)
    assert (await server._teardown_endpoint(app, jobs="cancel")).status == "up"
    assert [job_hold(r) >= 2.0 for r in _rows(app)] == [True], _rows(app)
    out = await server._teardown_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(2.0, abs=0.01),
                                                                       "scheduler"), out
    assert [r["native_id"] for r in _rows(app)] == [job], _rows(app)


async def test_the_next_block_adds_to_the_last_ones_figure(world):  # noqa: F811
    app = world.app
    await _ran(world)
    await server._stop_endpoint(app)
    await _up(world)
    _held(app, 1800)
    assert _said(app)["session_spend"] == pytest.approx(3.0, abs=0.02)     # 0.25 h and 0.5 h at 4/h


# ---- where no ledger can be read --------------------------------------------------------------------------------------

async def test_a_ledger_that_cannot_be_read_leaves_the_clocks_own_figure(world, monkeypatch):  # noqa: F811
    """Another process holds it, or it went: the answer is never lost, and the block is never said to be free."""
    app = world.app
    await _ran(world)

    def held(*_a, **_k):
        raise LedgerError("another hpc-bridge process holds the ledger")

    monkeypatch.setattr(ledger_session, "ledger_if_any", held)
    said = _said(app)
    assert (said["session_spend_unit"], said["session_spend_basis"]) == ("node-hours", "clock"), said
    assert said["session_spend"] == pytest.approx(0.25, abs=0.01), said


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes anywhere")
async def test_a_state_dir_that_cannot_be_written_leaves_the_clocks_own_figure(tmp_path, monkeypatch):
    """No ledger can be made there, as on a network filesystem: a facility endpoint's block starts on its own yes, and
    its hours count. (sqlite's own error had come out of the call.)"""
    from hpc_bridge.state import _state_dir

    app, _runner = await _attached(monkeypatch)
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "read-only"))
    app.ledger, state = None, _state_dir()
    state.mkdir(parents=True)
    state.chmod(0o500)
    try:
        assert (await _block(app, partition=None, wall=None, yes=False)).status == "needs_confirmation"
        up = await _block(app, partition=None, wall=None)
        assert up.status == "up" and up.envelope is None, up
        _held(app, 900)
        said = _said(app)
    finally:
        state.chmod(0o700)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(0.25, abs=0.01), "node-hours"), said


async def test_a_session_with_no_ledger_makes_none_to_say_its_spend(world):  # noqa: F811
    from hpc_bridge.state import _state_dir

    said = _said(world.app)
    assert said["session_spend"] == 0.0 and not (_state_dir() / "ledger.sqlite3").exists(), said


# ---- a set charge factor --------------------------------------------------------------------------------------------------

async def test_a_set_charge_factor_prices_the_blocks_hours_as_it_always_did(world):  # noqa: F811
    app = world.app
    app.charge_factor = 2.0
    await _up(world)
    _held(app, 900)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(0.5, abs=0.01), "billing units"), said


@pytest.mark.parametrize("where,rate,said_as", [
    ("here", 4.0, (0.5 + 1.5, "billing units", None)),            # a job of 0.75 node-hours: priced as the block is
    ("elsewhere", 4.0, (0.25, "node-hours", {"billing units": 3.0})),
    ("here", 0.0, (3.0, "billing units", {"node-hours": 0.25}))])         # no hours known of it to price
async def test_a_set_charge_factor_prices_every_figure_or_none(world, where, rate, said_as):  # noqa: F811
    """Its unit is the user's own: added to what the scheduler counted, 0.5 + 3 had read as 3.5 billing units."""
    app = world.app
    app.charge_factor = 2.0
    app.facility.partitions = []                                        # no weights known: the block counts node-hours
    await _up(world)
    _held(app, 900)
    _row(app, unit="billing units", facility=app.machine if where == "here" else where, charged=3.0, n=1, rate=rate)
    said = _said(app)
    amount, unit, other = said_as
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(amount, abs=0.01), unit), said
    assert said.get("session_spend_other") == (other and {k: pytest.approx(v, abs=0.01) for k, v in other.items()}), said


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


async def test_each_client_of_a_server_is_told_its_own_spend(world, monkeypatch):  # noqa: F811
    """Two clients of one server: a block one of them said yes to is that one's bill, though the other may work on it,
    also while the ledger cannot be read; a client that left takes its bill with it."""
    core = Core(world.app)
    a, b = (world.app.for_client(core.new_client()) for _ in range(2))
    st = await node_block.came_up(world, await _block(a))
    assert st.status == "up", st
    _held(a, 3600)
    _row(b, unit="billing units", charged=9.0, n=7)
    mine, theirs, none = _said(a), _said(b), _said(world.app)
    assert mine["session_spend"] == pytest.approx(4.0, abs=0.3) and mine["session_spend_unit"] == "billing units", mine
    assert theirs["session_spend"] == 9.0 and none["session_spend"] == 0.0, (theirs, none)
    with monkeypatch.context() as m:
        def held(*_a, **_k):
            raise LedgerError("another hpc-bridge process holds the ledger")

        m.setattr(ledger_session, "ledger_if_any", held)
        assert [_said(app)["session_spend"] for app in (a, b, world.app)] == [pytest.approx(1.0, abs=0.1), 0.0, 0.0]
    core.release_client(a.client)
    assert (_said(b)["session_spend"], _said(world.app)["session_spend"]) == (9.0, 0.0)


@pytest.mark.parametrize("ledger", ["none", "unreadable"])
async def test_a_block_with_no_row_to_read_is_its_own_clients_spend(ledger, monkeypatch):
    """Where no ledger can be kept, or it cannot be read now: a block one client said yes to is not in another's bill.
    One that a worker has just answered on never reads 0 to its own client, whoever else has a block here."""
    def none(*_a, **_k):
        raise (NetworkFilesystemError("the state dir is on a network filesystem") if ledger == "none" else
               LedgerError("another hpc-bridge process holds the ledger"))

    if ledger == "none":
        monkeypatch.setattr(Ledger, "open", none)
    app, _runner = await _attached(monkeypatch)
    core = Core(app)
    a, b = (app.for_client(core.new_client()) for _ in range(2))
    up = await _block(a, partition=None, wall=None)
    assert up.status == "up" and (app.ledger is None) == (ledger == "none"), up
    if ledger == "unreadable":
        monkeypatch.setattr(ledger_session, "ledger_if_any", none)
    rt = a.shapes["compute"]
    least = cost.node_hours(cost._MIN_BILLED_S, 1)
    for asked in (False, True):
        if asked:   # the other client has a block of its own, not answered on yet
            app.block_clocks["no-row-b"] = BlockClock(session=b.session_token)
        rt.warm_since = time.monotonic()                       # its clock is read in the tick it started
        assert (_said(a)["session_spend"], _said(b)["session_spend"]) == (pytest.approx(least), 0.0), asked
    rt.warm_since -= 3600
    assert (_said(a)["session_spend"], _said(b)["session_spend"]) == (pytest.approx(1.0, abs=0.01), 0.0)


async def test_a_swarm_its_user_confirmed_here_is_in_the_sessions_spend(tmp_path, monkeypatch):
    """A swarm's row stands under the swarm's own id, not the session's: it is the session's all the same while this
    server runs it — by its job's clock (nothing of the swarm reads the accounting while its nodes answer)."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import _fake_globus
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _running(w, g, monkeypatch)
    [row] = [j for j in ledger_session.ledger_of(w.app).jobs() if j["source"] == "swarm"]
    ledger_session.ledger_of(w.app).update_job(row["id"], state="done", charged=1.5, committed=0.0, meter_source="qstat")
    said = _said(w.app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(1.5), "billing units"), (said, row)
    other = w.app.for_client(Core(w.app).new_client())
    assert _said(other)["session_spend"] == 0.0, "the client's that opened it, not another's of this server"
    w.app.swarm_openers.clear()                      # the server restarted: its loop goes on with it, no client opened it
    assert (_said(w.app)["session_spend"], _said(other)["session_spend"]) == (pytest.approx(1.5), 0.0), "said once"


# ---- the bill is read at every answer: in few statements, and of few columns --------------------------------------------

_AT = 1_800_000_000.0   # the instant the bills below are read at


def _job(app, n: int, *, unit: str = "billing units", facility: str | None = None, session: str | None = None,
         **row) -> str:
    """Job `n`, at 4 units an hour for at most two hours: running, and last read ten minutes ago, unless `row` says."""
    led, eid, jid, by = ledger_session.ledger_of(app), f"env-{n:012x}", f"job-{n:012x}", session or app.session_token
    led.add_envelope(eid, facility=facility or app.machine, account=None, unit=unit, cap=100.0, deadline=4e9,
                     approved_by=by, owner=Owner.here())
    led.reserve_job(eid, jid, session=by, worst_case=8.4, rate=4.0, walltime_s=7200, now=_AT - 7200)
    led.update_job(jid, **{"state": "running", "meter_source": "sacct", "metered_at": _AT - 600, **row})
    return jid


_UNREAD = {"meter_source": "none", "metered_at": None}


def _swarm(app, n: int, *, owner: Owner | None = None, opener: str | None = None) -> None:
    """A swarm whose job `n` started half an hour ago, by its own look; the accounting has not read it."""
    led, sid = ledger_session.ledger_of(app), f"swarm-{n}"
    led.ask_swarm(sid, facility=app.machine, endpoint_id="ep", root_id=None, coordinator="c", identity="i", terms={},
                  digest=sid, owner=owner or ledger_session.owner_of(app))
    led.update_swarm(sid, job_id=_job(app, n, session=sid, source="swarm", **_UNREAD), started_at=_AT - 1800)
    app.swarm_openers[sid] = opener or app.session_token


def test_the_bill_is_two_statements_however_many_rows_and_swarms_it_sums(world, monkeypatch):  # noqa: F811
    """A server of a hundred clients reads one for each answer: a query for each swarm's row was one more each time."""
    app, led, asked = world.app, ledger_session.ledger_of(world.app), []
    monkeypatch.setattr(sched_channel, "_now", lambda: _AT)
    led._con.execute("pragma synchronous = off")
    done = 0
    for rows, swarms in ((3, 1), (200, 20)):
        for n in range(done, rows + swarms):
            if n < done + swarms:
                _swarm(app, n)
            else:
                _job(app, n, state="done", charged=1.0)
        done = rows + swarms
        ran: list[str] = []
        led._con.set_trace_callback(ran.append)
        bill = spend_view.session_bill(app)
        led._con.set_trace_callback(None)
        mine = led.jobs()
        assert len(mine) == done, len(mine)
        assert bill.spent == pytest.approx(sum(2.0 if j["source"] == "swarm" else 1.0 for j in mine)), bill
        asked.append(len(ran))
    assert asked == [2, 2], asked


def test_the_bill_is_the_sessions_rows_and_its_own_swarms_with_each_unit_apart(world, monkeypatch):  # noqa: F811
    app, here = world.app, ledger_session.owner_of(world.app)
    monkeypatch.setattr(sched_channel, "_now", lambda: _AT)
    _job(app, 1, state="done", charged=1.5)
    _job(app, 2, state="done", charged=2.5, unit="node-hours", facility="polaris")
    _job(app, 3, state="done", charged=2.0, own_unit="GPU-hours", own_rate=0.5)
    _swarm(app, 4)                                                                     # half an hour of it: 2.0
    _job(app, 5, state="refused", charged=50.0)
    _job(app, 6, state="done", charged=50.0, session="another-session")
    _swarm(app, 7, owner=replace(here, pid=here.pid + 1))                              # another server's
    _swarm(app, 8, owner=replace(here, started="an earlier process of this pid"))
    _swarm(app, 9, opener="another-client")
    assert _said(app) == {"session_spend": pytest.approx(3.5), "session_spend_unit": "billing units",
                          "session_spend_basis": "clock",
                          "session_spend_other": {"node-hours": pytest.approx(2.5), "GPU-hours": pytest.approx(1.0)}}


_RUN = {"charged": 2 / 3, "committed": 7.0, "run_started_at": _AT - 1200, "run_counted_s": 600.0}
_BLOCK = {"source": "pool_block", **_UNREAD}
# a job's row as each figure of the bill comes from it, what that is in billing units, and its basis
_KINDS: dict[str, tuple[dict, float, str | None]] = {
    "ended": ({"state": "done", "charged": 1.5}, 1.5, "scheduler"),
    "ended, in the unit its terms named": (
        {"state": "done", "charged": 3.0, "own_unit": "GPU-hours", "own_rate": 0.5}, 3.0, "scheduler"),
    "running, not read yet": (_UNREAD, 0.0, None),
    "a campaign's, up to what its blocks do not hold on rows of their own": (
        {"source": "campaign", "meter_source": "none", "charged": 3.0, "blocks_held": 5.0}, 3.4, "clock"),
    "running since a start that was read": (_RUN, 4 / 3, "clock"),
    "running, up to the scheduler's own limit": ({**_RUN, "walltime_s": 600, "limit_s": 900.0}, 1.0, "clock"),
    "running, within its queue's minimum": ({**_RUN, "charged": 2.0, "min_charge_h": 0.5}, 2.0, "scheduler"),
    "an array, two tasks of it running": (
        {"tasks": 10, "array_counts": '{"RUNNING": 2, "PENDING": 8}', "charged": 1.0, "committed": 70.0}, 7 / 3, "clock"),
    "over, last read while it ran": (
        {**_RUN, "state": "cancelled", "array_counts": '{"RUNNING": 1}', "ended_at": _AT - 300}, 1.0, "clock"),
    "a block, by its session's clock": ({**_BLOCK, "clock_h": 0.25, "clock_at": _AT - 900}, 2.0, "clock"),
    "a block let go of": (
        {**_BLOCK, "clock_h": 0.25, "clock_at": _AT - 900, "released_at": _AT - 450}, 1.5, "clock"),
    "a block that ended unread": (
        {**_BLOCK, "state": "ended", "native_id": "7", "ended_at": _AT - 600}, 8.4, "worst_case"),
    "a block that may have been a job": (
        {**_BLOCK, "state": "ended", "mailbox": "m", "ended_at": _AT - 600}, 8.4, "worst_case"),
}


class _Strict(dict):
    """A ledger row that fails on a column it was read without: `dict.get` says that it is unset."""

    def get(self, key, default=None):
        return self[key]


@pytest.mark.parametrize("kind", _KINDS)
def test_each_kind_of_row_is_billed_from_the_columns_that_are_read(world, monkeypatch, kind):  # noqa: F811
    """`Ledger._BILL_COLUMNS` holds every column that the bill reads of a row, in its own unit and with a factor set."""
    row, billed, basis = _KINDS[kind]
    app, rows, hold = world.app, Ledger.session_rows, meter.job_hold
    monkeypatch.setattr(sched_channel, "_now", lambda: _AT)
    monkeypatch.setattr(Ledger, "session_rows", lambda *a: [_Strict(r) for r in rows(*a)])
    monkeypatch.setattr(meter, "job_hold", lambda j: hold(_Strict(j)))
    _job(app, 1, nodes=2, **row)
    said = _said(app)
    assert said["session_spend"] == pytest.approx(billed * row.get("own_rate", 1.0)), said
    assert said["session_spend_unit"] == row.get("own_unit", "billing units"), said
    assert said.get("session_spend_basis") == basis, said
    app.charge_factor = 3.0                                          # a node-hour's price: 2 nodes at 4 units an hour
    assert _said(app)["session_spend"] == pytest.approx(billed / 4 * 2 * 3.0)
