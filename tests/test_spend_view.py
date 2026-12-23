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
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    batch,
    commands,
    cost,
    display,
    governance,
    ledger_session,
    meter,
    sched_channel,
    scheduler_ops,
    server,
    spend_view,
    stopping,
    warmth,
)
from hpc_bridge.context import FacilityContext, SeenPilots
from hpc_bridge.ledger import Ledger, LedgerBusy, LedgerError, Owner, envelope_hold, job_hold
from hpc_bridge.models import AllocationUnits, EndpointStatus, PartitionShape, ShellOutcome
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import (  # noqa: F401 - the fixtures
    _app,
    _block_in_envelope,
    _confirmed,
    _new_session,
    _ShellRunner,
    _submit,
    pbs,
    world,
)
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_block_budget import _block, _rows
from tests.test_mep_stop_names_block import _TIMEOUT, _age, _attached, _ok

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


async def test_a_block_on_each_of_two_facilities_is_two_figures_and_the_calls_own_leads(tmp_path):
    """One session on two facilities, a block confirmed on each: half an hour at 4 billing units an hour on one, a
    quarter of an hour of 4 GPUs on the other, whose allocation counts GPU-hours. An answer's figure is its own
    facility's; the other's is beside it, never added."""
    from tests.test_facility_manager import _two_schedulers

    session, _scheds = _two_schedulers(tmp_path)
    anvil, delta = (session.app.on(session.app.facility_manager.facilities[name]) for name in ("anvil", "delta"))
    delta.facility.partitions = [GPU]
    delta.facility.allocation_units = AllocationUnits(billing_per_unit=1000, gpu="GPU-hours")
    blocks = [(anvil, "main", 2.0, "billing units"), (delta, "gpuA", 1.0, "GPU-hours")]
    for app, partition, spent, _unit in blocks:
        assert (await _block(app, partition=partition)).status == "up"
        _held(app, 3600 * spent / 4)
    for (app, partition, spent, unit), (_, _, others, other) in zip(blocks, reversed(blocks), strict=True):
        out = await _block(app, partition=partition)                   # a poll of the block up there
        assert (out.session_spend, out.session_spend_unit) == (pytest.approx(spent, abs=0.01), unit), out
        assert out.session_spend_other == {other: pytest.approx(others, abs=0.01)}, out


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


async def test_a_pbs_blocks_spend_is_its_clock_while_it_runs_and_its_stops_reading_after(pbs, monkeypatch):  # noqa: F811
    """A compute block on PBS, on the same queue: its clock's 15 minutes while it runs, then the 20 that qstat says the
    job its stop cancelled ran. (The release's command is a stand-in: the fake's `qstat -f` lists no Output_Path.)"""
    app = pbs.app
    assert (await _block(app, partition="workq")).status == "up"
    _held(app, 900)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"], said["session_spend_basis"]) == (
        pytest.approx(1.0, abs=0.01), "billing units", "clock"), said
    began = time.time() - 1200
    blk = pbs.sched.add_job(name="parsl.pbs.1", state="RUNNING", elapsed=1200, start_time=began, timelimit_min=60)

    def release(*_a):
        pbs.sched.set(blk, state="CANCELLED", end_time=began + 1200)
        return f"echo released {blk}.pbsserver"

    monkeypatch.setattr(scheduler_ops, "_release_cmd_for", release)
    out = await server._stop_endpoint(app)
    assert (out.status, out.session_spend_unit, out.session_spend_basis) == ("down", "billing units", "scheduler"), out
    assert out.session_spend == pytest.approx(4 * 1200 / 3600, abs=1e-3), out
    [row] = _rows(app)
    assert (row["state"], row["meter_source"], row["native_id"]) == ("cancelled", "qstat", f"{blk}.pbsserver"), row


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
    led = ledger_session.ledger_of(app)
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
    row = ledger_session.ledger_of(app).job(rid)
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


@pytest.mark.parametrize("how,jobs", [("stop", 1), ("stop", 2), ("teardown", 1)])
async def test_a_block_that_ran_with_no_worker_answering_is_never_free(world, monkeypatch, how, jobs):  # noqa: F811
    """Its job ran 15 minutes (1.0) and the release cancelled it: the accounting says what it billed, a teardown's
    before the login node is out of reach. Two (one started in the other's place): each is read, on a row of its own.
    (It had been "no block came of it", charged 0.)"""
    _out, blk = await _block_in_envelope(world, monkeypatch, linked=False)
    uep = f"/home/u/.globus_compute/uep.{world.app.state.endpoint_id}.0123/submit_scripts"
    ran = [blk] + [world.sched.add_job(name="parsl.slurm.1", state="RUNNING", elapsed=900, timelimit_min=60, billing=4,
                                       stdout=f"{uep}/parsl.slurm.1.submit.stdout") for _ in range(jobs - 1)]
    act = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    assert (await act(world.app, jobs="cancel")).status == "down"
    said = _said(world.app)
    await governance.tick(world.app)
    rows = _rows(world.app)
    assert sorted(r["native_id"] for r in rows) == sorted(ran), rows
    assert [job_hold(r) for r in rows] == [pytest.approx(1.0, abs=0.01)] * jobs, rows
    if how == "teardown":
        assert said["session_spend_basis"] == "scheduler", said


def _pilot(world, *, state: str = "RUNNING", ran_s: int = 900, eid: str | None = None) -> str:  # noqa: F811
    """A block job of the endpoint's (`eid`: the one bound next, where none is now), as Parsl submits it: what a stop's
    release finds and cancels."""
    uep = f"/home/u/.globus_compute/uep.{eid or world.app.state.endpoint_id}.0123/submit_scripts"
    return world.sched.add_job(name="parsl.slurm.1", state=state, elapsed=ran_s, timelimit_min=60, billing=4,
                               stdout=f"{uep}/parsl.slurm.1.submit.stdout", script_path=f"{uep}/parsl.slurm.1.submit")


async def _asked(world, *, fate: dict | None = None):  # noqa: F811
    """The session's block asked for, and no worker's answer in time: its check's runner. `fate`: what the service says
    of that check when it is asked (default: it failed, so nothing of ours is left there to start a block)."""
    from globus_compute_sdk.errors import TaskExecutionFailed

    login, compute = world.app.test_runner, _ShellRunner(world.sched, world.tmp / "home")
    compute.check_prefix, compute._canary, compute.fate = "compute", _TIMEOUT, fate

    def lookup(_task):
        if compute.fate is None:
            raise TaskExecutionFailed("the block did not start", "0")
        return compute.fate

    compute.lookup = lookup
    world.app.runner_factory = lambda _eid, user_endpoint_config=None, **_kw: (
        compute if (user_endpoint_config or {}).get("compute") else login)
    assert (await _block(world.app)).status == "provisioning"
    return compute


def _sent_check(runner) -> Future:
    """The check `runner` sent, as the SDK holds it: registered, and no worker has answered it. It keeps its task id:
    the record on disk may name it already, and one check under two ids is two checks to a stop, one of them queued."""
    fut = Future()
    fut.task_id = runner.checks[-1].task_id
    client = SimpleNamespace(get_task=runner.lookup)
    runner.sent_checks = lambda: [] if fut.done() else [(fut, client, time.time() - 60)]
    return fut


def _answers_on(world, job: str) -> None:  # noqa: F811
    """A worker of block `job` answers the session's checks."""
    login, compute = world.app.test_runner, _ShellRunner(world.sched, world.tmp / "home")
    compute.check_prefix, compute._canary = "compute", _ok(job)
    world.app.runner_factory = lambda _eid, user_endpoint_config=None, **_kw: (
        compute if (user_endpoint_config or {}).get("compute") else login)


async def _not_confirmed(*_a, **_k):
    return False, "cancel not confirmed (unconfirmed)"


async def test_jobs_cancelled_before_they_ran_bill_nothing(world):  # noqa: F811
    await _asked(world)
    waiting = [_pilot(world, state="PENDING", ran_s=0) for _ in range(2)]
    assert (await server._stop_endpoint(world.app, jobs="cancel")).status == "down"
    await governance.tick(world.app)
    rows = _rows(world.app)
    assert sorted(r["native_id"] for r in rows) == sorted(waiting) and [job_hold(r) for r in rows] == [0.0, 0.0], rows
    assert _said(world.app)["session_spend"] == 0.0


async def test_a_stop_that_could_not_confirm_loses_nothing_of_the_next_ones_figure(world, monkeypatch):  # noqa: F811
    """The first stop let go of the block with its cancel unconfirmed; the second one's release cancelled its job. (Its
    row had been settled at the first, so what that job billed was in no answer.)"""
    app = world.app
    await _asked(world)
    job = _pilot(world)
    with monkeypatch.context() as m:
        m.setattr(scheduler_ops, "_release_blocks_over_login", _not_confirmed)
        assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    assert [job_hold(r) for r in _rows(app)] == [pytest.approx(4.2)], _rows(app)      # it may run on: held
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(1.0, abs=0.01),
                                                                       "scheduler"), out
    assert [r["native_id"] for r in _rows(app)] == [job], _rows(app)


async def test_a_block_its_queued_check_may_still_start_is_held_until_a_stop_sees_the_end(world):  # noqa: F811
    """The release finds nothing, but the check is queued there and starts a block after it: the next stop cancels that
    one, and what it billed is counted once a stop has seen nothing left."""
    app = world.app
    check = await _asked(world, fate={"pending": True, "status": "waiting-for-nodes"})
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    job = _pilot(world, ran_s=1800)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    assert [(r["state"], job_hold(r)) for r in _rows(app)] == [("reserved", pytest.approx(4.2))], _rows(app)
    check.fate = None
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    await governance.tick(app)
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, pytest.approx(2.0, abs=0.01))], _rows(app)


async def test_a_check_that_answered_with_nobody_waiting_names_its_blocks_job(world, monkeypatch):  # noqa: F811
    app = world.app
    check = await _asked(world, fate={"pending": False, "status": "success"})
    job = _pilot(world, ran_s=1500)
    check.canary_answer = lambda: replace(_ok(job), answered_at=time.monotonic() - 1200)
    monkeypatch.setattr(scheduler_ops, "_release_blocks_over_login", _not_confirmed)
    await server._stop_endpoint(app, jobs="cancel")
    _said(app)
    assert [r["native_id"] for r in _rows(app)] == [job], _rows(app)


# ---- which job was the block's, and when it can be said that none was ------------------------------------------------

@pytest.mark.parametrize("end", ["stop", "teardown"])
async def test_a_job_a_probe_guessed_and_a_release_cancelled_is_counted_once(world, end):  # noqa: F811
    """The poll's probe saw it, unable to tell it for this block's; the release then cancelled it. (It had two rows.)"""
    app = world.app
    await _asked(world)
    job = _pilot(world, ran_s=1800)
    await _block(app)
    assert app.shapes["compute"].pilots.subject == job and not app.shapes["compute"].pilots.exact
    out = await (server._stop_endpoint if end == "stop" else server._teardown_endpoint)(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_basis) == (pytest.approx(2.0, abs=0.01), "scheduler"), out
    assert [r["native_id"] for r in _rows(app)] == [job], _rows(app)


@pytest.mark.parametrize("named", [True, False])
@pytest.mark.parametrize("left_by", ["stop", "switch"])
async def test_a_check_that_ran_after_its_block_was_let_go_of_is_never_free(world, left_by, named):  # noqa: F811
    """A stop, or a switch, while the check was queued; a block then came up for it, ran it and idled out, so the next
    stop finds nothing there. Its answer names the job, which the accounting settles; read at the service alone, it
    names none, and the block is charged its worst case. (It had read 0: "no block came of it".)"""
    app = world.app
    check = await _asked(world, fate={"pending": True, "status": "waiting-for-nodes"})
    sent = _sent_check(check)
    if left_by == "stop":
        assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    else:
        await _block(app, partition="shared", yes=False)
    job = _pilot(world, ran_s=1800)
    world.sched.set(job, state="COMPLETED", elapsed=1800)
    if named:
        sent.set_result(SimpleNamespace(stdout=f"HPCB_JOB {job}\n", stderr="", returncode=0))
    check.fate = {"pending": False, "status": "success"}
    out = await server._stop_endpoint(app, jobs="cancel")
    billed, basis = (2.0, "scheduler") if named else (4.2, "worst_case")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(billed, abs=0.01),
                                                                       basis), out
    assert [r["native_id"] for r in _rows(app)] == [job if named else None], _rows(app)


async def test_two_blocks_nobody_answered_on_are_each_given_their_own_job(world):  # noqa: F811
    """A CPU block, then a GPU block on another account instead, neither's job known. One stop cancels both jobs: they
    are numbered as they were asked for. (The older block had taken both, at its rate, on its account's budget.)"""
    app = world.app
    app.facility.partitions = [*app.facility.partitions, GPU.model_copy(update={"cores": 4})]
    app.facility.allocation_units = AllocationUnits(billing_per_unit=1000, gpu="GPU-hours", cpu="CPU-hours")
    await _asked(world)
    assert (await _block(app, partition="gpuA", account="gpu-acct")).status == "provisioning"
    cpu, gpu = _pilot(world, state="PENDING", ran_s=0), _pilot(world, ran_s=1800)
    world.sched.set(gpu, billing=4000)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_unit) == (pytest.approx(2.0, abs=0.01), "GPU-hours"), out
    assert {r["account"]: (r["native_id"], job_hold(r)) for r in _rows(app)} == {
        None: (cpu, 0.0), "gpu-acct": (gpu, pytest.approx(2000.0, abs=5))}, _rows(app)


async def test_a_block_still_up_after_a_restart_is_counted_on_one_row(world):  # noqa: F811
    """The next server's yes is answered by the block the last one left up: its job is that session's now, whole, and
    the row it had holds nothing. (Both were charged: 2.0 by the accounting, 1.33 by the clock.)"""
    job = _pilot(world, ran_s=600)
    _answers_on(world, job)
    assert (await _block(world.app)).status == "up"
    _said(world.app)
    app = world.app = _new_session(world)
    _answers_on(world, job)
    assert (await _block(app)).status == "up"
    _said(app)
    assert [(r["state"], r["native_id"], job_hold(r)) for r in _rows(app)] == [
        ("refused", job, 0.0), ("reserved", job, pytest.approx(4.2))], _rows(app)
    world.sched.set(job, elapsed=1800)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_basis) == (pytest.approx(2.0, abs=0.01), "scheduler"), out
    assert sum(job_hold(r) for r in _rows(app)) == pytest.approx(2.0, abs=0.01), _rows(app)


async def test_a_live_servers_block_stays_on_its_own_row(world):  # noqa: F811
    """Two servers on one block: the other's row still counts its job, and is never taken from it."""
    job = _pilot(world, ran_s=600)
    _answers_on(world, job)
    await _block(world.app)
    _said(world.app)
    app = world.app = _new_session(world, owner_gone=False)
    _answers_on(world, job)
    await _block(app)
    _said(app)
    assert [(r["state"], r["native_id"]) for r in _rows(app)] == [("reserved", job), ("reserved", None)], _rows(app)


@pytest.mark.parametrize("exact,meanwhile", [(True, 4.2), (False, 0.0)])
async def test_a_job_last_seen_in_the_queue_has_billed_nothing(world, exact, meanwhile):  # noqa: F811
    """Its pilot waits, and the user asks what another partition would cost, then stops. A probe's sighting is no proof
    that it never started: until the stop's release lists it still waiting, its worst case is said (`meanwhile`; a
    pilot not known for the block's own is no job of it yet). The accounting lists no job that was never eligible to
    start (a later start time, a hold), and the queue none that is cancelled: the stop's own reading finds nothing."""
    app = world.app
    await _asked(world)
    job = _pilot(world, state="PENDING", ran_s=0)
    app.shapes["compute"].pilots = SeenPilots(jobs=((job, "P", "BeginTime", "PENDING"),), at=time.monotonic(),
                                              subject=job, exact=exact)
    out = await _block(app, partition="shared", yes=False)
    assert (out.status, out.session_spend) == ("needs_confirmation", pytest.approx(meanwhile)), out
    world.sched.knob(hide_sacct=[job])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", 0.0, None), out
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, 0.0)], _rows(app)


async def test_a_job_that_started_after_a_probe_saw_it_waiting_is_never_free(world):  # noqa: F811
    """The release lists it running, a moment before it cancels it: until the accounting lists it, its worst case."""
    app = world.app
    await _asked(world)
    job = _pilot(world, ran_s=30)
    app.shapes["compute"].pilots = SeenPilots(jobs=((job, "P", "Priority", "PENDING"),), at=time.monotonic(),
                                              subject=job)
    world.sched.knob(hide_sacct=[job])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_basis) == (pytest.approx(4.2), "worst_case"), out


async def test_a_block_cancelled_before_it_started_has_billed_nothing(world):  # noqa: F811
    """No probe looked before the stop: its release is the first to list the job, still waiting, and neither the
    accounting nor the queue lists it after. The stop's own reading, and any later one, leave nothing billed and
    nothing held, and its budget closes."""
    app = world.app
    await _asked(world)
    job = _pilot(world, state="PENDING", ran_s=0)
    world.sched.knob(hide_sacct=[job])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", 0.0, None), out
    await governance.tick(app)
    assert _said(app)["session_spend"] == 0.0
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, 0.0)], _rows(app)
    assert not ledger_session.ledger_of(app).envelopes(facility=governance.facility_key(app), states=("open", "draining"))


@pytest.mark.parametrize("word", ["PENDING", "COMPLETING", "SUSPENDED", "CONFIGURING", "REQUEUE_HOLD"])
async def test_a_job_a_probe_saw_that_ended_before_any_release_is_never_free(world, word):  # noqa: F811
    """Whatever the probe called it, no release found it waiting: it may have run, and nothing says what it billed."""
    app = world.app
    await _asked(world)
    job = _pilot(world, ran_s=1800)
    app.shapes["compute"].pilots = SeenPilots(jobs=((job, word[0], "", word),), at=time.monotonic(), subject=job,
                                              exact=True)
    world.sched.set(job, state="COMPLETED", elapsed=1800)
    world.sched.knob(hide_sacct=[job])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(4.2), "worst_case"), out
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, pytest.approx(4.2))], _rows(app)


@pytest.mark.parametrize("then", ["release", "probe"])
async def test_a_job_seen_running_after_a_release_listed_it_waiting_is_never_free(world, then):  # noqa: F811
    """A release listed it waiting, and it started before its cancel took. The next one to look finds it running."""
    app = world.app
    await _asked(world)
    job = _pilot(world, state="PENDING", ran_s=0)
    world.sched.knob(hide_sacct=[job])
    await scheduler_ops._release_blocks_over_login(app, app.state.endpoint_id, commands._login_runner(app))
    if then == "release":
        world.sched.set(job, state="RUNNING", elapsed=60)
    else:
        world.sched.set(job, state="COMPLETED", elapsed=60)
        app.shapes["compute"].pilots = SeenPilots(jobs=((job, "R", "", "RUNNING"),), at=time.monotonic(), subject=job)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(4.2), "worst_case"), out


@pytest.mark.parametrize("one,held", [("PENDING", 0.0), ("RUNNING", 4.2)])
async def test_each_of_two_cancelled_jobs_that_ran_keeps_a_hold(world, one, held):  # noqa: F811
    """One yes, two jobs of it cancelled, neither in the accounting: each that ran holds the yes's worst case until it
    is read, and one that had not started nothing."""
    app = world.app
    await _asked(world)
    first, ran = _pilot(world, state=one, ran_s=60 if one == "RUNNING" else 0), _pilot(world, ran_s=60)
    world.sched.knob(hide_sacct=[first, ran])
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(held + 4.2),
                                                                       "worst_case"), out
    assert {r["native_id"]: job_hold(r) for r in _rows(app)} == {first: pytest.approx(held),
                                                                 ran: pytest.approx(4.2)}, _rows(app)


# ---- the blocks Parsl starts in a cancelled one's place ----------------------------------------------------------------

async def _up_on(world, job: str) -> None:  # noqa: F811
    """The user's yes, answered on block `job`."""
    _answers_on(world, job)
    assert (await _block(world.app)).status == "up"
    assert _said(world.app) and world.app.shapes["compute"].block.job == job


async def _a_paused_batchs_release(app) -> None:
    """A batch paused with its block gone cancels what its old user endpoint may still start, as it is resumed."""
    await batch._release_old_uep(app, SimpleNamespace(
        batch_id="b-1", old_uep=f"uep.{app.state.endpoint_id}.0123", old_uep_until=sched_channel._now() + 300,
        old_uep_hash=None, last_release=0.0))


async def test_every_block_that_ran_on_the_sessions_yeses_is_in_its_spend(world):  # noqa: F811
    """A block's job is killed from outside, and its engine submits another, which the paused batch's own release
    cancels. The next yes's block is cancelled by the stop, and with it the one submitted in its place a moment
    before. The spend is what the scheduler says the four jobs ran, each on one row."""
    app = world.app
    first = _pilot(world, ran_s=440)
    await _up_on(world, first)
    warmth._mark_reaped(app, app.shapes["compute"], "its job was cancelled", None)
    world.sched.set(first, state="CANCELLED", elapsed=440)
    second = _pilot(world, ran_s=90)
    await _a_paused_batchs_release(app)
    assert world.sched.job(second)["state"] == "CANCELLED"
    assert (await _block(app, yes=False)).status == "needs_confirmation"   # told that it is gone, and asked again
    third = _pilot(world, ran_s=360)
    app.shapes["compute"].runner = None   # the paused batch's engine is not used again: the next check goes to a new one
    await _up_on(world, third)
    fourth = _pilot(world, ran_s=90)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == (
        "down", pytest.approx((440 + 90 + 360 + 90) / 3600 * 4, abs=2e-3), "scheduler"), out
    assert sorted(r["native_id"] for r in _rows(app)) == sorted([first, second, third, fourth]), _rows(app)


async def test_each_job_one_release_of_a_paused_batch_cancels_is_counted(world):  # noqa: F811
    """Two blocks were started in the killed one's place, and one release cancels both: it names each on a line of its
    own. (Only the first was read, so the other was in no batch's record and no spend.)"""
    app = world.app
    first = _pilot(world, ran_s=440)
    await _up_on(world, first)
    warmth._mark_reaped(app, app.shapes["compute"], "its job was cancelled", None)
    world.sched.set(first, state="CANCELLED", elapsed=440)
    more = [_pilot(world, ran_s=90), _pilot(world, ran_s=180)]
    await _a_paused_batchs_release(app)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == (
        "down", pytest.approx((440 + 90 + 180) / 3600 * 4, abs=2e-3), "scheduler"), out
    assert sorted(r["native_id"] for r in _rows(app)) == sorted([first, *more]), _rows(app)


async def test_a_yes_adds_its_own_block_alone_whatever_the_accounting_has_yet_to_say(world):  # noqa: F811
    """A budget of the session's jobs. Two jobs an ended block's engine started are not in the accounting yet, so each
    holds its worst case, more than the cap has room for. The next block's yes adds that block's worst case and no
    more: once they are read, a job still needs a yes of its own."""
    app = world.app
    eid = (await _confirmed(app, envelope={"cap": 9})).envelope.envelope_id
    led = ledger_session.ledger_of(app)
    await _up_on(world, first := _pilot(world, ran_s=360))
    warmth._mark_reaped(app, app.shapes["compute"], "its job was cancelled", None)
    world.sched.set(first, state="CANCELLED", elapsed=360)
    more = []
    for _ in range(2):
        more.append(_pilot(world, ran_s=90))
        await _a_paused_batchs_release(app)
    world.sched.knob(hide_sacct=more)
    await governance.tick(app)                                       # the ended block is read; the two are not listed
    before = led.envelope(eid)["cap"]
    assert (await _block(app, yes=False)).envelope.cap == pytest.approx(before)
    _answers_on(world, _pilot(world, ran_s=0))
    up = await _block(app)
    held = envelope_hold(led._con, eid)[0]
    assert up.status == "up" and led.envelope(eid)["cap"] == pytest.approx(before + 4.2), (up, held)
    assert led.ceiling_share(led.envelope(eid)) == pytest.approx(held) and held > before + 4.2   # what may be billed
    out = await _submit(app)
    assert out.reason == "envelope_exhausted" and "8.4 of it by ended jobs" in out.notice and "-" not in re.findall(
        r"; (\S+) is left", out.notice)[0], out.notice
    world.sched.knob(hide_sacct=[])
    await governance.tick(app)
    assert led.envelope(eid)["cap"] == pytest.approx(before + 4.2)
    out = await _submit(app)
    assert (out.phase, out.reason) == ("needs_confirmation", "envelope_exhausted"), out


@pytest.mark.parametrize("state,billed", [(None, 1.0), ("RUNNING", 1.1), ("PENDING", 1.0)])
async def test_a_replacement_cancelled_after_its_blocks_row_settled(world, monkeypatch, state, billed):  # noqa: F811
    """The block's own job is known and its row waits for the accounting alone. Whatever the next release cancels
    beside it gets a row of its own, which bills what it ran — and nothing where it had not started."""
    app = world.app
    job = _pilot(world)
    await _up_on(world, job)
    with monkeypatch.context() as m:
        m.setattr(scheduler_ops, "_release_blocks_over_login", _not_confirmed)
        assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    _said(app)
    assert all(c.settled for c in app.block_clocks.values())
    more = [] if state is None else [_pilot(world, state=state, ran_s=90 if state == "RUNNING" else 0)]
    if state == "PENDING":
        world.sched.knob(hide_sacct=more)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == (
        "down", pytest.approx(billed, abs=2e-3), "scheduler"), out
    assert sorted(r["native_id"] for r in _rows(app)) == sorted([job, *more]), _rows(app)
    assert sum(job_hold(r) for r in _rows(app)) == pytest.approx(billed, abs=2e-3), _rows(app)


@pytest.mark.parametrize("whose", ["a job's", "a campaign's", "another session's block", "another session's row"])
async def test_a_cancelled_job_that_may_be_anothers_is_not_the_sessions(world, whose):  # noqa: F811
    """A release cancels every block of the endpoint. One a row or a campaign counts is not counted again, and while
    another session had a block there it may be that one's: it is never charged to this one."""
    app = world.app
    led, eid, here = ledger_session.ledger_of(app), app.state.endpoint_id, governance.facility_key(app)
    job = _pilot(world)
    await _up_on(world, job)
    other = _pilot(world, ran_s=1800)
    mine = whose in ("a job's", "a campaign's")
    led.add_envelope("env-0", facility=here, account=None, unit="billing units", cap=50.0, deadline=4e9,
                     approved_by=app.session_token if mine else "another", owner=Owner.here(), endpoint_id=eid)
    if whose == "a job's":
        led.reserve_job("env-0", "job-0", session=app.session_token, worst_case=5.0, native_id=other)
    elif whose == "a campaign's":
        led.add_campaign("c-0", facility=here, endpoint_id=eid, scheduler="slurm", session=app.session_token,
                         owner=Owner.here(), uec={}, uec_hash="0", pool={}, terms={}, task_walltime_s=60,
                         walltime_s=3600, max_blocks=1, nodes=1, workers_per_node=1, drain_period_s=0,
                         max_idletime_s=300, deadline=4e9, at_deadline="drain", envelope_id="env-0", job_id=None,
                         block_request=7)
        led.update_campaign("c-0", blocks_seen=json.dumps([other]), state="done")
    elif whose == "another session's row":
        led.reserve_job("env-0", "job-0", session="another", worst_case=5.0, source="pool_block")
    else:
        me = Owner.here()
        led.record_block(eid, "theirs", facility=here, entry=None, mep=False, scheduler="slurm", uec_hash=None,
                         partition="main", account=None, walltime_s=3600, session="another", owner_host=me.host,
                         owner_pid=me.pid, owner_start=me.started)
    await server._stop_endpoint(app, jobs="cancel")
    assert world.sched.job(other)["state"] == "CANCELLED"
    rows = [r for r in _rows(app) if r["approved_by"] == app.session_token]
    assert [(r["native_id"], job_hold(r)) for r in rows] == [(job, pytest.approx(1.0, abs=0.01))], rows


@contextmanager
def _busy(monkeypatch):
    """The ledger is busy as the next yes is recorded, and no ceiling is set: its block starts with no row."""
    def busy(*_a, **_k):
        raise LedgerBusy("another hpc-bridge process holds the ledger")

    with monkeypatch.context() as m:
        m.setattr(Ledger, "reserve_job", busy)
        yield


@pytest.mark.parametrize("why", ["busy", "no walltime"])
async def test_the_block_of_a_yes_with_no_row_is_counted_once(world, monkeypatch, why):  # noqa: F811
    """The first block has its row. The second yes gets none, so its block's hours are the in-memory clock's, and the
    stop that cancels it gives its job no row beside the first's. (It had: 4.4 said for the 2.4 that ran.)"""
    app = world.app
    app.charge_factor = 4.0   # (every figure in one unit: what the in-memory clock counts has no other)
    first = _pilot(world, ran_s=360)
    await _up_on(world, first)
    assert (await server._stop_endpoint(app, jobs="cancel")).session_spend == pytest.approx(0.4, abs=0.01)
    second = _pilot(world, ran_s=1800)
    if why == "busy":
        with _busy(monkeypatch):
            await _up_on(world, second)
    else:
        _answers_on(world, second)
        assert (await _block(app, wall=None)).status == "up"
    _held(app, 1800)
    assert _said(app)["session_spend"] == pytest.approx(2.4, abs=0.01)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_other) == ("down", pytest.approx(2.4, abs=0.01), None), out
    assert [r["native_id"] for r in _rows(app)] == [first], _rows(app)


async def test_a_job_that_may_be_the_block_of_a_yes_with_no_row_gets_none(world, monkeypatch):  # noqa: F811
    """No worker answered on it, so which of the cancelled jobs it was is not known: the first block's row is given none
    of them. Once that stop has seen its end it keeps nothing more back: what a later block's engine started in its
    place is counted."""
    app = world.app
    first = _pilot(world, ran_s=360)
    await _up_on(world, first)
    await server._stop_endpoint(app, jobs="cancel")
    with _busy(monkeypatch):
        await _asked(world)
    _pilot(world, ran_s=1800)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    assert [r["native_id"] for r in _rows(app)] == [first], _rows(app)
    third = _pilot(world, ran_s=360)
    await _up_on(world, third)
    fourth = _pilot(world, ran_s=90)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.session_spend, out.session_spend_basis) == (pytest.approx(0.9, abs=0.01), "scheduler"), out
    assert sorted(r["native_id"] for r in _rows(app)) == sorted([first, third, fourth]), _rows(app)


@pytest.mark.parametrize("known", [True, False])
async def test_a_block_nobody_answered_on_takes_no_job_of_a_yes_with_no_row(world, monkeypatch, known):  # noqa: F811
    """One stop cancels both: the first block's own job is the first, and the other's never goes on its row or beside
    it. (Both had: the one a worker answered on was in the in-memory clock too.)"""
    app = world.app
    app.charge_factor = 4.0
    await _asked(world)
    mine = _pilot(world, ran_s=360)
    with _busy(monkeypatch):
        theirs = _pilot(world, ran_s=1800)
        if known:
            _answers_on(world, theirs)
        assert (await _block(app, partition="shared")).status == ("up" if known else "provisioning")
    if known:
        _held(app, 1800)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend) == ("down", pytest.approx(2.4 if known else 0.4, abs=0.01)), out
    assert [r["native_id"] for r in _rows(app)] == [mine], _rows(app)


@pytest.mark.parametrize("settled", ["worst case", "clock"])
async def test_a_block_whose_job_was_never_named_hides_no_later_replacement(world, monkeypatch, settled):  # noqa: F811
    """The first block's row is over with no job on it: charged its worst case, a release's answer lost; or by its
    clock, its worker having named none. The next block's job is known, and the one started in its place is counted.
    (It was kept back for the first's row, which no job can be linked to any more.)"""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = world.app
    if settled == "worst case":
        await _asked(world)
        real, sent = commands._login_runner, []

        def runner(a):
            async def run(cmd):
                sent.append(cmd)
                out = await real(a)(cmd)
                return ShellOutcome(phase="running", block_state="warm") if len(sent) == 1 else out
            return run

        with monkeypatch.context() as m:
            m.setattr(commands, "_login_runner", runner)
            await server._stop_endpoint(app, jobs="cancel")
    else:
        _answers_on(world, "")
        assert (await _block(app)).status == "up"
        _held(app, 360)
        warmth._mark_reaped(app, app.shapes["compute"], "idled out", None)
        _said(app)
        await _block(app, yes=False)
        app.shapes["compute"].runner = None
    before = {"worst case": 4.2, "clock": 0.4}[settled]
    [row] = _rows(app)
    assert (row["native_id"], job_hold(row)) == (None, pytest.approx(before, abs=0.01)), row
    second = _pilot(world, ran_s=360)
    await _up_on(world, second)
    third = _pilot(world, ran_s=1800)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend) == ("down", pytest.approx(before + 2.4, abs=0.01)), out
    assert [r["native_id"] for r in _rows(app)] == [None, second, third], _rows(app)


async def test_a_job_of_a_block_its_clock_settled_is_not_counted_beside_it(world):  # noqa: F811
    """Its worker named no job, so its row was settled by its clock. Its job was still there when the next stop came,
    and was cancelled with the next block's: that row covers it, and only what follows it is counted."""
    app = world.app
    unnamed = _pilot(world, ran_s=360)
    _answers_on(world, "")
    assert (await _block(app)).status == "up"
    _held(app, 360)
    warmth._mark_reaped(app, app.shapes["compute"], "idled out", None)
    _said(app)
    await _block(app, yes=False)
    app.shapes["compute"].runner = None
    second = _pilot(world, ran_s=360)
    await _up_on(world, second)
    third = _pilot(world, ran_s=1800)
    out = await server._stop_endpoint(app, jobs="cancel")
    assert world.sched.job(unnamed)["state"] == "CANCELLED"
    assert (out.status, out.session_spend) == ("down", pytest.approx(0.4 + 0.4 + 2.0, abs=0.01)), out
    assert [r["native_id"] for r in _rows(app)] == [None, second, third], _rows(app)


async def test_a_replacement_the_accounting_does_not_list_yet_reads_its_worst_case(world):  # noqa: F811
    """It ran and was cancelled; Slurm's accounting lags. Until a reading lists it, it holds the worst case of the
    block it was started in the place of, and the answer says so. (It had read 0, with nothing to say so.)"""
    app = world.app
    first = _pilot(world, ran_s=360)
    await _up_on(world, first)
    second = _pilot(world, ran_s=1800)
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


async def test_a_replacement_no_accounting_will_ever_list_reads_its_worst_case(pbs, monkeypatch):  # noqa: F811
    """PBS with no job history: nothing says what a job that is over billed."""
    app, t = pbs.app, time.time()
    first = pbs.sched.add_job(name="parsl.pbs.1", state="RUNNING", elapsed=360, start_time=t - 360, timelimit_min=60)
    _answers_on(pbs, f"{first}.pbsserver")
    assert (await _block(app, partition="workq")).status == "up"
    _held(app, 360)
    _said(app)
    await governance.tick(app)
    pbs.sched.set(first, state="CANCELLED", elapsed=360, end_time=t)
    second = pbs.sched.add_job(name="parsl.pbs.1", state="RUNNING", elapsed=1800, start_time=t - 1800, timelimit_min=60)
    pbs.sched.knob(no_history=True)

    def release(*_a, **_k):
        pbs.sched.set(second, state="CANCELLED", end_time=t)
        return f"echo released {second}.pbsserver"

    monkeypatch.setattr(scheduler_ops, "_release_cmd_for", release)
    out = await server._stop_endpoint(app)
    assert (out.status, out.session_spend_basis) == ("down", "worst_case"), out
    [own, beside] = _rows(app)
    assert job_hold(beside) == pytest.approx(float(own["worst_case"])) and out.session_spend == pytest.approx(
        0.4 + job_hold(beside), abs=0.01), (out, own, beside)


async def test_what_a_replacement_may_have_billed_keeps_its_room_until_it_is_read(world):  # noqa: F811
    """The block was admitted inside an envelope of the session's jobs, whose cap its yes raised for it alone. It is
    killed, and the two jobs started in its place hold its worst case each there, over that cap: the next job is asked
    about, the operator's ceiling counts them, and the cap is still what was approved. Once they are read, the envelope
    admits again."""
    app = world.app
    eid = (await _confirmed(app, envelope={"cap": 9})).envelope.envelope_id
    first = _pilot(world, ran_s=360)
    await _up_on(world, first)
    warmth._mark_reaped(app, app.shapes["compute"], "its job was cancelled", None)
    world.sched.set(first, state="CANCELLED", elapsed=360)
    more: list[str] = []
    for _ in range(2):
        more.append(_pilot(world, ran_s=90))
        await _a_paused_batchs_release(app)
    world.sched.knob(hide_sacct=more)
    assert (await _block(app, yes=False)).status == "needs_confirmation"   # (told that its block is gone)
    await governance.tick(app)
    led = ledger_session.ledger_of(app)
    assert {r["envelope_id"] for r in _rows(app)} == {eid} and len(_rows(app)) == 3, _rows(app)

    def cap_and_share() -> tuple[float, float]:
        e = led.envelope(eid)
        return e["cap"], led.ceiling_share(e)

    capped = pytest.approx(9.0 + 0.4, abs=0.01)             # (what the block billed stays in: its own yes added it)
    held = pytest.approx(4.2 + 0.4 + 2 * 4.2, abs=0.01)     # the job, the block, the two in its place
    assert cap_and_share() == (capped, held)
    led.reserve_job(eid, "job-x", session=app.session_token, worst_case=4.2, source="pool_block", raise_cap=True)
    led.drop_reservation("job-x", reason="no block came of it")
    assert cap_and_share() == (capped, held)                # one more yes, given back: nothing of it stays
    out = await _submit(app)
    assert (out.phase, out.reason) == ("needs_confirmation", "envelope_exhausted"), out
    world.sched.knob(hide_sacct=[])
    await governance.tick(app)
    assert cap_and_share() == (capped, capped)
    out = await _submit(app)
    assert out.phase in ("queued", "running") and led.envelope(eid)["state"] == "open", (out, led.envelope(eid))


async def test_a_refused_block_takes_no_other_blocks_job(world, monkeypatch):  # noqa: F811
    """The scheduler refused the first block's submission: no job of it ever was, whatever a later release cancels or
    leaves unanswered."""
    app = world.app
    await _asked(world)
    cost.end_block(app.shapes["compute"], app, "refused")
    clock = next(iter(app.block_clocks.values()))
    cost.offer_cancelled(app, clock.endpoint_id, [_pilot(world)])
    cost.release_unread(app, clock.endpoint_id)
    cost.all_gone(app, clock.endpoint_id)
    spend_view.write_clocks(app)
    assert [(r["state"], r["native_id"]) for r in _rows(app)] == [("refused", None)], _rows(app)


@pytest.mark.parametrize("known", ["told", "late"])
async def test_a_blocks_own_job_is_never_taken_for_an_earlier_blocks(world, known):  # noqa: F811
    """A CPU block nobody answered on, let go of for a GPU block of another account, whose job is known — its user
    endpoint told of it, or its worker answered with nobody waiting. One stop ends both: the job is the GPU block's, at
    its rate, on its account's budget. (The older block had taken it: 2 CPU-hours on the wrong account.)"""
    app = world.app
    app.facility.partitions = [*app.facility.partitions, GPU.model_copy(update={"cores": 4})]
    app.facility.allocation_units = AllocationUnits(billing_per_unit=1000, gpu="GPU-hours", cpu="CPU-hours")
    check = await _asked(world)
    assert (await _block(app, partition="gpuA", account="gpu-acct")).status == "provisioning"
    job = _pilot(world, ran_s=1800)
    world.sched.set(job, billing=4000)
    if known == "told":
        app.shapes["compute"].pilots = SeenPilots(jobs=((job, "R", "", ""),), at=time.monotonic(), subject=job,
                                                  exact=True)
    else:
        check.canary_answer = lambda: replace(_ok(job), answered_at=time.monotonic() - 60)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    await governance.tick(app)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_unit"]) == (pytest.approx(2.0, abs=0.01), "GPU-hours"), said
    assert {r["account"]: (r["native_id"], job_hold(r)) for r in _rows(app)} == {
        None: (None, 0.0), "gpu-acct": (job, pytest.approx(2000.0, abs=5))}, _rows(app)


@pytest.mark.parametrize("first,billed,basis", [
    ("running", 4.2, "worst_case"),       # it went out: what it cancelled is not known
    ("cold_start", 0.0, None),            # it never did
])
async def test_a_release_whose_answer_was_lost_is_no_proof_that_no_block_came(world, monkeypatch, first, billed,  # noqa: F811
                                                                              basis):
    """The release's first attempt got no answer; the next finds nothing left. A block it may have cancelled is charged
    its worst case, said to be that, and frees its budget. (It had read "no block came of it", 0.)"""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app, real, sent = world.app, commands._login_runner, []
    await _asked(world)

    def runner(a):
        async def run(cmd):
            sent.append(cmd)
            out = await real(a)(cmd)
            return ShellOutcome(phase=first, block_state="warm") if len(sent) == 1 else out
        return run

    with monkeypatch.context() as m:
        m.setattr(commands, "_login_runner", runner)
        out = await server._stop_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(billed), basis), out
    [row] = _rows(app)
    assert (row["state"], job_hold(row)) == (("done", pytest.approx(4.2)) if billed else ("refused", 0.0)), row
    assert not ledger_session.ledger_of(app).envelopes(facility=governance.facility_key(app), states=("open", "draining"))


async def test_a_job_one_release_named_is_known_whatever_the_next_one_says(world, monkeypatch):  # noqa: F811
    """One stop releases again and again while its check is queued: the first pass names the job it cancelled, the last
    goes unanswered. The next stop, which finds nothing, still knows it."""
    monkeypatch.setenv("HPC_BRIDGE_STOP_CHECK_WAIT_S", "8")
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_ATTEMPTS", "1")
    monkeypatch.setattr(stopping, "_SETTLE_STEP_S", 0.05)
    monkeypatch.setattr(stopping, "_SETTLE_RESERVE_S", 0.0)
    app, real, sent = world.app, commands._login_runner, []
    app.facility.fresh_ueps = True
    check = await _asked(world, fate={"pending": True, "status": "waiting-for-nodes"})
    job = _pilot(world, ran_s=1800)

    def runner(a):
        async def run(cmd):
            sent.append(cmd)
            return await real(a)(cmd) if len(sent) == 1 else ShellOutcome(phase="cold_start", block_state="cold")
        return run

    with monkeypatch.context() as m:
        m.setattr(commands, "_login_runner", runner)
        assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    assert len(sent) > 1
    check.fate = None
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    await governance.tick(app)
    assert [(r["native_id"], job_hold(r)) for r in _rows(app)] == [(job, pytest.approx(2.0, abs=0.01))], _rows(app)


@pytest.mark.parametrize("seen", ["answered", "guessed"])
async def test_a_block_that_ended_by_itself_is_never_free_once_its_job_was_seen(world, seen):  # noqa: F811
    """Its worker answered with nobody waiting, and the user switched partition; or a probe saw its pilot, unable to
    tell it for this block's. The job ran 40 minutes and ended, so the stop's release finds nothing."""
    app = world.app
    check = await _asked(world)
    job = _pilot(world, ran_s=1800)
    if seen == "answered":
        check.canary_answer = lambda: replace(_ok(job), answered_at=time.monotonic() - 60)
        assert (await _block(app, partition="shared", yes=False)).status == "needs_confirmation"
    else:
        app.shapes["compute"].pilots = SeenPilots(jobs=((job, "R", "", ""),), at=time.monotonic(), subject=job)
    world.sched.set(job, state="COMPLETED", elapsed=2400)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    await governance.tick(app)
    said = _said(app)
    assert (said["session_spend"], said["session_spend_basis"]) == (pytest.approx(2.667, abs=0.01), "scheduler"), said
    assert [r["native_id"] for r in _rows(app)] == [job], _rows(app)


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
    """Its release finds nothing, then it waits for a one-time code: the endpoint is still up, the check queued there
    starts a block, and the next teardown cancels it. (The first had given the block's row up as free.)"""
    app, asked = world.app, []
    await _asked(world, fate={"pending": True, "status": "waiting-for-nodes"})

    async def gate(app_, eid, *, fac=None):
        asked.append(eid)
        if len(asked) > 1:
            return None
        app_.teardown_asked_code = True
        return EndpointStatus(status="up", block_state="cold", endpoint_id=eid, notice="the one-time code, please")

    monkeypatch.setattr(stopping, "_teardown_preauth_gate", gate)
    assert (await server._teardown_endpoint(app, jobs="cancel")).status == "up"
    assert [job_hold(r) for r in _rows(app)] == [pytest.approx(4.2)], _rows(app)
    job = _pilot(world, ran_s=1800)
    out = await server._teardown_endpoint(app, jobs="cancel")
    assert (out.status, out.session_spend, out.session_spend_basis) == ("down", pytest.approx(2.0, abs=0.01),
                                                                       "scheduler"), out
    assert [r["native_id"] for r in _rows(app)] == [job], _rows(app)


async def test_a_teardown_that_deleted_the_endpoint_says_that_no_block_came(world):  # noqa: F811
    """Its check was still queued there, and went with the endpoint: nothing can start one now."""
    await _asked(world, fate={"pending": True, "status": "waiting-for-nodes"})
    out = await server._teardown_endpoint(world.app, jobs="cancel")
    assert (out.status, out.session_spend) == ("down", 0.0), out
    assert [r["state"] for r in _rows(world.app)] == ["refused"], _rows(world.app)


async def test_a_campaigns_block_is_never_taken_for_the_sessions(tmp_path):
    """A release cancels every block of the endpoint. A campaign's own is counted by the campaign's row, one no chunk
    ever answered from too: its abort saw it listed."""
    from tests import test_campaign_phase3a as campaigns

    w = campaigns._world(tmp_path)
    c, _batch = await campaigns._with_rows(w, 4)
    uep, proc = campaigns._uep(w.home, c.token)
    theirs = campaigns._job(w.sched, w.home, uep)
    w.sched.set(theirs, elapsed=1800, timelimit_min=60, billing=4)
    w.sched.knob(cancel_lag=6)                                          # COMPLETING for a while: listed, and cancelled
    try:
        await _block(w.app)
        await server._stop_endpoint(w.app, campaigns="cancel", jobs="cancel")
    finally:
        proc.kill()
    led, [row] = ledger_session.ledger_of(w.app), _rows(w.app)
    assert governance.unclaimed(led, row, [theirs, "4242"]) == ["4242"], led.campaign(c.campaign_id)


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

    monkeypatch.setattr(ledger_session, "ledger_if_any", held)
    said = _said(app)
    assert (said["session_spend_unit"], said["session_spend_basis"]) == ("node-hours", "clock"), said
    assert said["session_spend"] == pytest.approx(0.25, abs=0.01), said


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes anywhere")
async def test_a_state_dir_that_cannot_be_written_leaves_the_clocks_own_figure(world):  # noqa: F811
    """No ledger can be made there, as on a network filesystem: the block starts on its own yes, and its hours count.
    (sqlite's own error had come out of the call.)"""
    from hpc_bridge.state import _state_dir

    app, state = world.app, _state_dir()
    state.mkdir(parents=True, exist_ok=True)
    state.chmod(0o500)
    try:
        assert (await _block(app, yes=False)).status == "needs_confirmation"
        up = await _block(app)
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
    await _block(app)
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
    await _block(app)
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
