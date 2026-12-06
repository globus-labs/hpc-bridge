"""Evidence keeps its block (the user's decision #6 of 2026-12-06; the modelling review's M1 C2 + C3, extended to M5 P4).

A task's result, a batch row's result, a pilot probe's reading and a call's own answer are proof of life for the block
they were gathered on: the `Block` record the shape held when they went out (`TaskHandle.block`, batch `_Run.sent_block`,
the probe's block), and no other. A reap, a rejected submission and a switch each start a fresh `Block`, so one rule —
`h.block is rt.block` (warmth._same_block) — ends an old block's evidence for every way a block ends. Before, only a
switch did (`block_epoch`), and the shortcut that skips a check while a task runs counted a task of ANY block:

- D8 (M1's hole): a task that finished on a block since reaped or rejected, polled later, marked the new, still-queued
  block warm; the next command then ran with no check, adopted a block with no job, and the wrong-block guard was off.
- D9 (M5 P4): a task left on a block a stop released made the newly confirmed block read `up` with no check at all.

The clock decision (D9's): while a task sent on an earlier block is still out on the endpoint, the new block's check can
queue behind it on a single-worker block and read `provisioning` while that block bills. Then — and only then — the
spend clock starts at the confirmation. Everywhere else the bill starts at the block's earliest proof (#288).

C3: the cold-start grace clock is the block's own (`Block.cold_since`), so a block never inherits an earlier one's.

Written failing first on edeab7a.
"""
from __future__ import annotations

import asyncio
import dataclasses

import pytest

from hpc_bridge import scheduler_ops, server, warmth
from hpc_bridge.context import Block, ShapeRuntime
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _ensure_endpoint_up, _poll_task, _run_shell
from tests.test_cancel_stop_honesty import _app, _Ctx, _until
from tests.test_server import _FakeRunner, _Res
from tests.test_spend_gate_holes import _warm

_TIMEOUT = CanaryResult(ok=False, error="timeout")
_REJECTED = CanaryResult(ok=False, error="Failed to start block 0: sbatch: error: Batch job submission failed: "
                                          "Invalid account or account/partition combination specified")


async def _left_task_world(ended_by: str):
    """A confirmed block runs `python train.py` past the sync-wait, and that block ends while it runs: a stop's release
    step drops the shape (the P4 scenario: a teardown's release while the call waits), or a reap replaces the block. The
    task is still out on the endpoint. Returns (app, the runtime it was sent on, the shared runner, its answer)."""
    app, rt, runner = _app(timeout=0.3)
    call = asyncio.ensure_future(server._heartbeat(_Ctx(), _run_shell(app, "python train.py", agent_call=True),
                                                   "run_shell"))
    await _until(lambda: rt.inflight == 1)
    if ended_by == "release":
        await warmth._drop_compute_shape(app)
        out = await call
    else:
        out = await call
        async with app.lock:
            warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"   # the reap is told
    assert out.phase == "running" and not runner.futures[-1].done()
    return app, rt, runner, out


@pytest.mark.parametrize("ended_by", ["release", "reap"])
async def test_a_task_left_on_an_ended_block_never_vouches_for_the_next_one(ended_by):
    # D9 (M5 P4): the confirm used to skip its check on the earlier block's task and read `up`, with 0 checks sent
    app, rt, runner, _out = await _left_task_world(ended_by)
    try:
        before = runner.canaries
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert new.block is not rt.block or ended_by == "reap"
        assert runner.canaries == before + 1, "a check is sent for the new block"
        assert up.status == "up" and new.last_canary is not None and new.last_canary.ok   # up on its own check
        # a task of the earlier block was out at the confirmation: the bill runs from it (D9's clock decision)
        assert new.warm_since == new.confirmed_at
    finally:
        runner.settle()


@pytest.mark.parametrize("ended_by", ["release", "reap"])
async def test_a_new_block_queued_behind_the_earlier_blocks_task_is_billed_from_the_confirm(ended_by):
    # a single worker: the new check queues behind the earlier block's task and times out, so the block reads
    # `provisioning` — while it bills. The clock runs from the confirmation until that task is no longer out.
    app, _rt, runner, _out = await _left_task_world(ended_by)
    try:
        runner._canary = _TIMEOUT
        before = runner.canaries
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "provisioning" and runner.canaries > before   # its checks are sent, and queue
        assert new.block.since is None and new.block.job is None   # not adopted: nothing has answered on it
        assert new.warm_since == new.confirmed_at                  # billed from the confirmation, never understated
        assert up.session_spend is not None and up.session_spend > 0
        runner.settle()                                            # the earlier block's task ends
        again = await _ensure_endpoint_up(app, shape="compute")
        # nothing of an earlier block is out now: back to the earliest-proof rule — no clock until the block answers
        assert again.status == "provisioning" and new.warm_since is None and new.spend_accrued > 0
    finally:
        runner.settle()


@pytest.mark.parametrize("ended_by", ["reap", "rejection"])
async def test_a_task_from_an_ended_block_polled_later_vouches_for_nothing(ended_by):
    # D8 (M1's hole): the switch case was closed by block_epoch in 0.1.25; a reap or a rejection bumps no epoch
    app = await _warm()                                                  # job 112, confirmed, warm
    rt = app.shapes["compute"]
    old_runner = rt.runner
    old_runner.pending = True
    out = await _run_shell(app, "sleep 200")
    assert out.phase == "running"
    old_runner.futures[-1].finish(_Res(0, "done", ""))                   # it finished on job 112; not polled yet
    if ended_by == "reap":
        old_runner._canary = _TIMEOUT                                    # job 112 is gone: the check finds it
        res = await _ensure_endpoint_up(app)
        assert res.status == "needs_confirmation" and "did not answer a check" in res.notice
    else:
        old_runner._canary = _REJECTED                                   # the forced check meets a rejected submit
        res = await _ensure_endpoint_up(app)
        assert res.status == "down" and rt.rejection is not None, res
    assert rt.spend_confirmed is False and rt.block.since is None
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, "ok", ""), canary_result=_TIMEOUT)                   # the new block is still queued
    old_runner._canary = _TIMEOUT
    rt.runner_stale = True                                               # (a rejection's rebuild; harmless for a reap)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "provisioning"
    assert rt.warm_since is None             # no task of an earlier block is out: the bill waits for the first proof
    new_runner = rt.runner
    polled = await _poll_task(app, out.task_id)
    assert polled.phase == "complete" and polled.block_state == "cold"   # its result, but no news about the new block
    assert rt.block.warm_confirmed_at is None
    canaries = new_runner.canaries
    nxt = await _run_shell(app, "hostname")
    assert nxt.phase == "cold_start" and new_runner.canaries == canaries + 1 and rt.block.since is None


async def _reaped_mid_wait(app, rt):
    """Reap the block while a call is inside its sync-wait on it (a batch row's sacct read, another session's refused
    command: anything that finds it gone meanwhile)."""
    await _until(lambda: rt.inflight == 1)
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)


async def test_a_result_that_comes_back_after_its_block_ended_in_the_wait_vouches_for_nothing():
    app, rt, runner = _app(timeout=5.0)
    try:
        call = asyncio.ensure_future(_run_shell(app, "make", agent_call=True))
        await _reaped_mid_wait(app, rt)
        runner.futures[-1].set_result(_Res(0, "built", ""))
        out = await call
        assert out.phase == "complete" and out.block_state == "cold"
        assert rt.block.warm_confirmed_at is None
    finally:
        runner.settle()


async def test_a_task_sent_before_its_block_ended_in_the_wait_keeps_that_block():
    # the handle is registered after the sync-wait: it must carry the block the command went out on, not the one the
    # shape holds by then
    app, rt, runner = _app(timeout=0.3)
    try:
        call = asyncio.ensure_future(_run_shell(app, "make", agent_call=True))
        await _reaped_mid_wait(app, rt)
        out = await call
        assert out.phase == "running" and out.block_state == "cold"
        assert app.tasks[out.task_id].block is not rt.block
        assert (await _poll_task(app, out.task_id)).block_state == "cold"   # still running: on the block that ended
        runner.futures[-1].set_result(_Res(0, "built", ""))
        polled = await _poll_task(app, out.task_id)
        assert polled.phase == "complete" and polled.block_state == "cold"
        assert rt.block.warm_confirmed_at is None
    finally:
        runner.settle()


async def test_a_batch_rows_result_from_an_ended_block_vouches_for_nothing():
    from hpc_bridge import batch
    from tests.test_batch_phase1 import _batch_app, _ok_report, _start

    app, rt, runner = await _batch_app()
    out = await _start(app, n=2)
    assert len(runner.futures) == 2
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    runner.futures[0].finish(_ok_report(0))
    await batch.tick(app, out.batch_id)
    assert rt.block.warm_confirmed_at is None   # the row's result, but no news about the block after it


@pytest.mark.parametrize("ended_by", ["reap", "rejection"])
async def test_a_probe_that_ran_while_its_block_ended_records_nothing_on_the_next(monkeypatch, ended_by):
    # the pilot probe runs off the lock: a reap or a rejection meanwhile starts a fresh block, which those pilots, that
    # dead pilot and those words are not about
    app, rt, _runner = _app()
    eid = app.state.endpoint_id

    async def augment(a, endpoint_id, notice, elapsed, login, **_kw):
        if ended_by == "reap":
            warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
        else:
            rt.last_canary = _REJECTED
            warmth._void_rejected(app, rt)
        probe = scheduler_ops.PilotProbe(category="finished", suffix="", jobs=frozenset({"113", "114"}),
                                         died=(("113", "1:0"),), live=(("114", "PD", "Priority", "PENDING"),),
                                         subject="114", exact=True)
        return " — pilot job 113 FINISHED", probe

    monkeypatch.setattr(scheduler_ops, "_augment_provisioning", augment)
    await server._probe_cold_block(app, "compute", rt, eid, 600.0)
    assert rt.pilots is None and rt.dead_pilot is None and rt.probe_said is None


def test_the_cold_start_clock_is_the_blocks_own():
    # C3: never a runtime-wide clock a block can inherit (#19's class: a switch kept the old block's clock, and the new
    # block read "likely REJECTED" at once)
    assert "provisioning_since" not in {f.name for f in dataclasses.fields(ShapeRuntime)}
    assert Block().cold_since is None


@pytest.mark.parametrize("ended_by", ["reap", "rejection", "switch"])
async def test_every_way_a_block_ends_starts_the_next_without_a_cold_clock(ended_by):
    app = await _warm()
    rt = app.shapes["compute"]
    rt.block.cold_since = 1.0
    async with app.lock:
        if ended_by == "reap":
            warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
        elif ended_by == "rejection":
            rt.last_canary = _REJECTED
            warmth._void_rejected(app, rt)
        else:
            warmth._repoint(app, "compute", rt, {"partition": "compute"})
    assert rt.block.cold_since is None
