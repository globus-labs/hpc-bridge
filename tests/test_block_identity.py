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
import time

import pytest

from hpc_bridge import scheduler_ops, server, warmth
from hpc_bridge.context import Block, Reap, ShapeRuntime
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _ensure_endpoint_up, _poll_task, _run_shell
from tests.test_cancel_stop_honesty import _app, _Ctx, _until
from tests.test_server import _FakeRunner, _Res
from tests.test_spend_gate_holes import _ok, _warm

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
        # its own check answered: the bill starts at that proof, as everywhere else — D9's clock is for a block nothing
        # has answered on (review round 1: it was dated back to the confirmation here too)
        assert new.warm_since is not None and new.confirmed_at is not None and new.warm_since > new.confirmed_at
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
        # it ran on the block it went out on — this one, if our check queued behind it — which idles on after it: billed
        # on to the latest that could be (its idle window and the release margin), never cut at the next call (review
        # round 1: it was banked at the call that found the task ended)
        assert again.status == "provisioning" and new.warm_since is not None
        until = new.block.behind_until
        assert until is not None and until >= time.monotonic() + (warmth._idle_window(app) or 0)
        shift = until - time.monotonic() + 1.0                     # …and once that has passed: the history moved back
        for owner, name in ((new, "warm_since"), (new, "confirmed_at"), (new.block, "behind_from"),
                            (new.block, "behind_until")):
            setattr(owner, name, getattr(owner, name) - shift)
        held, started, until = new.spend_accrued, new.warm_since, new.block.behind_until
        nxt = await _ensure_endpoint_up(app, shape="compute")
        assert nxt.status == "provisioning" and new.warm_since is None   # banked to it, not to this call
        assert new.spend_accrued - held == pytest.approx(warmth.node_hours(until - started, warmth._block_nodes(new, app)))
    finally:
        runner.settle()


async def test_the_clock_behind_earlier_work_is_dated_back_to_the_confirmation_once():
    # a clock banked and started again while the earlier work is still out runs on from then: dated back to the
    # confirmation a second time, the span between was billed twice. (A runner rebuild banked it; since review round 2
    # nothing that looks at no block does — the tests below — so this one banks it by hand.)
    app, _rt, runner, _out = await _left_task_world("release")
    try:
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        new = app.shapes["compute"]
        assert new.warm_since == new.confirmed_at
        warmth._bank_warm_interval(new, app)                       # as a runner rebuild does
        banked = new.spend_accrued
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        assert new.warm_since is not None and new.confirmed_at is not None and new.warm_since > new.confirmed_at
        assert new.spend_accrued == banked
    finally:
        runner.settle()


async def _behind_world():
    """The D9 world: a release left the earlier block's task out, and the new block's check queues behind it. Returns
    (app, the new runtime, the shared runner); its clock runs from the confirmation."""
    app, _rt, runner, _out = await _left_task_world("release")
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    new = app.shapes["compute"]
    assert new.warm_since == new.confirmed_at and new.spend_accrued == 0
    return app, new, runner


async def test_a_call_that_sends_no_check_never_stops_the_clock_behind_earlier_work():
    # review round 2 (N1): one status read found the manager offline, sent no check, and banked the clock; the next call
    # started it again at that call — never back to where it stopped (the date-back is once) — so the stretch between,
    # the earlier task still out, was in no figure. A call that sends no check never starts the clock, nor stops it.
    app, new, runner = await _behind_world()
    try:
        app.facility.workers, before = 0, runner.canaries          # the manager reads offline, once
        await _ensure_endpoint_up(app, shape="compute")
        assert runner.canaries == before
        assert new.warm_since == new.confirmed_at and new.spend_accrued == 0
        app.facility.workers = 1
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        assert new.warm_since == new.confirmed_at and new.spend_accrued == 0
    finally:
        runner.settle()


async def test_a_call_that_sends_no_check_after_the_earlier_work_ended_keeps_its_idle_bound():
    # …and the first call to find that work ended, sending no check, banked it then: the next call found it banked and
    # never started it again, so the block the work ran on was billed to no idle bound
    app, new, runner = await _behind_world()
    try:
        runner.settle()                                             # the earlier block's task ends
        app.facility.workers = 0
        await _ensure_endpoint_up(app, shape="compute")
        assert new.warm_since == new.confirmed_at
        until = new.block.behind_until
        assert until is not None and until >= time.monotonic() + (warmth._idle_window(app) or 0)
    finally:
        runner.settle()


async def test_a_call_that_raises_never_stops_the_clock_behind_earlier_work(monkeypatch):
    # …nor a call whose status read raised: it banked the clock as "nothing could be checked"
    app, new, runner = await _behind_world()
    try:
        async def unreachable(*_a, **_k):
            raise ConnectionError("the web service did not answer")

        monkeypatch.setattr(warmth, "ensure_warm", unreachable)
        await _ensure_endpoint_up(app, shape="compute")
        monkeypatch.undo()
        assert new.warm_since == new.confirmed_at and new.spend_accrued == 0
    finally:
        runner.settle()


async def test_a_runner_rebuild_never_stops_the_clock_behind_earlier_work():
    # …nor a runner rebuild inside a call (a failed dispatch, a new login): it banked the clock, and the same call started
    # it again at its end. (Here the earlier work is a call still in its sync-wait: a poll handle defers the rebuild.)
    app, rt, runner = _app(timeout=5.0)
    call = asyncio.ensure_future(_run_shell(app, "python train.py", agent_call=True))
    try:
        await _released_mid_wait(app, rt)
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        new = app.shapes["compute"]
        assert new.warm_since == new.confirmed_at
        new.runner_stale = True
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        assert new.warm_since == new.confirmed_at and new.spend_accrued == 0
    finally:
        runner.settle()
        await call


async def test_a_poll_that_finds_the_manager_offline_never_stops_the_clock_behind_earlier_work():
    # review round 3 (N5): after a reap the earlier block's task shares the runtime, so a poll of it that found the
    # manager offline (one status read) called it orphaned and banked the runtime's clock — D9's — for good: nothing
    # started it again while that task ran on. The poll still lets the task go; the clock runs to that work's idle bound.
    app, _rt, runner, out = await _left_task_world("reap")
    try:
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        new = app.shapes["compute"]
        assert new.warm_since == new.confirmed_at
        banked = new.spend_accrued                                  # the reaped block's, on the same runtime
        app.facility.workers = 0
        assert (await _poll_task(app, out.task_id)).phase == "failed"            # orphaned: its endpoint reads gone
        app.facility.workers = 1
        assert new.warm_since == new.confirmed_at and new.spend_accrued == banked
        until = new.block.behind_until
        assert until is not None and until >= time.monotonic() + (warmth._idle_window(app) or 0)
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        assert new.warm_since == new.confirmed_at
    finally:
        runner.settle()


async def test_the_clock_behind_a_task_presumed_lost_ends_at_that_presumption_and_its_idle_bound():
    # review round 3 (4): the earlier task never resolved (lost) and the new block never answered: D9 billed every call
    # on, with no end (10 node-hours on a block only queued). A poll handle pending past its ceiling and the grace is
    # presumed lost (`_overdue`): it is earlier work no longer, and the clock ends idle + 65 s after that presumption.
    app, new, runner = await _behind_world()
    try:
        (h,) = [h for h in app.tasks.values() if not h.future.done()]
        shift = 10 * 3600.0                                         # ten hours on, no call since the confirmation
        for owner, name in ((new, "warm_since"), (new, "confirmed_at"), (new.block, "behind_from"), (h, "submitted_at")):
            setattr(owner, name, getattr(owner, name) - shift)
        started = new.warm_since
        assert warmth._overdue(h) and not h.future.done()
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        assert new.warm_since is None                               # banked: ended, not running on
        lost, idle = h.submitted_at + h.ceiling_s + warmth._LOST_TASK_GRACE_S, warmth._idle_window(app)
        until = lost + idle + warmth._RELEASE_BOUND_S if idle else lost
        assert new.block.behind_until == pytest.approx(until)
        assert new.spend_accrued == pytest.approx(warmth.node_hours(until - started, warmth._block_nodes(new, app)))
        assert new.spend_accrued < 10 * warmth._block_nodes(new, app)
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


# ---- review round 1 (on 91973c9): every kind of our work keeps its block --------------------------------------------

async def test_a_call_still_in_its_sync_wait_on_a_gone_block_never_vouches_for_the_next():
    # P1: the check-skipping shortcut counted the RUNTIME's calls in their sync-wait, of any block: after a reap the
    # confirm read `up` with no check sent, and took the gone block's job from its last check
    app, rt, runner = _app(timeout=5.0)
    runner._canary = _ok("112")
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    call = asyncio.ensure_future(_run_shell(app, "make", agent_call=True))
    try:
        await _reaped_mid_wait(app, rt)                          # job 112 found gone while `make` waits on it
        runner._canary = _TIMEOUT                                # nothing answers for the next block yet
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
        before = runner.canaries
        st = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        assert runner.canaries > before, "a check is sent for the new block"
        assert st.status == "provisioning" and rt.block.since is None and rt.block.job is None
        assert warmth._guard_job(rt) is None                     # the next command is never guarded for job 112
        assert rt.warm_since == rt.confirmed_at                  # D9: that call is earlier work its check may queue behind
    finally:
        runner.settle()
        await call


async def test_a_call_in_its_sync_wait_on_this_block_still_vouches_for_it():
    # the other side of the shortcut: our call waiting on THIS block is liveness — a forced check meanwhile would queue
    # behind it on a single worker and read as a reap (#21). Counted on the block it went out on (`Block.waiting`).
    app, rt, runner = _app(timeout=5.0)
    runner._canary = _ok("112")
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    call = asyncio.ensure_future(_run_shell(app, "make", agent_call=True))
    try:
        await _until(lambda: rt.inflight == 1)
        assert rt.block.waiting == 1
        runner._canary, before = _TIMEOUT, runner.canaries
        st = await _ensure_endpoint_up(app, shape="compute")
        assert st.status == "up" and runner.canaries == before and rt.reap.why is None
    finally:
        runner.settle()
        await call
    assert rt.inflight == 0 and rt.block.waiting == 0           # handed back with the call


async def test_a_batch_row_out_on_this_block_still_vouches_for_it():
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    await _start(app, n=2)
    assert rt.batch_inflight == 2 and rt.block.rows == 2
    runner._canary, before = _TIMEOUT, runner.canaries
    st = await _ensure_endpoint_up(app, shape="compute")
    assert st.status == "up" and runner.canaries == before and rt.reap.why is None


async def _batch_reaped_by_a_refusal():
    """A confirmed batch block (job 101) runs two rows; row 0 reaches job 102 and refuses, and the batch's own path reaps
    the block (batch._settle_result) with row 1 still out on it. Returns (app, rt, runner)."""
    from hpc_bridge import batch
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert rt.block.job == "101"
    out = await _start(app, n=2)
    assert len(runner.futures) == 2 and rt.batch_inflight == 2
    guard = app.batches[out.batch_id].guards[(0, 1)]
    runner.futures[0].finish(_Res(86, "", f"HPCB_WRONG_BLOCK {guard.nonce} 102\n"))
    await batch.tick(app, out.batch_id)
    assert rt.reap.why is not None and rt.batch_inflight == 1    # its last check, still job 101's, refreshed by no one
    assert rt.last_canary is not None and rt.last_canary.worker_job == "101"
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    return app, rt, runner


async def test_a_batch_row_still_out_on_a_gone_block_never_vouches_for_the_next():
    # P2: the shortcut counted the runtime's batch rows, of any block
    app, rt, runner = await _batch_reaped_by_a_refusal()
    before = runner.canaries
    st = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert runner.canaries > before, "a check is sent for the new block"
    assert st.status == "provisioning" and rt.block.job is None and warmth._guard_job(rt) is None
    assert rt.warm_since == rt.confirmed_at                      # D9: the row is earlier work


async def test_a_batch_row_collected_no_longer_vouches_for_its_block():
    # review round 2 (N4): a collected row comes off its block's count too (`batch._drop`) — left up, the block would
    # read `up` on it for good, with no check sent
    from hpc_bridge import batch
    from tests.test_batch_phase1 import _batch_app, _ok_report, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=2)
    for i, f in enumerate(runner.futures[:2]):
        f.finish(_ok_report(i))
    await batch.tick(app, out.batch_id)
    assert rt.batch_inflight == 0 and rt.block.rows == 0
    rt.block.warm_confirmed_at = None                            # past its freshness: the next call checks
    runner._canary, before = _TIMEOUT, runner.canaries
    await _ensure_endpoint_up(app, shape="compute")
    assert runner.canaries > before, "no row is out: a check is sent"


@pytest.mark.parametrize("lost_at", ["heartbeat", "admission", "resume"])
async def test_a_batch_whose_lease_another_server_took_leaves_no_counts_behind(monkeypatch, lost_at):
    # review round 2 (N2): the run was let go with its rows' counts still up, and nothing here ticks it again — after a
    # reap they read as earlier work for good, and D9's clock never ended. Its rows still out are the ledger's, which the
    # lease holder collects.
    from hpc_bridge import batch, ledger
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=6)
    assert rt.batch_inflight > 0 and rt.block.rows == rt.batch_inflight
    led = batch.ledger_of(app)
    if lost_at == "heartbeat":
        monkeypatch.setattr(type(led), "heartbeat", lambda self, *a, **k: False)
        await batch.tick(app, out.batch_id)
    elif lost_at == "admission":
        def taken(self, *_a, **_k):
            raise ledger.NotLeaseHolder(out.batch_id)

        monkeypatch.setattr(type(led), "reserve", taken)
        await batch.tick(app, out.batch_id)
    else:
        monkeypatch.setattr(type(led), "take_lease", lambda self, bid, owner, **_k: ledger.Lease(False, owner, 0.0))
        await server._run_batch(app, batch_id=out.batch_id)
    monkeypatch.undo()
    assert out.batch_id not in app.batches
    assert rt.batch_inflight == 0 and rt.block.rows == 0
    for f in runner.futures:                                     # the rows end on the endpoint (the holder collects)
        if not f.done():
            f.finish(_Res(0, "", ""))
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    runner._canary = _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute")              # the reap is told
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    assert not warmth._earlier_block_work(app, "compute", rt) and rt.warm_since is None


async def _let_go_world(monkeypatch):
    """A confirmed batch block runs two rows, and another server takes the batch's lease: this one lets the run go
    (batch._let_go) with both rows still running on the endpoint. Returns (app, rt, runner)."""
    from hpc_bridge import batch
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=2)
    monkeypatch.setattr(type(batch.ledger_of(app)), "heartbeat", lambda self, *a, **k: False)
    await batch.tick(app, out.batch_id)
    monkeypatch.undo()
    assert out.batch_id not in app.batches and rt.batch_inflight == 0
    assert len(runner.futures) == 2 and not any(f.done() for f in runner.futures)
    return app, rt, runner


async def test_rows_a_let_go_batch_still_runs_are_earlier_work_after_a_reap(monkeypatch):
    # review round 3 (N7): the rows of a run let go still run on the endpoint, where the next block's check queues
    # behind them — as D9 supposes — but they were counted nowhere, so its clock never started. Kept (`let_go_rows`)
    # until they end, or until their walltime and the batch's hold margin pass.
    app, rt, runner = await _let_go_world(monkeypatch)
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    runner._canary = _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute")              # the reap is told
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    assert warmth._earlier_block_work(app, "compute", rt) and rt.warm_since == rt.confirmed_at
    app.state = dataclasses.replace(app.state, endpoint_id="another-eid")   # bound elsewhere: they run there, not here
    assert not warmth._earlier_block_work(app, "compute", rt)
    app.state = dataclasses.replace(app.state, endpoint_id="fake-eid")
    for r in app.let_go_rows:                                    # past their bound: presumed ended
        r.until = time.monotonic() - 1.0
    assert not warmth._earlier_block_work(app, "compute", rt)


async def test_rows_a_let_go_batch_still_runs_hold_off_the_idle_presumption(monkeypatch):
    # …and while they run they hold its block busy, as the batch's own rows do: it is never presumed idle-released
    app, rt, runner = await _let_go_world(monkeypatch)
    back = (warmth._idle_window(app) or 0) + warmth._IDLE_GRACE_S + 60.0
    for name in ("warm_confirmed_at", "last_proof_at"):
        if getattr(rt.block, name) is not None:
            setattr(rt.block, name, getattr(rt.block, name) - back)
    assert warmth._idle_window(app) and warmth._presumed_idle_released(app, "compute", rt) is None
    for f in runner.futures:
        f.finish(_Res(0, "", ""))                                # they end: the block idles on its own clock again
    assert warmth._presumed_idle_released(app, "compute", rt) is not None


async def test_a_first_confirmation_takes_its_job_from_its_own_blocks_answer_only():
    # the adoption read the runtime's last check, whichever block had answered it: here job 101's, the block the
    # batch's reap found gone — and the wrong-block guard then expected that block. A row of THIS block out (the
    # shortcut's own case: no check is sent) dates the block, but names no job it has not answered with.
    app, rt, _runner = await _batch_reaped_by_a_refusal()
    rt.block.rows = 1                                            # a row sent on this block, out
    st = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert st.status == "up" and rt.block.since is not None
    assert rt.block.job != "101" and warmth._guard_job(rt) != "101"


async def test_a_refusal_of_an_earlier_block_never_reaps_a_later_one_with_the_same_job():
    # `_settle_refusals` takes in a refused command of THIS block only: a requeued job keeps its id, so a refusal from
    # the block before says nothing about a later block that is job 112 again (mutant: by runtime, not by block)
    app = await _warm()                                          # job 112, confirmed, warm
    rt = app.shapes["compute"]
    rt.runner.pending = True
    out = await _run_shell(app, "sleep 200")
    handle = app.tasks[out.task_id]
    assert handle.guard is not None
    handle.future.finish(_Res(86, "", f"HPCB_WRONG_BLOCK {handle.guard.nonce} 113\n"))   # refused on job 113
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    rt.spend_confirmed, rt.reap = True, Reap()                   # confirmed again, and job 112 (requeued) answered
    rt.block.since, rt.block.job = time.monotonic(), "112"
    async with app.lock:
        warmth._settle_refusals(app, "compute", rt)
    assert rt.reap.why is None and rt.block.job == "112" and rt.spend_confirmed


async def test_a_rejected_confirmation_starts_no_clock_while_earlier_work_is_out():
    # a terminal verdict (a `down`) never leaves a clock, nor bills the block it refused (mutant: behind ignores it)
    app, _rt, runner, _out = await _left_task_world("release")
    try:
        runner._canary = _REJECTED
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "down", up
        assert new.warm_since is None and new.spend_accrued == 0
    finally:
        runner.settle()


async def test_a_confirmation_that_sent_no_check_starts_no_clock():
    # the manager reports offline: no check went out, so none can queue behind the earlier work (mutant: no `checked`)
    app, _rt, runner, _out = await _left_task_world("release")
    try:
        app.facility.workers = 0
        before = runner.canaries
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert runner.canaries == before and up.status != "up", up
        assert new.warm_since is None and new.spend_accrued == 0
    finally:
        runner.settle()


async def _released_mid_wait(app, rt):
    """A stop's release step drops the shape while a call is still inside its sync-wait on it (no handle yet)."""
    await _until(lambda: rt.inflight == 1)
    await warmth._drop_compute_shape(app)


async def test_a_call_still_waiting_on_a_released_block_is_earlier_work():
    # the confirm meets only a call in its sync-wait on the runtime a release retired (`_released_waiting`): its check
    # can queue behind it all the same (mutant: that call dropped from the earlier work)
    app, rt, runner = _app(timeout=5.0)
    call = asyncio.ensure_future(_run_shell(app, "python train.py", agent_call=True))
    try:
        await _released_mid_wait(app, rt)
        runner._canary = _TIMEOUT
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "provisioning" and not app.tasks     # no handle: only the waiting call is out
        assert new.warm_since == new.confirmed_at
    finally:
        runner.settle()
        await call


async def test_a_block_on_a_user_endpoint_of_its_own_queues_behind_nothing():
    # review round 1 (6b): where each confirmation gets its own compute user endpoint (`fresh_ueps`), the new block's
    # check never waits behind work on the endpoint the earlier block was on — no clock until it answers
    app, rt, runner = _app(timeout=5.0)
    app.facility.fresh_ueps = True
    call = asyncio.ensure_future(_run_shell(app, "python train.py", agent_call=True))
    try:
        await _released_mid_wait(app, rt)
        runner._canary = _TIMEOUT
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "provisioning" and new.user_endpoint_config.get("hpcb_block")   # moved to its own
        assert new.warm_since is None and new.spend_accrued == 0
    finally:
        runner.settle()
        await call


async def test_a_proven_block_whose_check_errs_with_no_idle_window_is_banked_not_started_again(monkeypatch):
    # a block that has answered is out of D9's reach (mutant: `block.since is None` dropped): a later check that fails
    # with an error, with no idle window to bound a hold, stops its clock — earlier work still out or not
    app, _rt, runner, _out = await _left_task_world("release")   # the earlier block's task stays out throughout
    try:
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "up" and new.block.since is not None
        monkeypatch.setattr(warmth, "_idle_window", lambda _app: None)
        runner._canary = CanaryResult(ok=False, error="TaskExecutionFailed: the worker died")
        again = await _ensure_endpoint_up(app, shape="compute")
        assert again.status != "up" and new.warm_since is None
    finally:
        runner.settle()
