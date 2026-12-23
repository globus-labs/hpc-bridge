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
from types import SimpleNamespace

import pytest

from hpc_bridge import pool_backend, scheduler_ops, server, warmth
from hpc_bridge.context import Block, Reap
from hpc_bridge.core import Core
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _ensure_endpoint_up, _poll_task, _run_shell
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _login_through
from tests.test_cancel_stop_honesty import _app, _Ctx, _until, released  # noqa: F401  (a fixture: a stop's release)
from tests.test_spend_gate_holes import _ok, _warm

_TIMEOUT = CanaryResult(ok=False, error="timeout")
_REJECTED = CanaryResult(ok=False, error="Failed to start block 0: sbatch: error: Batch job submission failed: "
                                          "Invalid account or account/partition combination specified")


class _ToolCtx(_Ctx):
    """An MCP Context as the tools themselves get one (the boundary): its session."""

    def __init__(self, app):
        self.request_context = SimpleNamespace(lifespan_context=Core(app))


def _past_their_ceilings(app) -> None:
    """Every command on the bound endpoint's record of commands sent is past its ceiling: none holds a stop, nor the
    block's idle presumption (warmth._lost_commands)."""
    for c in app.commands_sent.get(app.state.endpoint_id or "", []):
        c.ceiling_at = time.time() - 1


async def _left_task_world(ended_by: str, *, mep: bool = False):
    """A confirmed block runs `python train.py` past the sync-wait, and that block ends while it runs: a stop's release
    step drops the shape (the P4 scenario: a teardown's release while the call waits), or a reap replaces the block. The
    task is still out on the endpoint (`mep`: a facility endpoint's). Returns (app, the runtime it was sent on, the
    shared runner, its answer)."""
    app, rt, runner = _app(mep=mep, timeout=0.3)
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
    # started it again while that task ran on. Review round 4 (N8): the poll let the handle go with its task still
    # running, and the clock was then dated to end idle + 65 s after that poll. The task is out until its own end: the
    # clock runs on to that end's idle bound.
    app, _rt, runner, out = await _left_task_world("reap")
    try:
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        new = app.shapes["compute"]
        assert new.warm_since == new.confirmed_at
        banked = new.spend_accrued                                  # the reaped block's, on the same runtime
        h = app.tasks[out.task_id]
        app.facility.workers = 0
        assert (await _poll_task(app, out.task_id)).phase == "failed"            # orphaned: its endpoint reads gone
        app.facility.workers = 1
        assert out.task_id not in app.tasks and not h.future.done()             # let go, and still running
        assert new.warm_since == new.confirmed_at and new.spend_accrued == banked
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        assert new.warm_since == new.confirmed_at and new.block.behind_until is None   # no end while it runs
        runner.settle()                                             # the task ends on the endpoint…
        assert h.done_at is not None
        h.done_at -= 30.0                                           # …half a minute before the next call
        assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
        idle = warmth._idle_window(app)
        until = h.done_at + idle + warmth._RELEASE_BOUND_S if idle else h.done_at
        assert new.block.behind_until == pytest.approx(until, abs=1e-6) and new.warm_since == new.confirmed_at
    finally:
        runner.settle()


async def test_the_clock_behind_a_task_that_never_resolves_runs_on_and_says_so():
    # review round 4 (N8): a task's ceiling runs from its start on a worker, its handle's clock from the submit, so a
    # task pending past its ceiling and the grace (`_overdue`) may only be queued — behind the very block confirmed now
    # (round 3 took it for lost and ended the clock). Only evidence ends D9's clock: ten hours on, it still runs, and
    # the answer says why and how that ends. (The accepted cost: a task that is truly lost holds it until a teardown.)
    app, new, runner = await _behind_world()
    try:
        ((tid, h),) = [(t, h) for t, h in app.tasks.items() if not h.future.done()]
        shift = 10 * 3600.0                                         # ten hours on, no call since the confirmation
        for owner, name in ((new, "warm_since"), (new, "confirmed_at"), (new.block, "behind_from"), (h, "submitted_at")):
            setattr(owner, name, getattr(owner, name) - shift)
        assert warmth._overdue(h)
        up = await server.ensure_endpoint_up(_ToolCtx(app), shape="compute")   # the MCP tool's answer
        assert up.status == "provisioning" and new.warm_since == new.confirmed_at and new.block.behind_until is None
        assert up.session_spend is not None and up.session_spend >= 10 * warmth._block_nodes(new, app)
        assert tid in (up.notice or "") and "poll_task" in (up.notice or "")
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
    from hpc_bridge import work_queue
    from tests.test_batch_phase1 import _batch_app, _ok_report, _start

    app, rt, runner = await _batch_app()
    out = await _start(app, n=2)
    assert len(runner.futures) == 2
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    runner.futures[0].finish(_ok_report(0))
    await work_queue.tick_batch(app, out.batch_id)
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
    the block (work_queue._settle_answer) with row 1 still out on it. Returns (app, rt, runner)."""
    from hpc_bridge import work_queue
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert rt.block.job == "101"
    out = await _start(app, n=2)
    assert len(runner.futures) == 2 and rt.batch_inflight == 2
    guard = app.batches[out.batch_id].sent["0.1"].note.guard
    runner.futures[0].finish(_Res(86, "", f"HPCB_WRONG_BLOCK {guard.nonce} 102\n"))
    await work_queue.tick_batch(app, out.batch_id)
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
    # review round 2 (N4): a collected row comes off its block's count too (`work_queue._drop`) — left up, the block would
    # read `up` on it for good, with no check sent
    from hpc_bridge import work_queue
    from tests.test_batch_phase1 import _batch_app, _ok_report, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=2)
    for i, f in enumerate(runner.futures[:2]):
        f.finish(_ok_report(i))
    await work_queue.tick_batch(app, out.batch_id)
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
    from hpc_bridge import ledger, ledger_session, work_queue
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=6)
    assert rt.batch_inflight > 0 and rt.block.rows == rt.batch_inflight
    led = ledger_session.ledger_of(app)
    if lost_at == "heartbeat":
        monkeypatch.setattr(type(led), "heartbeat", lambda self, *a, **k: False)
        await work_queue.tick_batch(app, out.batch_id)
    elif lost_at == "admission":
        def taken(self, *_a, **_k):
            raise ledger.NotLeaseHolder(out.batch_id)

        monkeypatch.setattr(type(led), "reserve", taken)
        await work_queue.tick_batch(app, out.batch_id)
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
    (`live_work.let_go`) with both rows still running on the endpoint. Returns (app, rt, runner)."""
    from hpc_bridge import ledger_session, work_queue
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=2)
    monkeypatch.setattr(type(ledger_session.ledger_of(app)), "heartbeat", lambda self, *a, **k: False)
    await work_queue.tick_batch(app, out.batch_id)
    monkeypatch.undo()
    assert out.batch_id not in app.batches and rt.batch_inflight == 0
    assert len(runner.futures) == 2 and not any(f.done() for f in runner.futures)
    return app, rt, runner


async def test_rows_a_let_go_batch_still_runs_are_earlier_work_after_a_reap(monkeypatch):
    # review round 3 (N7): the rows of a run let go still run on the endpoint, where the next block's check queues
    # behind them — as D9 supposes — but they were counted nowhere, so its clock never started. Kept (`let_go_rows`)
    # until they end. Review round 4 (N8): round 3 also ended them at a guessed bound (walltime + hold margin from the
    # let-go), which a row queued behind a relaunch passes while it still runs. They end on evidence only: their own
    # future, or the ledger's row settled by the server that holds the batch now.
    from hpc_bridge import ledger, ledger_session

    app, rt, runner = await _let_go_world(monkeypatch)
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    runner._canary = _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute")              # the reap is told
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    assert len(warmth._earlier_block_work(app, "compute", rt)) == 2 and rt.warm_since == rt.confirmed_at
    app.state = dataclasses.replace(app.state, endpoint_id="another-eid")   # bound elsewhere: they run there, not here
    assert not warmth._earlier_block_work(app, "compute", rt)
    app.state = dataclasses.replace(app.state, endpoint_id="fake-eid")
    led = ledger_session.ledger_of(app)
    (bid,) = {t["batch_id"] for t in led._con.execute("select batch_id from task").fetchall()}
    first, second = led.tasks(bid, states=ledger.HOLDING)
    led._con.execute("update task set attempt = attempt + 1 where batch_id = ? and idx = ?",   # the holder sent it
                     (bid, int(first["idx"])))                                                  # again: a new attempt
    assert len(warmth._earlier_block_work(app, "compute", rt)) == 1   # the other still runs: no time ends it
    led.settle(bid, int(second["idx"]), int(second["attempt"]), "lost", only_from=ledger.HOLDING)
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


# ---- review round 4 (written failing first on 186c876) ---------------------------------------------------------------

async def test_a_task_queued_past_its_ceiling_behind_a_relaunch_is_still_earlier_work():
    # N8 (R4A): reaped at its walltime while the task ran, the task is relaunched: it waits for the next block — the one
    # confirmed now — and that block's check queues behind it there. Pending past its ceiling and the grace counted from
    # its submit, round 3 took it for lost (`_overdue`), so D9's clock never started while that block ran it.
    app, _rt, runner, out = await _left_task_world("reap")
    try:
        h = app.tasks[out.task_id]
        h.submitted_at -= h.ceiling_s + warmth._LOST_TASK_GRACE_S + 1
        assert warmth._overdue(h)
        runner._canary = _TIMEOUT
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "provisioning" and new.warm_since == new.confirmed_at
    finally:
        runner.settle()


async def test_a_task_whose_result_the_client_lost_is_still_earlier_work():
    # N8: only evidence ends the earlier work, and a future that failed on the client's side alone is none — the SDK's
    # result watcher quit ("SDK thread quit unexpectedly."), which fails every open future while the tasks run on, on
    # the endpoint, where the next block's check queues behind them. Round 3 read that failure as the task's end.
    app, _rt, runner, out = await _left_task_world("reap")
    try:
        h = app.tasks[out.task_id]
        h.future.task_id = out.task_id                                # the web service registered it
        h.future.set_exception(RuntimeError("SDK thread quit unexpectedly."))
        runner._canary = _TIMEOUT
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        new = app.shapes["compute"]
        assert up.status == "provisioning" and new.warm_since == new.confirmed_at and new.block.behind_until is None
    finally:
        runner.settle()


async def test_while_the_clock_runs_behind_earlier_work_each_answer_says_why_and_how_it_ends():
    # N8: the figure grew on a block that read provisioning, and no answer said why. Each answer that carries
    # session_spend names the earlier block's task still out and what ends that — while it is out, and only then.
    app, _new, runner = await _behind_world()
    ctx = _ToolCtx(app)
    try:
        ((tid, _h),) = [(t, h) for t, h in app.tasks.items() if not h.future.done()]
        for answer in (await server.ensure_endpoint_up(ctx, shape="compute"), await server.poll_task(tid, ctx)):
            said = answer.notice or ""
            assert "counted from its confirmation" in said and f"poll_task({tid!r})" in said, said
            # its handle is live here, so a stop would refuse (round 5, F1: the way named is one that would end it)
            assert "stop_endpoint refuses" in said and "teardown_endpoint ends it" in said, said
            assert (await server.stop_endpoint(ctx)).status == "up"
        runner.settle()
        done = await server.poll_task(tid, ctx)
        assert done.phase == "complete" and "counted from its confirmation" not in (done.notice or "")
    finally:
        runner.settle()


async def test_a_block_left_while_its_clock_runs_behind_earlier_work_is_counted_on():
    # N9 (R4D): a re-bind left the block — its check still queued behind the earlier task there, so it may still bill —
    # and, nothing having answered on it, its clock was banked at the re-bind with no tail. It keeps counting on its
    # own record until that work ends, then to the idle window and the release margin after that end.
    from hpc_bridge import connect, cost
    from tests.fakes import FakeFacility, fake_entry

    app, _rt, runner, out = await _left_task_world("reap")
    try:
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        new = app.shapes["compute"]
        for owner, name in ((new, "warm_since"), (new, "confirmed_at"), (new.block, "behind_from")):
            setattr(owner, name, getattr(owner, name) - 60.0)         # a minute on: past the figure's 1 s floor
        since, nodes, idle = new.warm_since, warmth._block_nodes(new, app), warmth._idle_window(app)
        banked = new.spend_accrued + app.released_spend               # the reaped block's
        h = app.tasks[out.task_id]
        async with app.lock:
            await connect._rebind(app, "polaris", fake_entry(id="polaris", facility_key="alcf"), FakeFacility())
        first = cost._total_session_spend(app)
        await asyncio.sleep(0.2)
        assert cost._total_session_spend(app) > first                  # still counted after the re-bind…
        warmth._settle_left_behind(app)                                # …and after an answer, while the task runs:
        assert len(app.left_behind) == 1                               # nothing ends it but its own end
        runner.settle()                                                # the earlier block's task ends there
        assert h.done_at is not None
        st = await _ensure_endpoint_up(app, shape="compute")           # any answer reads where it stands
        until = h.done_at + idle + warmth._RELEASE_BOUND_S if idle else h.done_at
        assert st.session_spend == pytest.approx(banked + warmth.node_hours(until - since, nodes), rel=1e-6)
    finally:
        runner.settle()


@pytest.mark.usefixtures("released")
@pytest.mark.parametrize("ends", ["stop", "teardown"])
async def test_a_block_left_behind_earlier_work_ends_with_its_endpoints_blocks(ends):
    # N9: …and once every block of that endpoint has ended — an SSH stop's confirmed release there, after a re-bind
    # back to it, or its teardown — the block left there has ended with them: its clock stops, though the earlier task
    # it queued behind never resolved here (its handle went with the re-bind; its own future never resolves). While the
    # service says that task still runs, a stop refuses on it, as on any command whose handle was dropped (review round
    # 7, F2); once the service says it ended, the stop's confirmed release ends the block left there.
    from hpc_bridge import connect, cost
    from hpc_bridge.lifecycle import EndpointState
    from tests.fakes import FakeFacility, fake_entry
    from tests.support.runners import _sdk_get_task

    app, _rt, runner, out = await _left_task_world("reap")
    try:
        app.tasks[out.task_id].future.task_id = "uuid-1"
        runner.lookup = _sdk_get_task()                               # the service: it still runs
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        async with app.lock:
            await connect._rebind(app, "polaris", fake_entry(id="polaris", facility_key="alcf"), FakeFacility())
            await connect._rebind(app, "fake", fake_entry(id="fake", facility_key="test"), FakeFacility())
        app.state = EndpointState(endpoint_id="fake-eid")         # the endpoint it was left on, bound again
        app.facility.workers = 1                                      # (online: an offline one is never refused on)
        assert [b.endpoint_id for b in app.left_behind] == ["fake-eid"]
        if ends == "stop":
            refused = await server._stop_endpoint(app)
            assert refused.status == "up" and "uuid-1" in (refused.notice or "") and app.left_behind, refused
            runner.lookup = _sdk_get_task(ok_ids=("uuid-1",))         # the service: it ended (its future never says)
        st = await (server._stop_endpoint(app) if ends == "stop" else server._teardown_endpoint(app))
        assert st.status == "down" and not app.left_behind, st
        first = cost._total_session_spend(app)
        await asyncio.sleep(0.05)
        assert cost._total_session_spend(app) == first
    finally:
        runner.settle()


@pytest.mark.usefixtures("released")
async def test_a_block_that_came_up_during_the_stop_leaves_the_ones_left_behind_counted(monkeypatch):
    # The release was confirmed, but a worker answered after its last cancel: a block is up there still, so nothing says
    # the one left behind earlier work ended — the answer is `draining`, and its clock had stopped all the same.
    from hpc_bridge import stopping
    from hpc_bridge.context import LeftBehind, TaskHandle
    from tests.support.runners import _PendingFuture

    app, rt, runner = _app()
    try:
        rt.block.warm_confirmed_at = time.monotonic()
        handle = TaskHandle(future=_PendingFuture(), shape="compute", session_id="default", command="sleep 60",
                            submitted_at=time.monotonic(), ceiling_s=60)
        app.left_behind.append(LeftBehind(since=time.monotonic(), nodes=1, work=[handle], endpoint_id="fake-eid"))
        monkeypatch.setattr(stopping, "_answered_since", lambda *_a: True)
        st = await server._stop_endpoint(app)
        assert st.status == "draining" and len(app.left_behind) == 1, st
    finally:
        runner.settle()


async def test_a_row_of_an_earlier_block_refusing_on_the_confirmed_block_leaves_that_block_alone():
    # N10 (R4C): a row sent on job 101, which a check then found gone, reached the block the user confirmed next (job
    # 102) and refused there, as its guard must — and the batch's refusal path reaped that new block, the confirmed one:
    # spend asked again, D9's clock banked. A refusal is evidence about the block its row went out on only.
    from hpc_bridge import session_shell, work_queue
    from tests.test_batch_phase1 import _batch_app, _start

    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=2)
    guard = app.batches[out.batch_id].sent["0.1"].note.guard
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    ok, runner._canary = runner._canary, _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute")                    # the reap is told
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    confirmed = rt.block
    assert rt.warm_since == rt.confirmed_at                            # D9: the rows are earlier work
    runner.futures[0].finish(_Res(session_shell.WRONG_BLOCK_EXIT, "",
                                  f"{session_shell.WRONG_BLOCK_MARKER} {guard.nonce} 102\n"))
    await work_queue.tick_batch(app, out.batch_id)
    assert rt.block is confirmed and rt.spend_confirmed and rt.reap.why is None
    assert rt.warm_since == rt.confirmed_at
    st = await work_queue.status(app, out.batch_id, detail="page")
    assert {r.index: r.state for r in st.results}[0] == "backlog"      # it ran nothing: back in the backlog
    runner._canary = dataclasses.replace(ok, worker_job="102")
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "up"   # the confirmed block answers: up


async def test_word_that_an_earlier_blocks_job_ended_leaves_the_confirmed_block_alone(monkeypatch):
    # N10: …nor does the scheduler's word that job 101 ended (sacct CANCELLED, read by the batch's evidence pass): it
    # reaped the block confirmed since, and retired its config. That job is the block a check had already found gone.
    from types import SimpleNamespace

    from hpc_bridge import work_queue
    from tests.test_batch_phase1 import _batch_app, _start

    def runner_for(_app):
        async def run(cmd):
            if "HPCB_JOB_STATE" in cmd and "-j 101 " in cmd:
                return SimpleNamespace(stdout="HPCB_JOB_STATE squeue= sacct=CANCELLED pbs= uep=\n")
            return SimpleNamespace(stdout="")
        return run

    _login_through(monkeypatch, runner_for)
    app, rt, runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    out = await _start(app, n=2)
    async with app.lock:
        warmth._mark_reaped(app, rt, "the block was found gone (a test's reap)", None)
    runner._canary = _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute")                    # the reap is told
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    confirmed = rt.block
    app.ledger._con.execute("update task set admitted_at = admitted_at - 600 where batch_id = ?", (out.batch_id,))
    await work_queue.tick_batch(app, out.batch_id)
    st = await work_queue.status(app, out.batch_id, detail="page")
    assert {r.state for r in st.results} <= {"lost", "backlog"}         # job 101's rows: settled on its evidence
    assert rt.block is confirmed and rt.spend_confirmed and rt.reap.why is None
    assert not app.ledger.retired(app.state.endpoint_id, pool_backend.uec_hash(rt))   # the confirmed block's config stays


@pytest.mark.parametrize("stale", [False, True])
async def test_word_that_the_confirmed_blocks_own_job_ended_still_reaps_it(monkeypatch, stale):
    # The other side of N10's rule: rows this process never sent (a dead server's: no block record of theirs here) on
    # the confirmed block's own job (`Block.job`) — that job ending IS the block's end: it is reaped and the batch
    # pauses, as before. (A guard on round 4's own gate: it passes on 186c876.) Review round 5: with the run's own note
    # of its block job stale (`stale`: it still names an earlier block until the next admission), the block was not
    # reaped there — only the batch paused, until a later check found it gone. Reaped at once (red on 1f341b7).
    from hpc_bridge import work_queue
    from tests.test_batch_phase1 import _batch_app, _start

    def runner_for(_app):
        async def run(cmd):
            if "HPCB_JOB_STATE" in cmd and "-j 101 " in cmd:
                return SimpleNamespace(stdout="HPCB_JOB_STATE squeue= sacct=CANCELLED pbs= uep=\n")
            return SimpleNamespace(stdout="")
        return run

    _login_through(monkeypatch, runner_for)
    app, rt, _runner = await _batch_app()
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert rt.block.job == "101"
    out = await _start(app, n=6)   # (a backlog stays: the batch pauses rather than ends)
    run = app.batches[out.batch_id]
    run.sent.clear()   # as a dead server's rows: nothing of theirs in this process, their job read from the ledger's
    if stale:
        run.backend.block_job = "099"
    app.ledger._con.execute("update task set sent_job = '101', admitted_at = admitted_at - 600 where batch_id = ? "
                            "and state = 'in_flight'", (out.batch_id,))
    await work_queue.tick_batch(app, out.batch_id)
    assert rt.reap.why is not None and "101" in rt.reap.why
    b = app.ledger.batch(out.batch_id)
    assert b["state"] == "needs_confirmation" and "reaped" in b["pause_reason"]   # paused: the user's yes is owed
    assert app.ledger.retired(app.state.endpoint_id, pool_backend.uec_hash(rt))


# ---- review round 5 (written failing first on 1f341b7) ---------------------------------------------------------------

@pytest.mark.usefixtures("released")
async def test_where_a_stop_would_end_the_clock_the_note_names_the_stop():
    # F1 (R5A): a poll that found the manager offline let the earlier task's handle go (`Block.behind_held` keeps it).
    # Where a stop releases the block and ends the clock, the note must name the stop: it said the stop refuses and
    # named a teardown, which deletes the endpoint. Since review round 7 (F2) a stop refuses on that command inside its
    # ceiling — the note says so, and the stop does — and releases past it: then the note names the stop, which ends
    # the clock (`draining`, not `down`: the command's own future still says it may be queued).
    from hpc_bridge import cost

    app, _rt, runner, out = await _left_task_world("reap")
    ctx = _ToolCtx(app)
    try:
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        app.facility.workers = 0
        await _poll_task(app, out.task_id)                            # orphaned: its handle let go of here
        app.facility.workers = 1
        said = (await server.ensure_endpoint_up(ctx, shape="compute")).notice or ""
        assert "stop_endpoint refuses" in said and "stop_endpoint ends it" not in said, said
        refused = await server.stop_endpoint(ctx)
        assert refused.status == "up" and "can't stop yet" in (refused.notice or "") and "compute" in app.shapes
        _past_their_ceilings(app)
        said = (await server.ensure_endpoint_up(ctx, shape="compute")).notice or ""
        assert "counted from its confirmation" in said and "stop_endpoint ends it" in said, said
        assert "teardown_endpoint" not in said and "poll_task(" not in said, said
        st = await server.stop_endpoint(ctx)
        assert st.status == "draining" and "compute" not in app.shapes, st   # released
        first = cost._total_session_spend(app)
        await asyncio.sleep(0.05)
        assert cost._total_session_spend(app) == first                # the stop ended it, as the note said
    finally:
        runner.settle()


async def test_a_task_whose_result_the_client_lost_is_never_named_for_a_poll():
    # F1 (R5B): its future failed on the client's side alone (the SDK's result watcher quit), so the task runs on and
    # stays earlier work — and the note said poll_task says when it ends, while a poll answers `failed` at once. It is
    # named for what it is, with a way that ends it: as a command whose result was lost, polled or not, a stop asks the
    # service first and refuses while it runs, so a teardown (review round 6, N1, and its follow-up: the tests below).
    app, _rt, runner, out = await _left_task_world("reap")
    ctx = _ToolCtx(app)
    try:
        h = app.tasks[out.task_id]
        h.future.task_id = out.task_id
        h.future.set_exception(RuntimeError("SDK thread quit unexpectedly."))
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        for _ in range(2):   # before a poll, and after one: a stop asks the service first, and refuses while it runs
            said = (await server.ensure_endpoint_up(ctx, shape="compute")).notice or ""
            assert "counted from its confirmation" in said and "stop_endpoint refuses" in said, said
            assert "poll_task(" not in said, said
            await server.poll_task(out.task_id, ctx)
    finally:
        runner.settle()


# ---- review round 6 (written failing first on 4666bee) ---------------------------------------------------------------

async def test_where_a_stop_refuses_on_a_lost_command_the_note_never_says_the_stop_ends_it(monkeypatch):
    # N1 (R6G): the earlier task's future failed on the client's side alone, and a poll kept it as a command whose
    # result was lost: a stop looks it up and refuses while the service says it still runs (`_lost_command_refusal`).
    # The note read the busy refusal alone, and said a stop ends it. Both read one predicate now (`_lost_commands`).
    from tests.support.runners import _sdk_get_task

    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app, _rt, runner, out = await _left_task_world("reap")
    ctx = _ToolCtx(app)
    try:
        h = app.tasks[out.task_id]
        h.future.task_id = "uuid-1"
        h.future.set_exception(RuntimeError("SDK thread quit unexpectedly."))
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        await _poll_task(app, out.task_id)                            # kept: a command whose result was lost
        runner.lookup = _sdk_get_task()                               # the service: it still runs
        said = (await server.ensure_endpoint_up(ctx, shape="compute")).notice or ""
        assert "counted from its confirmation" in said and "stop_endpoint refuses" in said, said
        assert "stop_endpoint ends it" not in said, said
        st = await server.stop_endpoint(ctx)
        assert st.status == "up" and "can't stop yet" in (st.notice or "") and "uuid-1" in (st.notice or ""), st
    finally:
        runner.settle()


# ---- review round 6's follow-up (written failing first on 5e165d5) ---------------------------------------------------

async def _lost_never_polled(monkeypatch):
    """The D9 world, its earlier task's future failed on the client's side alone and never polled: its handle is as the
    failure left it, and the command is on the record of commands sent (`AppCtx.commands_sent`) alone."""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app, _rt, runner, out = await _left_task_world("reap")
    h = app.tasks[out.task_id]
    h.future.task_id = "uuid-1"
    h.future.set_exception(RuntimeError("SDK thread quit unexpectedly."))
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    assert not app.sent_checks.get(app.state.endpoint_id)         # never polled: nothing kept it
    return app, runner, out, h


async def test_a_lost_command_never_polled_holds_the_stop_and_its_poll_is_unchanged(monkeypatch):
    # A command whose result the client lost and that nobody polled was invisible to the stop: it released the block
    # while the command may still run, and the endpoint can start a block for it — billing on after the stop. The stop
    # refuses on it as on a polled one, the note says so, and the poll after says what it says today.
    from tests.support.runners import _sdk_get_task

    app, runner, out, h = await _lost_never_polled(monkeypatch)
    ctx = _ToolCtx(app)
    try:
        runner.lookup = _sdk_get_task()                               # the service: it still runs
        said = (await server.ensure_endpoint_up(ctx, shape="compute")).notice or ""
        assert "stop_endpoint refuses" in said and "stop_endpoint ends it" not in said, said
        st = await server.stop_endpoint(ctx)
        assert st.status == "up" and "can't stop yet" in (st.notice or "") and "uuid-1" in (st.notice or ""), st
        assert "whose result the client lost" in (st.notice or ""), st.notice   # named as a polled one is
        assert app.tasks.get(out.task_id) is h and not app.sent_checks.get(app.state.endpoint_id)   # nothing taken
        polled = await server.poll_task(out.task_id, ctx)
        assert polled.phase == "failed" and "SDK thread quit unexpectedly" in (polled.stderr_snippet or ""), polled
        assert "Dispatch error: RuntimeError" in (polled.notice or ""), polled.notice
    finally:
        runner.settle()


@pytest.mark.usefixtures("released")
async def test_a_lost_command_never_polled_keeps_a_stop_from_down_while_it_cannot_be_read(monkeypatch):
    # The evidence a `down` needs (`warmth._our_checks`): a lost command the service cannot be asked about never holds
    # the stop, which releases, but the endpoint may still start a block for it — it was not in that evidence, so the
    # stop said `down`, spend stopped.
    app, runner, _out, _h = await _lost_never_polled(monkeypatch)
    ctx = _ToolCtx(app)
    try:
        def unreadable(_tid):
            raise RuntimeError("the service could not be reached")

        runner.lookup = unreadable
        st = await server.stop_endpoint(ctx)
        assert st.status == "draining" and st.spend_stopped is not True, st
    finally:
        runner.settle()


async def test_a_lost_command_that_appears_while_a_stop_releases_keeps_it_from_down(monkeypatch):
    # The stop's last look under its lock (`late`: what appeared while the release ran) read the kept checks alone, so a
    # command on the record of commands sent whose result the client lost meanwhile, never polled, was in no list.
    from concurrent.futures import Future

    from tests.test_cancel_stop_honesty import _app as _plain_app

    app, rt, runner = _plain_app(timeout=0.3)
    try:
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"

        async def release(_app, _eid, *_rest, **_kw):
            fut: Future = Future()
            fut.task_id = "uuid-2"                                    # type: ignore[attr-defined]
            fut.set_exception(RuntimeError("SDK thread quit unexpectedly."))
            async with app.lock:                                      # (as a dispatch notes its command)
                warmth._note_command_sent(app, "compute", rt, fut, None, 60.0)
            return True, "released 1 block"

        monkeypatch.setattr(scheduler_ops, "_release_blocks_over_login", release)
        st = await server._stop_endpoint(app)
        assert st.status == "draining" and st.spend_stopped is not True, st
    finally:
        runner.settle()


async def test_a_lost_command_never_polled_is_counted_as_left_on_its_endpoint(monkeypatch):
    # A bind elsewhere names the tasks of ours the old endpoint may still hold (`warmth._unresolved_count`): read from
    # what this process holds as well as the record on disk, a lost command nobody polled was in neither in memory.
    app, runner, _out, _h = await _lost_never_polled(monkeypatch)
    try:
        assert warmth._unresolved_count(app, app.state.endpoint_id, ([], None)) == 1
    finally:
        runner.settle()


async def test_a_block_left_on_an_endpoint_torn_down_since_names_the_users_cancel():
    # Round 6's nit: after a teardown whose release was not confirmed, a block let go of there while D9's clock ran on
    # it still read "until a stop_endpoint or teardown_endpoint there releases it (connect_facility back to it first)",
    # though the endpoint is deleted: no stop of ours can end it now. It names the user's own cancel, as on a facility
    # endpoint.
    async def cold(_app, _eid, *_rest, **_kw):
        return False, "login channel cold"

    app, _rt, runner, out = await _left_task_world("reap")
    ctx = _ToolCtx(app)
    mp = pytest.MonkeyPatch()
    try:
        mp.setattr(scheduler_ops, "_release_blocks_over_login", cold)
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        app.facility.workers = 0
        await _poll_task(app, out.task_id)                            # orphaned: its handle let go of here
        app.facility.workers = 1
        # past its ceiling the command no longer holds the stop (inside it the stop refuses while it may run: review
        # round 7, F2), so the stop goes on and lets the block go
        _past_their_ceilings(app)
        assert (await server.stop_endpoint(ctx)).status == "draining"  # not confirmed: the block is let go of
        assert len(app.left_behind) == 1
        assert (await server.teardown_endpoint(ctx)).status == "down"   # the endpoint is deleted, the release cold
        said = (await server.status_tool(ctx)).notice or ""
        assert "cannot end that block" in said and "scancel" in said and "counted on" in said, said
        assert "stop_endpoint or teardown_endpoint there" not in said, said
    finally:
        mp.undo()
        runner.settle()


async def test_the_note_rides_the_mcp_answer_alone():
    # F1 (b): `_fills_spend` wraps the inner `_tool(app, …)` helpers too — among them the login runner's `_run_shell`,
    # whose outcome a stop reads and quotes — so internal outcomes carried the note, and a stop's answer quoted it. Only
    # the MCP tool's own answer says it, once.
    app, _new, runner = await _behind_world()
    try:
        ((tid, _h),) = [(t, h) for t, h in app.tasks.items() if not h.future.done()]
        for inner in (await _ensure_endpoint_up(app, shape="compute"), await _poll_task(app, tid)):
            assert "counted from its confirmation" not in (inner.notice or ""), inner.notice
        outer = await server.ensure_endpoint_up(_ToolCtx(app), shape="compute")
        assert (outer.notice or "").count("counted from its confirmation") == 1, outer.notice
    finally:
        runner.settle()


async def test_a_block_left_on_a_facility_endpoint_says_it_counts_on_and_how_the_user_ends_it():
    # F1 (c): a block a facility endpoint's re-bind, stop or detach let go of while D9's clock ran on it has nothing to
    # end it here if its earlier work never resolves (no cancel channel there, no stop of ours ends it), while the note
    # said it was counted "until that work ends". It says what is true — hpc-bridge can neither end the block nor see
    # that work end, so it is counted on — and the user's own way: the block job's cancel on the facility.
    from hpc_bridge import connect
    from tests.fakes import FakeFacility, fake_entry

    app, _rt, runner, _out = await _left_task_world("reap", mep=True)
    try:
        runner._canary = _TIMEOUT
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        said = (await server.status_tool(_ToolCtx(app))).notice or ""   # bound to it: no stop of ours ends it either
        assert "cannot end it on a facility endpoint" in said and "scancel <job>" in said, said
        async with app.lock:
            await connect._rebind(app, "polaris", fake_entry(id="polaris", facility_key="alcf"), FakeFacility())
        said = (await server.status_tool(_ToolCtx(app))).notice or ""
        assert "cannot end that block, nor see that work end" in said and "counted on" in said, said
        assert "scancel <job>" in said and "squeue -u $USER" in said, said
        assert len(app.left_behind) == 1                              # (counted on its own record, as round 4 has it)
    finally:
        runner.settle()


# ---- review round 7 (written failing first on 6bc7323) ---------------------------------------------------------------

async def _command_out(monkeypatch, *, lost: bool = False, task_id: str | None = "cmd-1"):
    """An SSH endpoint's confirmed block runs `sleep 3000` past the sync-wait: task cmd-1, on the record of commands
    sent (`AppCtx.commands_sent`) and on disk. `lost`: its future then failed on the client's side alone (the SDK's
    result watcher quit), never polled — the task lives on. `task_id` None: the SDK has no id for it yet. The service
    says it is still pending. Returns (app, runner, the call's answer)."""
    from tests.support.runners import _sdk_get_task
    from tests.support.sessions import _job_answer, _ssh_app

    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_app()
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=_job_answer("112"), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    out = await _run_shell(app, "sleep 3000", agent_call=True)
    assert out.phase == "running", out
    fut = runner.futures[-1]
    fut.task_id = task_id
    await asyncio.sleep(0.3)                                          # the id watcher writes its task id, as live
    await warmth._flush_all(app, timeout=5.0)
    if lost:
        fut.fail(RuntimeError("SDK thread quit unexpectedly."))
    runner.lookup = _sdk_get_task()
    return app, runner, out


async def test_a_command_whose_handle_a_poll_orphaned_holds_the_stop_while_it_runs(monkeypatch):
    # F2 (R7C): a poll found the manager offline and dropped the handle (ORPHANED) while the task stayed queued at the
    # service; the manager came back. The command was still on the record of commands sent, and on disk — but the stop
    # skips the rows this process wrote there, and read only the lost futures from the record: it released the block
    # and said `down`, spend stopped, while the endpoint could start a block to run it. It refuses while the service
    # says the command runs; past its ceiling it holds nothing, and the stop releases (never a hold for good).
    from tests.support.sessions import _scripted_login

    app, _runner, out = await _command_out(monkeypatch)
    app.facility.manager_up = False
    assert "ORPHANED" in ((await _poll_task(app, out.task_id)).notice or "")
    app.facility.manager_up = True
    assert out.task_id not in app.tasks                               # its handle is gone
    log = _scripted_login(monkeypatch, releases=["released 112\n", "released none\n"])
    st = await server._stop_endpoint(app)
    assert st.status == "up" and "can't stop yet" in (st.notice or "") and "cmd-1" in (st.notice or ""), st
    assert not log                                                    # nothing released under it
    assert server._stop_would_refuse(app)                             # the note reads the same list
    for c in app.commands_sent[app.state.endpoint_id]:
        c.ceiling_at = time.time() - 1                                # past its ceiling
    assert not server._stop_would_refuse(app)
    st = await server._stop_endpoint(app)
    assert st.status == "draining" and st.spend_stopped is not True, st   # released; the service still lists it
    assert log                                                        # (the release ran)


async def test_a_command_a_rebind_dropped_holds_the_stop_once_the_endpoint_is_bound_again(monkeypatch):
    # F2 (R7D): a re-bind drops every handle (`_drop_all_shapes`) while the command runs, with no refusal there; the
    # session is bound to the endpoint again (the fake facilities share one endpoint id). The record still listed the
    # command, and the stop said `down`, spend stopped.
    from hpc_bridge import connect
    from tests.fakes import FakeFacility, fake_entry
    from tests.support.sessions import _scripted_login

    app, _runner, out = await _command_out(monkeypatch)
    eid = app.state.endpoint_id
    away = FakeFacility()
    away.workers = 1
    async with app.lock:
        await connect._rebind(app, "polaris", fake_entry(id="polaris", facility_key="alcf"), away)
    assert out.task_id not in app.tasks                               # its handle went with the old binding
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up" and app.state.endpoint_id == eid
    log = _scripted_login(monkeypatch, releases=["released 112\n"])
    st = await server._stop_endpoint(app)
    assert st.status == "up" and "can't stop yet" in (st.notice or "") and "cmd-1" in (st.notice or ""), st
    assert not log


async def test_an_unconfirmed_teardown_banks_a_block_with_a_lost_command_as_one_with_it_running(monkeypatch):
    # F1 (R7E): the same block with the same work on it — the command running, or its result lost while the service
    # says it is pending — was banked to its walltime's end (7200 s) in the one case and to the failure + its idle
    # window + 65 s (965 s) in the other: the lost command's handle carried the failure's stamp (`done_at`), so the
    # block read idle from then on. A lost command inside its ceiling is work on its block, as a running one is.
    from hpc_bridge import cost
    from tests.test_mep_stop_names_block import _age

    async def cold(_app, _eid, *_rest, **_kw):
        return False, "login channel cold"

    monkeypatch.setattr(scheduler_ops, "_release_blocks_over_login", cold)
    banked = {}
    for lost in (False, True):
        app, _runner, _out = await _command_out(monkeypatch, lost=lost)
        rt = app.shapes["compute"]
        rt.user_endpoint_config["walltime"] = "02:00:00"
        _age(rt, 300)                                                 # the block came up 300 s ago
        assert warmth._work_on_block(app, "compute", rt)
        assert (await server._teardown_endpoint(app)).status == "down"
        banked[lost] = cost._total_session_spend(app) * 3600 / warmth._block_nodes(rt, app)
    assert banked[False] == pytest.approx(7380, abs=2), banked       # to its walltime's end + 3 min: "busy"
    assert banked[True] == pytest.approx(banked[False], abs=2), banked


async def test_a_lost_command_holds_off_the_idle_presumption_until_its_ceiling(monkeypatch):
    # F1 (R7F): with the command running, the block is never presumed idle-released; with it lost — the same block, the
    # same work — it was presumed gone 600 s after the failure, the next ensure_endpoint_up asked for a new
    # confirmation, and session_spend fell to 665 node-seconds and stayed there. Inside its ceiling a lost command holds
    # off the presumption as a running one does. Past it, it holds nothing — the block is presumed gone after its idle
    # window — and its ceiling is the last the block may have been busy: the bill never falls back to before it.
    from hpc_bridge import cost
    from tests.support.sessions import _skew

    skew = _skew(monkeypatch)
    app, _runner, _out = await _command_out(monkeypatch, lost=True)
    rt = app.shapes["compute"]
    rt.user_endpoint_config["walltime"] = "02:00:00"
    skew[0] += 1200                                                   # past the 600 s idle window
    assert warmth._presumed_reaped(app, "compute", rt) is None
    up = await _ensure_endpoint_up(app)
    assert up.status == "up", up
    before = cost._total_session_spend(app) * 3600
    assert before >= 1200, before
    skew[0] += 600
    assert cost._total_session_spend(app) * 3600 >= before + 599
    skew[0] += 1400
    (c,) = app.commands_sent[app.state.endpoint_id]
    c.ceiling_at = time.time() - 700                                  # its ceiling passed 700 s ago
    at = cost._total_session_spend(app) * 3600
    gone = await _ensure_endpoint_up(app)
    assert gone.status == "needs_confirmation", gone                  # presumed idle-released: no hold for good
    after = cost._total_session_spend(app) * 3600
    # banked to its ceiling + the idle window + 65 s (35 s ago) — not to the last confirmation + them (1335 s ago)
    assert after >= at - 100, (at, after)


async def test_a_lost_command_a_stops_lookup_found_ended_is_counted_nowhere_after(monkeypatch):
    # N1 (R7A): the stop's lookup found the command ran (`AppCtx.resolved_checks`) and the stop said `down`; yet the
    # count of what the endpoint may still hold said 1, and a later poll kept the command again as lost. A poll after
    # the stop answers as one without it.
    from tests.support.runners import _sdk_get_task
    from tests.support.sessions import _scripted_login

    app, runner, out = await _command_out(monkeypatch, lost=True)
    eid = app.state.endpoint_id
    runner.lookup = _sdk_get_task(ok_ids=("cmd-1",))
    _scripted_login(monkeypatch, releases=["released 112\n"])
    st = await server._stop_endpoint(app)
    assert st.status == "down" and st.spend_stopped is True, st
    assert warmth._unresolved_count(app, eid, ([], None)) == 0
    polled = await _poll_task(app, out.task_id)
    assert not [c for c in app.sent_checks.get(eid, []) if c.tid == "cmd-1"], app.sent_checks
    assert warmth._unresolved_count(app, eid, ([], None)) == 0
    assert not server._stop_would_refuse(app)
    control, _r, out2 = await _command_out(monkeypatch, lost=True)
    alone = await _poll_task(control, out2.task_id)
    assert (polled.phase, polled.exit_code, polled.stderr_snippet) == (alone.phase, alone.exit_code,
                                                                        alone.stderr_snippet), (polled, alone)
    assert polled.phase == "failed" and "Dispatch error: RuntimeError" in (polled.notice or ""), polled


# ---- the lost-command follow-up (written failing first on 0c56d27) ---------------------------------------------------

async def test_on_an_offline_endpoint_a_stop_never_waits_out_a_lost_commands_ceiling(monkeypatch):
    # A stop refused on a command whose result the client lost while the service said it ran — on an endpoint whose
    # manager is offline too, where nothing can be cancelled through it and "call stop_endpoint again" looped until the
    # command's ceiling (up to the block's walltime). There it answers at once: `draining`, spend NOT stopped, the
    # command named, and what ends it — its own end, or the user's cancel of the block's job. Review round 1 of
    # 6583ca2 (LC1B): it answered `down` with `spend_stopped` false, and sent three releases to the offline endpoint,
    # which queue there and run once it is back, maybe under the command. Nothing is released, and the shape and its
    # clock stay as a refusal leaves them. Where the endpoint may still be up (its status cannot be read), it refuses.
    # Once the service says the command ended, the stop goes on as it does with nothing of ours out.
    from tests.support.runners import _sdk_get_task
    from tests.support.sessions import _scripted_login

    app, runner, _out = await _command_out(monkeypatch, lost=True)
    rt = app.shapes["compute"]

    async def unreadable(_eid):
        raise RuntimeError("the web service could not be reached")

    async def offline(_eid):
        return False

    monkeypatch.setattr(app.facility, "manager_online", unreadable)
    log = _scripted_login(monkeypatch, releases=[None] * 3)            # (nothing goes through an offline endpoint)
    st = await server._stop_endpoint(app)
    assert st.status == "up" and "can't stop yet" in (st.notice or "") and not log, st   # may be up: it refuses
    monkeypatch.setattr(app.facility, "manager_online", offline)
    st = await server._stop_endpoint(app)
    notice = st.notice or ""
    assert st.status == "draining" and st.spend_stopped is False and not log, (st, log)   # nothing released
    assert "reads OFFLINE" in notice and "(task cmd-1) may still be running on a block already submitted" in notice
    assert "`scancel 112` in their own terminal" in notice, notice     # the block's job, from the record
    assert "Do not call stop_endpoint again while it is offline" in notice, notice
    assert app.shapes.get("compute") is rt and rt.warm_since is not None   # its clock runs on: never banked to now
    runner.lookup = _sdk_get_task(ok_ids=("cmd-1",))                  # the service: it ended
    st = await server._stop_endpoint(app)
    assert st.status == "down" and "ORPHANED" in (st.notice or "") and st.spend_stopped is not False, st


async def test_one_offline_read_never_lets_a_stop_release_under_a_command_that_runs(monkeypatch):
    # Review round 1 of 6583ca2 (LC1A): the manager read offline once — the stop's one look — and online after. The
    # stop stepped aside for the command the service says still runs, sent a release that confirmed, dropped the shape
    # as released and banked its clock to now, not to the walltime's end: a block the endpoint relaunches for the
    # command is then counted nowhere. One offline read releases nothing; the shape and its clock stay.
    from tests.support.sessions import _scripted_login

    app, _runner, _out = await _command_out(monkeypatch, lost=True)
    rt = app.shapes["compute"]
    reads = []

    async def blip(_eid):
        reads.append(1)
        return len(reads) > 1                                         # offline on the first read only

    monkeypatch.setattr(app.facility, "manager_online", blip)
    log = _scripted_login(monkeypatch, releases=["released 112\n"])
    st = await server._stop_endpoint(app)
    assert not log, (st, log)                                         # no release under it
    assert st.status == "draining" and st.spend_stopped is False, st
    assert app.shapes.get("compute") is rt and rt.warm_since is not None and warmth._work_on_block(app, "compute", rt)
    st = await server._stop_endpoint(app)                             # online again: it refuses, as before
    assert st.status == "up" and "can't stop yet" in (st.notice or "") and not log, st


async def test_a_lost_command_with_no_task_id_yet_is_named_by_when_it_was_sent(monkeypatch):
    # A command whose handle a poll dropped (ORPHANED) before the SDK had its task id was named "(task unknown id)" by
    # the stop's refusal, and not at all by its `draining`. It is named from what is known: when it was sent to the
    # compute block, and that its task id is not known yet — never an id it does not have.
    from hpc_bridge.notices.phrases import _wall_clock
    from tests.support.sessions import _scripted_login

    app, _runner, out = await _command_out(monkeypatch, task_id=None)
    (c,) = app.commands_sent[app.state.endpoint_id]
    sent = f"(sent at {_wall_clock(c.sent_at)}, its task id not known yet)"
    app.facility.manager_up = False
    assert "ORPHANED" in ((await _poll_task(app, out.task_id)).notice or "")
    app.facility.manager_up = True
    st = await server._stop_endpoint(app)
    assert st.status == "up", st
    assert f"can't stop yet: hpc-bridge's command whose result the client lost {sent} may still be running" in (
        st.notice or ""), st.notice
    _past_their_ceilings(app)                                         # the stop releases; the command is still out
    _scripted_login(monkeypatch, releases=["released 112\n"])
    st = await server._stop_endpoint(app)
    assert st.status == "draining" and f"whose result the client lost {sent}" in (st.notice or ""), st
