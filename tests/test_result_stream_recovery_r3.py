"""Review round 3 of the lost-result fix (feat/login-worker-recovery at 7c02f36): the reviewer's probes T1–T4 as tests,
under the round's rule — WHEN IN DOUBT, SEND NO CHECK AND NEVER REAP, and never write into the SDK's own future.

T1  After a sleep, open poll handles the service cannot be read for send NO check (it would queue behind our own
    command and read as the block gone): held off (`HANDLES_UNREAD`, round 4), never a reap; looked again next call.
T2  A success read by task id is a success, whatever the result watcher is doing — never "pending", never a timeout.
T3  A handle a look settles is dated by when its task ended, never by the look.
T4  Nothing of ours is ever written into the SDK's future: a check's verdict stays in the runner, a poll handle's in a
    future of our own.
"""
from __future__ import annotations

import time

import pytest

from hpc_bridge import runner as runner_mod
from hpc_bridge import server, warmth
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.runner import HANDLES_UNREAD, GlobusRunner
from hpc_bridge.server import _poll_task
from tests.test_result_stream_recovery import _CANARY_OUT, _DeadStream, _Res, _Service
from tests.test_result_stream_recovery_r1 import _app, _Watcher

pytest.importorskip("globus_compute_sdk")


@pytest.fixture(autouse=True)
def _short_check_wait(monkeypatch):
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)


def _billed_block_running_a_command(unproven: bool):
    """A warm billed compute block whose worker runs a long command of ours (a poll handle), the host just woken."""
    svc, made = _Service(), []
    app = _app(svc, made)
    app.state = EndpointState(endpoint_id="fake-eid")
    rt = server._shape_runtime(app, "compute")
    rt.runner = GlobusRunner("fake-eid", executor_factory=lambda: made.append(_DeadStream(svc)) or made[-1],
                             timeout=0.05, walltime=3600.0)
    rt.spend_confirmed = True
    rt.block.since = time.monotonic() - 600
    rt.block.job = "4242"
    fut = rt.runner.submit("python train.py")          # running on the block's worker: no result yet
    tid = warmth._register_task(app, "compute", "default", "python train.py", fut, 3600.0, runtime=rt, block=rt.block)
    rt.block.warm_confirmed_at = None                   # voided by note_wake (a billed shape)
    rt.handles_unproven = unproven
    return svc, made, app, rt, tid


# ---- T1 ---------------------------------------------------------------------------------------------------------------

async def test_t1_unreadable_handles_after_a_wake_send_no_check_and_never_reap_a_billed_block():
    svc, made, app, rt, _tid = _billed_block_running_a_command(unproven=True)

    def down(ids):
        raise ConnectionError("network unreachable")

    svc.get_task_batch = down
    sends = sum(len(m.sent) for m in made)
    state = await warmth._confirm_worker(app, "compute", force=False)
    assert state == "provisioning" and sum(len(m.sent) for m in made) == sends   # no check
    assert rt.reap.why is None and rt.block.job == "4242" and rt.spend_confirmed  # never a reap
    assert rt.last_canary is not None and rt.last_canary.error == HANDLES_UNREAD
    assert rt.handles_unproven                                                   # looked up again next call


async def test_a_block_found_gone_while_an_earlier_check_is_looked_up_gets_no_new_check():
    """The check takes the place of one never answered, which is looked up first. Another call finds the block gone in
    that time, so the user's yes is used up: a check sent now would start a block nobody agreed to."""
    svc, made, app, rt, _tid = _billed_block_running_a_command(unproven=True)
    await rt.runner.canary(timeout=0.02)
    check = rt.runner._canary_fut
    rt.runner._canary_submitted_at -= runner_mod._CANARY_MAX_WAIT_S + 1   # so the next one is sent in its place
    svc.done(made[0].sent[0].task_id, _Res("done\n"), ago=30.0)           # the command ended: it vouches for nothing
    look_up, sends = rt.runner.look_up, sum(len(m.sent) for m in made)

    async def gone_meanwhile(fut, **how):
        if fut is check:
            warmth._mark_reaped(app, rt, "another call found it gone", None)
        return await look_up(fut, **how)

    rt.runner.look_up = gone_meanwhile
    assert await warmth._confirm_worker(app, "compute", force=False) == "provisioning"
    assert not rt.spend_confirmed and sum(len(m.sent) for m in made) == sends


async def test_t1_once_the_service_reads_again_the_running_command_vouches():
    _svc, made, app, rt, _tid = _billed_block_running_a_command(unproven=True)
    sends = sum(len(m.sent) for m in made)
    state = await warmth._confirm_worker(app, "compute", force=False)     # its task pending there: still running
    assert state == "warm" and sum(len(m.sent) for m in made) == sends and not rt.handles_unproven


async def test_t1_without_a_wake_the_running_command_vouches_with_no_look():
    svc, made, app, _rt, _tid = _billed_block_running_a_command(unproven=False)
    sends = sum(len(m.sent) for m in made)
    assert await warmth._confirm_worker(app, "compute", force=False) == "warm"
    assert sum(len(m.sent) for m in made) == sends and svc.reads == []


# ---- T2 ---------------------------------------------------------------------------------------------------------------

async def test_t2_a_success_read_while_the_watcher_reconnects_is_a_success_not_a_reap(monkeypatch):
    svc, made = _Service(), []
    app = _app(svc, made)
    app.state = EndpointState(endpoint_id="fake-eid")
    rt = server._shape_runtime(app, "compute")
    rt.runner = GlobusRunner("fake-eid", executor_factory=lambda: made.append(_DeadStream(svc)) or made[-1],
                             timeout=0.05, walltime=3600.0)
    rt.spend_confirmed = True
    rt.block.since = time.monotonic() - 600
    rt.block.job = "4242"
    rt.block.warm_confirmed_at = time.monotonic() - 120
    svc.done("tid-1-1", _Res(_CANARY_OUT.replace("HPCB_JOB \n", "HPCB_JOB 4242\n")), ago=0.5)
    watcher = _Watcher("tg", [])
    monkeypatch.setattr(runner_mod, "_sdk_watchers", lambda: [watcher])
    real = GlobusRunner.executor

    def watched(self, *, swap=True):
        e = real(self, swap=swap)
        if not getattr(e, "_hooked", False):
            e._hooked, submit = True, e.submit

            def sub(*a, **k):
                f = submit(*a, **k)
                watcher._open_futures[f.task_id] = f
                return f
            e.submit = sub
        return e

    monkeypatch.setattr(GlobusRunner, "executor", watched)
    watcher._new_futures_lock.acquire()                 # reconnecting: its lock held across a web call
    state = await warmth._confirm_worker(app, "compute", force=False)
    assert state == "warm" and rt.reap.why is None and rt.block.job == "4242"
    assert rt.last_canary is not None and rt.last_canary.ok and rt.last_canary.via_rest


# ---- T3 ---------------------------------------------------------------------------------------------------------------

async def test_t3_a_handle_a_look_settles_is_dated_by_when_its_task_ended():
    svc, _made, app, rt, tid = _billed_block_running_a_command(unproven=True)
    h = app.tasks[tid]
    svc.done(h.future.task_id, _Res("done\n"), ago=7200.0)   # it ended two hours ago, during the sleep
    assert await warmth._prove_handles(app, "compute", rt.runner)
    assert time.monotonic() - h.done_at > 7000              # not the look's time
    polled = await _poll_task(app, tid)
    assert polled.phase == "complete" and "done" in (polled.stdout or "")
    assert rt.block.warm_confirmed_at is None or time.monotonic() - rt.block.warm_confirmed_at > 7000


# ---- T4 ---------------------------------------------------------------------------------------------------------------

async def test_t4_a_settled_handle_carries_a_future_of_our_own_and_the_sdk_future_is_untouched():
    svc, _made, app, rt, tid = _billed_block_running_a_command(unproven=True)
    h = app.tasks[tid]
    sdk_future = h.future
    svc.failed(sdk_future.task_id, "ManagerLost: the block ended")
    assert await warmth._prove_handles(app, "compute", rt.runner)
    assert h.future is not sdk_future and h.future.done() and not sdk_future.done()
    assert getattr(h.future, "task_id", None) == sdk_future.task_id
    polled = await _poll_task(app, tid)
    assert polled.phase == "failed" and "ManagerLost" in (polled.stderr_snippet or "") + (polled.notice or "")
