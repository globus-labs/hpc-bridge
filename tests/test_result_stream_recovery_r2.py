"""Review round 2 of the lost-result fix (feat/login-worker-recovery at 13da376): the reviewer's probes S1–S5 as tests,
each red there.

S1  An answer is never dated before its own check's send: the service's clock and this machine's differ, and a laptop
    clock 25 s ahead read a check answered 5 s after its send as 30 s old — "the service could not be read".
S2  A detected sleep voids the BILLED shapes' warm confirmations only: the free login shape stays up for the internal
    reads, the estimates and the stewards' rotation.
S3  After a sleep, an open poll handle vouches for its block only once its task has been looked up by task id: one the
    service failed resolves and the check runs; with the service unreadable the check runs too.
S4  The Executor is built outside the runner's lock: a thread building one never blocks the event loop's `renew`.
S5  A look never waits on a busy result watcher's lock: the future is left as it is and taken at a later look.
And: an Executor let go before its first send was taken keeps its watcher on the list to stop.
"""
from __future__ import annotations

import asyncio
import threading
import time

import pytest

from hpc_bridge import runner as runner_mod
from hpc_bridge import server, stewards, warmth
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.runner import HANDLES_UNREAD, STREAM_UNKNOWN, GlobusRunner
from hpc_bridge.server import _ensure_endpoint_up, _poll_task, _run_shell
from tests.test_result_stream_recovery import _CANARY_OUT, _DeadStream, _Res, _runner, _sent_earlier, _Service
from tests.test_result_stream_recovery_r1 import _app, _Watcher

pytest.importorskip("globus_compute_sdk")


@pytest.fixture(autouse=True)
def _short_check_wait(monkeypatch):
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)


# ---- S1 ---------------------------------------------------------------------------------------------------------------

async def test_s1_a_check_answered_just_now_is_fresh_whatever_the_two_clocks_say():
    svc, made = _Service(), []
    r = _runner(svc, made)
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=30.5)   # answered 5 s after its send; this clock 25.5 s ahead
    res = await r.canary(timeout=0.02)
    assert res.ok and res.via_rest and res.error is None
    assert r._canary_fut is None and sum(len(m.sent) for m in made) == 1


async def test_s1_a_check_sent_before_a_long_sleep_is_still_stale():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    _sent_earlier(r, 7300.0)                            # sent, then two hours asleep: the wall clock ran on
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=7200.0)
    res = await r.canary(timeout=0.02)
    assert not res.ok and sum(len(m.sent) for m in made) == 2   # set aside; a new check asked


# ---- S2 ---------------------------------------------------------------------------------------------------------------

def test_s2_after_a_sleep_the_login_shape_stays_up_for_reads_estimates_and_rotation(monkeypatch):
    svc, made = _Service(), []
    app = _app(svc, made)
    app.state = EndpointState(endpoint_id="fake-eid")
    warmth._runner_for(app, "login")
    app.shapes["login"].block.warm_confirmed_at = time.monotonic()
    read = server._Read(on="fake-eid", idle_only=True)
    clock = iter([0.0, 3600.0])
    monkeypatch.setattr(warmth, "sleep_counter", lambda: next(clock))
    warmth.note_wake(app)
    warmth.note_wake(app)
    assert stewards._login_up(app, "fake-eid")                 # the rotation runs
    assert server._not_up_for_read(app, "login", read) is None  # the estimates and probes read
    assert server._block_words(app, "login", 5.0) is None       # no "bringing up the login node" while it is up


# ---- S3 ---------------------------------------------------------------------------------------------------------------

async def _a_command_out_then_asleep(monkeypatch):
    svc, made = _Service(), []
    app = _app(svc, made)
    app.state = EndpointState(endpoint_id="fake-eid")
    warmth._runner_for(app, "login")
    app.shapes["login"].block.warm_confirmed_at = time.monotonic()
    out = await _run_shell(app, "sleep 3600", shape="login")     # a long command; its result never comes back
    assert out.phase == "running"
    sends = sum(len(m.sent) for m in made)
    asleep = {"s": 0.0}
    monkeypatch.setattr(warmth, "sleep_counter", lambda: asleep["s"])
    warmth.note_wake(app)
    asleep["s"] = 7200.0
    warmth.note_wake(app)
    app.shapes["login"].block.warm_confirmed_at = None           # (as a billed block's after the sleep)
    return svc, made, app, out, sends


async def test_s3_a_handle_the_service_failed_during_the_sleep_vouches_for_nothing(monkeypatch):
    svc, made, app, out, sends = await _a_command_out_then_asleep(monkeypatch)
    cmd = made[-1].sent[-1]
    svc.failed(cmd.task_id, "ManagerLost: the block ended")      # the block ended during the sleep
    st = await _ensure_endpoint_up(app, shape="login")
    assert sum(len(m.sent) for m in made) == sends + 1           # a check went out: the handle was no proof
    assert [cmd.task_id] in svc.reads                            # it was looked up first
    polled = await _poll_task(app, out.task_id)
    assert polled.phase == "failed" and "ManagerLost" in (polled.stderr_snippet or "") + (polled.notice or "")
    assert st.status in ("up", "provisioning")


async def test_s3_with_the_service_unreadable_no_check_is_sent_and_the_state_is_not_known(monkeypatch):
    # review round 3 (T1): a check would queue behind our own command and read as the block gone — none is sent
    svc, made, app, _out, sends = await _a_command_out_then_asleep(monkeypatch)

    def down(ids):
        raise ConnectionError("network unreachable")

    svc.get_task_batch = down
    st = await _ensure_endpoint_up(app, shape="login")
    rt = app.shapes["login"]
    assert sum(len(m.sent) for m in made) == sends               # no check
    assert rt.last_canary is not None and rt.last_canary.error == HANDLES_UNREAD and st.status == "provisioning"
    assert rt.handles_unproven                                   # looked up again next call


async def test_s3_a_handle_the_service_still_runs_vouches_once_it_was_looked_up(monkeypatch):
    # pending at the service: no result yet — the command still running (a block that ended fails its tasks there,
    # as the test above reads); the look is what makes it evidence again
    svc, made, app, _out, sends = await _a_command_out_then_asleep(monkeypatch)
    cmd = made[-1].sent[-1]
    st = await _ensure_endpoint_up(app, shape="login")
    assert [cmd.task_id] in svc.reads and not app.shapes["login"].handles_unproven
    assert st.status == "up" and sum(len(m.sent) for m in made) == sends


# ---- S4 ---------------------------------------------------------------------------------------------------------------

async def test_s4_a_thread_building_the_executor_never_blocks_the_loops_renew():
    gate = threading.Event()

    def slow_factory():
        gate.wait(1.5)          # Executor() -> Client() -> version_check(): a web GET
        return _DeadStream(_Service())

    r = GlobusRunner("eid", executor_factory=slow_factory, timeout=0.05, walltime=60.0)
    building = asyncio.get_running_loop().run_in_executor(None, lambda: r.executor(swap=False))
    await asyncio.sleep(0.1)    # the thread is inside the factory
    t0 = time.monotonic()
    r.renew("this machine slept")
    blocked = time.monotonic() - t0
    gate.set()
    await building
    assert blocked < 0.5 and r._ex is not None


async def test_s4_two_builders_keep_one_executor():
    svc, made = _Service(), []
    r = _runner(svc, made)
    loop = asyncio.get_running_loop()
    a, b = await asyncio.gather(loop.run_in_executor(None, r.executor), loop.run_in_executor(None, r.executor))
    assert a is b is r._ex
    assert all(e is r._ex or e.shutdowns for e in made)          # a duplicate built meanwhile was let go


# ---- S5 ---------------------------------------------------------------------------------------------------------------

async def test_s5_a_busy_watcher_never_holds_the_loop_and_a_read_success_is_never_pending(monkeypatch):
    svc, made = _Service(), []
    r = _runner(svc, made)
    fut = r.submit("echo a")
    watcher = _Watcher("tg", [fut])
    monkeypatch.setattr(runner_mod, "_sdk_watchers", lambda: [watcher])
    svc.done(fut.task_id, _Res("a\n"), ago=1.0)
    watcher._new_futures_lock.acquire()          # the watcher reconnecting: its lock held across a web call
    t0 = time.monotonic()
    look = await r.look_up(fut)
    assert time.monotonic() - t0 < 0.15                          # never waited on
    assert look is not None and look.state == "success"          # a success read is a success (round 3, T2)
    assert runner_mod._release_watcher(watcher, {fut.task_id: None}) is False   # busy: tried again later, not waited
    watcher._new_futures_lock.release()
    assert runner_mod._release_watcher(watcher, {fut.task_id: None}) is True


# ---- an Executor let go before its first send was taken ----------------------------------------------------------------

async def test_an_executor_let_go_before_its_task_group_still_has_its_watcher_stopped(monkeypatch):
    svc, made = _Service(), []
    r = _runner(svc, made)
    cmd = r.submit("echo a")
    watchers: list = []
    monkeypatch.setattr(runner_mod, "_sdk_watchers", lambda: list(watchers))
    r.renew("this machine slept")                # let go with no task group yet (its first send under way)
    assert len(r._retired) == 1
    made[0].task_group_id = "tg-late"            # the service minted it; its watcher comes after
    watcher = _Watcher("tg-late", [cmd])
    watchers.append(watcher)
    svc.done(cmd.task_id, _Res("a\n"), ago=1.0)
    await r.look_up(cmd)
    assert watcher.shutdowns == [{"wait": False, "cancel_futures": False}] and r._retired == []


def test_the_unknown_answer_is_still_never_a_timeout():
    assert STREAM_UNKNOWN != "timeout"
