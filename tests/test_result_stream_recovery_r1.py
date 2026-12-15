"""Review round 1 of the lost-result fix (feat/login-worker-recovery at 4efb7e4). Each test was red there.

1. P1/P1c: an answer read by task id is dated by when it was made, and like any answer one older than
   `_CANARY_FRESH_S` is no proof the block is up now — a check whose stream broke is not read as warm from a two-hour-old
   answer, and a command read late is dated by its end, not the look.
2. P2: a broken stream with nothing the service could say is `STREAM_UNKNOWN`, never a timeout (no reap on a warm
   billed block, no rebuild) — and the login words claim a look only when one was read.
3. P3: a wait meets a broken check as still out and looks it up, never reads the SDK's failure as the check's.
4. P4: a renewed Executor takes the function ids of the one it replaced (no POST /v3/functions).
5. P5: only a result the CURRENT Executor lost renews it; a retired Executor's result watcher is stopped once nothing of
   ours is pending on it.
6. A future a look settled is taken off its result watcher (the high-assurance path's double completion).
7. `prepare_function`, off the loop, never swaps the Executor.
8. After a detected sleep every shape's warm confirmation is voided: the next command is checked first.
"""
from __future__ import annotations

import concurrent.futures
import threading
import time
import uuid
from types import SimpleNamespace

import pytest

from hpc_bridge import runner as runner_mod
from hpc_bridge import server, warmth
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.notices.block import _dispatch_error_suffix, _login_check_notice
from hpc_bridge.profile import Profile
from hpc_bridge.runner import STREAM_UNKNOWN, CanaryResult, GlobusRunner
from hpc_bridge.server import AppCtx, _ensure_endpoint_up, _poll_task, _run_shell
from tests.fakes import FakeFacility
from tests.test_result_stream_recovery import _CANARY_OUT, _DeadStream, _Res, _runner, _sent_earlier, _Service

sdk = pytest.importorskip("globus_compute_sdk")


@pytest.fixture(autouse=True)
def _short_check_wait(monkeypatch):
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)


def _app(svc, made):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())

    def factory(eid, user_endpoint_config=None, walltime=None, timeout=120.0, **_kw):
        def ex():
            e = _DeadStream(svc)
            made.append(e)
            return e
        return GlobusRunner(eid, executor_factory=ex, timeout=0.05, walltime=walltime,
                            user_endpoint_config=user_endpoint_config)

    app.runner_factory = factory
    return app


# ---- 1. an old answer is no proof of now -----------------------------------------------------------------------------

async def test_a_broken_checks_two_hour_old_answer_sends_a_new_check_and_is_not_warm():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    made[0].quit()
    _sent_earlier(r, 7300.0)                               # sent before a two-hour sleep
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=7200.0)
    res = await r.canary(timeout=0.02)
    assert not res.ok                                      # not "warm" on the strength of a two-hour-old answer
    assert sum(len(m.sent) for m in made) == 2             # a new check went out, on a new Executor
    assert len(made) == 2 and len(made[1].sent) == 1


async def test_a_broken_checks_fresh_answer_is_the_check():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    made[0].quit()
    _sent_earlier(r, 20.0)                                 # (the next call comes 20 s after the send)
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=6.0)
    res = await r.canary(timeout=0.02)
    assert res.ok and res.via_rest and time.monotonic() - res.answered_at >= 5.0
    assert sum(len(m.sent) for m in made) == 1


async def test_ensure_endpoint_up_is_not_up_from_a_two_hour_old_answer():
    svc, made = _Service(), []
    app = _app(svc, made)
    assert (await _ensure_endpoint_up(app, shape="login")).status == "provisioning"
    made[0].quit()
    _sent_earlier(app.shapes["login"].runner, 7300.0)      # sent before a two-hour sleep
    svc.done(made[0].sent[0].task_id, _Res(_CANARY_OUT), ago=7200.0)
    again = await _ensure_endpoint_up(app, shape="login")
    assert again.status == "provisioning" and app.shapes["login"].block.warm_confirmed_at is None
    assert sum(len(m.sent) for m in made) == 2


async def test_a_command_read_late_is_dated_by_its_end_not_by_the_look():
    svc, made = _Service(), []
    app = _app(svc, made)
    app.state = EndpointState(endpoint_id="fake-eid")
    warmth._runner_for(app, "login")
    rt = app.shapes["login"]
    rt.block.warm_confirmed_at = time.monotonic()
    out = await _run_shell(app, "sleep 7200; echo done", shape="login")
    fut = made[-1].sent[-1]
    svc.done(fut.task_id, _Res("done\n"), ago=7200.0)
    rt.block.warm_confirmed_at = None                       # (since voided: what the poll proves is what counts)
    polled = await _poll_task(app, out.task_id)
    assert polled.phase == "complete"
    assert time.monotonic() - rt.block.warm_confirmed_at > 7000   # proof of life two hours ago, not now


# ---- 2. not known is not a timeout -----------------------------------------------------------------------------------

async def test_a_broken_stream_with_an_unreadable_service_is_unknown_never_a_timeout():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)          # its look read "pending"
    made[0].quit()

    def down(ids):
        raise ConnectionError("network unreachable")

    svc.get_task_batch = down
    res = await r.canary(timeout=0.02)
    assert res.error == STREAM_UNKNOWN and res.service is None   # nothing this call read
    assert "result stream" in _dispatch_error_suffix(res) and "config" not in _dispatch_error_suffix(res).split(
        "(not")[0]
    assert _login_check_notice(res) is None                     # no "looked up by its task id" claim


class _Answers:
    def __init__(self, eid, answer):
        self.endpoint_id, self.answer, self.walltime, self.timeout = eid, answer, 60.0, 0.05

    async def canary(self, timeout=8.0):
        return self.answer

    def pending_check(self):
        return None

    def sent_checks(self):
        return []

    def task_client(self):
        return None

    def close(self):
        pass


async def test_unknown_on_a_warm_billed_block_reaps_nothing_and_rebuilds_nothing():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state = EndpointState(endpoint_id="fake-eid")
    rt = server._shape_runtime(app, "compute")
    rt.runner = _Answers("fake-eid", CanaryResult(ok=False, error=STREAM_UNKNOWN))
    rt.spend_confirmed = True
    rt.block.since = time.monotonic() - 600
    rt.block.job = "4242"
    rt.block.warm_confirmed_at = time.monotonic() - 120          # past the warm window: a check is sent
    state = await warmth._confirm_worker(app, "compute", force=False)
    assert state == "provisioning"
    assert rt.reap.why is None and rt.block.job == "4242"       # not reaped: the block may still bill
    assert not rt.runner_stale


# ---- 3. a wait looks a broken check up ---------------------------------------------------------------------------------

async def test_a_wait_meets_a_broken_check_as_still_out_and_looks_it_up():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    check = r.pending_check()
    made[0].quit()
    assert not r.check_landed(check) and r.pending_check() is check   # still out: not the SDK's failure
    svc.done(check.task_id, _Res(_CANARY_OUT), ago=3.0)
    r._looked.clear()
    look = await r.look_check(check)
    assert look is not None and look.state == "success" and r.check_landed(check)
    got = r.read_check(check)
    assert got is not None and got.ok and got.via_rest and r.renewals == 1


# ---- 4. a renewed Executor keeps the function ids ----------------------------------------------------------------------

class _Client:
    def __init__(self):
        self.registered = 0
        self.release = threading.Event()
        self.fx_serializer = None

    def register_function(self, fn, **kw):
        self.registered += 1
        return str(uuid.uuid4())

    def create_batch(self, **kw):
        self.release.wait(5)
        raise RuntimeError("test over")


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")   # its stand-in ends the sends
def test_a_renewed_sdk_executor_takes_its_predecessors_function_ids_with_no_web_call():
    client = _Client()

    def factory():
        ex = sdk.Executor(endpoint_id=str(uuid.uuid4()), client=client)
        ex._task_group_id = None
        return ex

    r = GlobusRunner("eid", executor_factory=factory, timeout=5.0, walltime=60.0)
    old = None
    try:
        r.submit("echo a")
        old = r._ex
        for _ in range(100):
            if old._tasks_to_send.empty():
                break
            time.sleep(0.01)
        r.renew("this machine slept")
        r.submit("echo b")
        new = r._ex
        assert r.renewals == 1 and new is not old and client.registered == 1
        assert list(new._function_registry.values()) == list(old._function_registry.values())
    finally:
        client.release.set()
        for ex in (old, r._ex):
            if ex is not None:
                ex.shutdown(wait=False, cancel_futures=True)
                ex._task_submitter.join(10)   # its stand-in's end is this test's, not the next one's


# ---- 5. renew only the current Executor; stop a retired one's watcher -------------------------------------------------

async def test_a_lost_result_of_a_retired_executor_does_not_renew_the_current_one():
    svc, made = _Service(), []
    r = _runner(svc, made)
    old_cmd = r.submit("echo old")
    r.renew("this machine slept")
    r.submit("echo new")
    svc.done(old_cmd.task_id, _Res("old\n"), ago=600.0)
    look = await r.look_up(old_cmd)
    r.submit("echo next")
    assert look is not None and look.state == "success"
    assert r.renewals == 1 and len(made) == 2 and made[1].shutdowns == []


class _Watcher:
    """SDK 4.18's _ResultWatcher, as far as the runner reads it."""

    def __init__(self, tg, futures):
        self.task_group_id = tg
        self._open_futures = {f.task_id: f for f in futures}
        self._new_futures_lock = threading.Lock()
        self._open_futures_empty = threading.Event()
        self.shutdowns: list[dict] = []

    def is_alive(self):
        return not self.shutdowns

    def shutdown(self, wait=True, *, cancel_futures=False):
        self.shutdowns.append({"wait": wait, "cancel_futures": cancel_futures})


async def test_a_retired_executors_watcher_is_stopped_once_nothing_of_ours_is_pending_on_it(monkeypatch):
    svc, made = _Service(), []
    r = _runner(svc, made)
    a, b = r.submit("echo a"), r.submit("echo b")
    made[0].task_group_id = "tg-old"
    watcher = _Watcher("tg-old", [a, b])
    monkeypatch.setattr(runner_mod, "_sdk_watchers", lambda: [watcher])
    r.renew("this machine slept")
    assert watcher.shutdowns == []                         # two tasks of ours still pending on it
    svc.done(a.task_id, _Res("a\n"))
    svc.failed(b.task_id, "ManagerLost")
    await r.look_up(a)
    assert watcher.shutdowns == []                         # b still pending on it
    await r.look_up(b)
    assert watcher._open_futures == {} and watcher._open_futures_empty.is_set()
    assert watcher.shutdowns == [{"wait": False, "cancel_futures": False}]      # all settled by looks: stopped
    assert not a.done() and not b.done()                   # and neither SDK future was ever written


# ---- 6. a look never completes an SDK future -----------------------------------------------------------------------

async def test_a_look_never_writes_into_the_sdk_future_so_no_watcher_can_complete_it_twice(monkeypatch):
    # round 1 completed it in place and took it off its watcher; round 3 (T4): the SDK's own watcher may complete the
    # same future at that very moment, so nothing of ours is ever written into it — the verdict is kept by the caller
    svc, made = _Service(), []
    r = _runner(svc, made)
    ok, bad = r.submit("echo a"), r.submit("false")
    watcher = _Watcher("tg", [ok, bad])
    monkeypatch.setattr(runner_mod, "_sdk_watchers", lambda: [watcher])
    svc.done(ok.task_id, _Res("a\n"), ago=1.0)
    svc.failed(bad.task_id, "ManagerLost")
    assert (await r.look_up(ok)).state == "success" and (await r.look_up(bad)).state == "failed"
    assert not ok.done() and not bad.done()
    assert set(watcher._open_futures) == {ok.task_id, bad.task_id}   # the current watcher left as it is


# ---- 7. a thread never swaps -------------------------------------------------------------------------------------------

def test_prepare_function_off_the_loop_never_swaps_the_executor():
    svc, made = _Service(), []
    r = _runner(svc, made)
    r.submit("echo a")
    made[0]._tasks_to_send.put(("queued by the loop", None))
    r.renew("this machine slept")                         # due: the old one still holds an unsent task
    made[0]._tasks_to_send.get()
    made[0].register_source_code = lambda source, name: "fid-1"

    def steward_fn():
        return 1

    done = concurrent.futures.ThreadPoolExecutor(1).submit(r.prepare_function, steward_fn).result(5)
    assert done == "fid-1" and r.renewals == 0 and made[0].shutdowns == []   # the thread left the swap alone
    r.submit("echo b")                                     # the loop's next send swaps
    assert r.renewals == 1 and len(made) == 2


# ---- 8. a sleep voids the warm confirmations ---------------------------------------------------------------------------

def test_a_detected_sleep_voids_every_billed_warm_confirmation_but_not_the_spend(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    login, compute = server._shape_runtime(app, "login"), server._shape_runtime(app, "compute")
    login.block.warm_confirmed_at = compute.block.warm_confirmed_at = time.monotonic() - 10
    compute.spend_confirmed = True
    clock = iter([0.0, 7200.0])
    monkeypatch.setattr(warmth, "sleep_counter", lambda: next(clock))
    warmth.note_wake(app)
    assert warmth.note_wake(app) == pytest.approx(7200.0)
    assert compute.block.warm_confirmed_at is None
    assert compute.spend_confirmed                         # the yes stands; only the proof of now is gone
    # the free login shape keeps its confirmation (round 2, S2): the internal reads and the rotation ride it
    assert login.block.warm_confirmed_at is not None
    note = warmth.take_wake_note(app) or ""
    assert "checks each billed block again before its next command" in note


async def test_after_a_sleep_the_next_command_on_a_billed_block_is_preceded_by_a_check(monkeypatch):
    svc, made = _Service(), []
    svc.answer_all = _Res(_CANARY_OUT)                     # the block is up: its worker answers what it gets
    app = _app(svc, made)
    app.state = EndpointState(endpoint_id="fake-eid")
    warmth._runner_for(app, "compute")
    rt = app.shapes["compute"]
    rt.spend_confirmed = True
    rt.block.warm_confirmed_at = time.monotonic()          # confirmed 0 s ago, inside the 45 s window
    asleep = {"s": 0.0}
    monkeypatch.setattr(warmth, "sleep_counter", lambda: asleep["s"])
    warmth.note_wake(app)
    asleep["s"] = 7200.0
    await _run_shell(app, "hostname")
    scripts = [sc for m in made for sc in m.scripts]
    assert len(scripts) == 2 and "HPCB_CANARY" in scripts[0] and "HPCB_CANARY" not in scripts[1]   # check, then it


def test_sanity_the_reviewers_scenario_names_a_known_executor_attr():
    # the SDK the lock pins keeps the names the runner reads (SDK 4.18): if one moves, these fixes degrade to doing
    # nothing, never to an error
    ex = sdk.Executor(endpoint_id=str(uuid.uuid4()), client=SimpleNamespace(fx_serializer=None))
    try:
        assert isinstance(ex._function_registry, dict) and hasattr(ex, "_tasks_to_send")
        from globus_compute_sdk.sdk import executor as sdk_executor

        assert isinstance(sdk_executor._RESULT_WATCHERS, dict)
        rw_cls = sdk_executor._ResultWatcher
        assert "shutdown" in rw_cls.__dict__ and "_open_futures" in rw_cls.__init__.__code__.co_names
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
