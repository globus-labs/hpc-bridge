"""A result the Executor's result stream never brought (Polaris, 2026-12-15, hpc-bridge 0.1.35).

After the laptop running the server slept, every check hpc-bridge sent to the Polaris login node ran there in ~7 s and
the endpoint published every result (the service acknowledged them), but the server never received one: submits are
fresh HTTPS requests and kept working, results come back over the Executor's long-lived AMQP connection, which the sleep
had ended without a word. The login shape read "allocating nodes…" for 25 minutes and the user's command was never
sent; only a teardown (an MFA passcode) got the session going again.

What these tests pin:
- a check still out when its call's wait ends is looked up at the web service by its task id (`GlobusRunner.look_up`,
  a read, never a send); the service's answer is the check's (`via_rest`), and a result the stream lost renews the
  runner's Executor (`renew`: a new task group and result connection, nothing re-sent, nothing sent cancelled);
- a check whose future the SDK failed on the client's side alone ("SDK thread quit unexpectedly.") is looked up the
  same way, never handed back as the check's failure;
- the login shape says what is known in place of "allocating nodes…": how long its check has been out and what the
  service says of it, and past a normal start, that it is not one;
- a poll handle's result the stream lost is read from the service by task id (`poll_task`), without re-sending it;
- a host sleep (the clocks: `warmth.sleep_counter`) renews every shape's Executor before the next send and says so once.
"""
from __future__ import annotations

import concurrent.futures
import queue
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import server, warmth
from hpc_bridge.core import Core
from hpc_bridge.models import EndpointStatus
from hpc_bridge.notices.block import LOGIN_SLOW_S, STREAM_LOST_NOTE, _login_check_notice
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult, GlobusRunner, stream_broke
from hpc_bridge.server import AppCtx, _ensure_endpoint_up, _poll_task, _run_shell
from tests.fakes import FakeFacility

pytest.importorskip("globus_compute_sdk")


@pytest.fixture(autouse=True)
def _short_check_wait(monkeypatch):
    """A check's wait of 8 s on a stream that brings nothing, cut to a blink (what is under test is what follows it)."""
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)

_CANARY_OUT = "HPCB_CANARY\n3.13.18 0.4.0 polaris-login-02\nHPCB_JOB \n"


class _Res:
    def __init__(self, stdout="", rc=0, stderr=""):
        self.stdout, self.returncode, self.stderr = stdout, rc, stderr


class _Service:
    """The web service's task table as `v2.get_task_batch` answers it: pending until a test says the task finished."""

    def __init__(self):
        self.tasks: dict[str, dict] = {}
        self.reads: list[list[str]] = []
        self.executors = 0   # how many Executors were made against it (each names its tasks tid-<n>-<k>)

    def done(self, tid, result, *, ago=20.0):
        self.tasks[tid] = {"task_id": tid, "status": "success", "result": result, "completion_t": str(time.time() - ago)}

    def failed(self, tid, text, *, ago=20.0):
        self.tasks[tid] = {"task_id": tid, "status": "failed", "exception": text, "completion_t": str(time.time() - ago)}

    def get_task_batch(self, ids):
        self.reads.append(list(ids))
        return {"results": {t: self.tasks.get(t) or self._unknown(t) for t in ids}}

    answer_all = None   # a result every task not set otherwise has finished with (a worker that answers everything)

    def _unknown(self, t):
        if self.answer_all is None:
            return {"task_id": t, "status": "waiting-for-ep"}
        return {"task_id": t, "status": "success", "result": self.answer_all, "completion_t": str(time.time() - 1.0)}


def _client(service):
    return SimpleNamespace(_compute_web_client=SimpleNamespace(v2=service),
                           fx_serializer=SimpleNamespace(deserialize=lambda r: r))


class _DeadStream:
    """An SDK Executor whose result stream brings nothing: every task it sends gets a task id and stays pending (or is
    failed on the client's side by `quit`, as the SDK's watcher does when it gives up)."""

    def __init__(self, service):
        service.executors += 1
        self.n = service.executors
        self.client = _client(service)
        self.sent: list[concurrent.futures.Future] = []
        self.scripts: list[str] = []
        self.shutdowns: list[dict] = []
        self._tasks_to_send: queue.Queue = queue.Queue()

    def submit(self, fn, **kw):
        fut: concurrent.futures.Future = concurrent.futures.Future()
        fut.task_id = f"tid-{self.n}-{len(self.sent) + 1}"
        self.sent.append(fut)
        self.scripts.append(kw.get("script", ""))
        return fut

    def shutdown(self, wait=True, cancel_futures=False):
        self.shutdowns.append({"wait": wait, "cancel_futures": cancel_futures})

    def quit(self):
        for f in self.sent:
            if not f.done():
                f.set_exception(RuntimeError("SDK thread quit unexpectedly."))


def _sent_earlier(r, seconds):
    """The runner's current check as if sent `seconds` earlier on this machine's wall clock — what time passing since
    its send, or a sleep (the wall clock runs through it, the monotonic one does not), looks like to the runner. An
    answer is never dated before its own check's send (review round 2, S1)."""
    r._canary_sent_wall -= seconds


def _runner(service, made: list):
    def factory():
        ex = _DeadStream(service)
        made.append(ex)
        return ex
    return GlobusRunner("eid", executor_factory=factory, timeout=0.05, walltime=60.0)


# ---- the runner: a check looked up by task id ------------------------------------------------------------------------

async def test_a_check_the_stream_lost_is_read_from_the_service_and_the_stream_renewed():
    svc, made = _Service(), []
    r = _runner(svc, made)
    first = await r.canary(timeout=0.05)          # still out after the wait: looked up at once — pending there
    assert first.error == "timeout" and first.service == "pending" and first.task_id == "tid-1-1"
    assert svc.reads == [["tid-1-1"]] and r.renewals == 0
    _sent_earlier(r, 30.0)                            # (the next call comes 30 s later)
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=8.0)   # the worker answered; the stream never brought it
    r._looked.clear()                               # (past LOOK_EVERY_S since the first look)
    res = await r.canary(timeout=0.05)
    assert res.ok and res.via_rest and res.service == "success" and res.worker_host == "polaris-login-02"
    assert res.answered_at is not None and res.answered_at <= time.monotonic() - 7.0   # dated by the service
    assert not made[0].sent[0].done()   # the verdict is ours to keep: the SDK's own future is never written (round 3)
    assert r.renewals == 1 and made[0].shutdowns == [{"wait": False, "cancel_futures": True}]
    assert len(made) == 1 and len(made[0].sent) == 1   # nothing re-sent; the new Executor comes with the next send
    r.submit("echo next")
    assert len(made) == 2 and len(made[1].scripts) == 1 and "echo next" in made[1].scripts[0]


async def test_a_result_the_stream_brings_late_but_within_its_grace_renews_nothing():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.05)
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=0.5)   # just finished: the stream may still bring it
    r._looked.clear()
    res = await r.canary(timeout=0.05)
    assert res.ok and res.via_rest and r.renewals == 0


async def test_a_check_the_service_failed_is_that_verdict_and_the_sdk_future_is_left_alone():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.05)
    svc.failed("tid-1-1", "TooManyJobFailuresError: EXIT CODE: 1")
    r._looked.clear()
    res = await r.canary(timeout=0.05)
    assert not res.ok and res.via_rest and res.service == "failed" and "TooManyJobFailuresError" in (res.error or "")
    # the SDK's own future is never written from here (review round 3: its watcher may complete it at that moment)
    assert not made[0].sent[0].done()


async def test_a_check_out_is_looked_up_once_a_call_and_a_wait_looks_at_most_every_look_every_s():
    svc, made = _Service(), []
    r = _runner(svc, made)
    for _ in range(4):
        assert (await r.canary(timeout=0.02)).error == "timeout"
    # one look a call (the first after its wait, each later one before anything else: its answer's age decides whether
    # a new check is sent — review round 1, P1), and one check
    assert svc.reads == [["tid-1-1"]] * 4 and len(made[0].sent) == 1
    check = r.pending_check()
    await r.look_check(check)
    await r.look_check(check)                        # a wait's looks: within LOOK_EVERY_S, none
    assert len(svc.reads) == 4


async def test_a_check_whose_future_the_sdk_failed_is_looked_up_never_handed_back_as_its_failure():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    made[0].quit()                                   # the SDK's watcher gave up: every open future failed client-side
    assert stream_broke(made[0].sent[0])
    still = await r.canary(timeout=0.02)             # not "last dispatch failed: SDK thread quit unexpectedly"
    assert still.error == "timeout" and r.renewals == 1 and len(made[0].sent) == 1   # waited on, not re-sent
    svc.done("tid-1-1", _Res(_CANARY_OUT))
    r._looked.clear()
    res = await r.canary(timeout=0.02)
    assert res.ok and res.via_rest and res.worker_host == "polaris-login-02"


async def test_a_wait_lands_a_check_by_a_look_and_reads_it_once():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    check = r.pending_check()
    assert check is not None and not r.check_landed(check)
    svc.done("tid-1-1", _Res(_CANARY_OUT))
    r._looked.clear()
    look = await r.look_check(check)
    assert look is not None and look.state == "success" and r.check_landed(check)
    got = r.read_check(check)
    assert got is not None and got.ok and got.via_rest
    assert r.read_check(check) is None               # read once


def test_a_renewal_never_cancels_a_task_not_yet_sent():
    svc, made = _Service(), []
    r = _runner(svc, made)
    r.submit("echo a")
    made[0]._tasks_to_send.put(("unsent", None))     # the SDK's submitter has not sent something yet
    r.renew("test")
    assert r.renewals == 0 and made[0].shutdowns == []   # deferred: shutting down now would cancel it
    made[0]._tasks_to_send.get()
    r.submit("echo b")                               # it went: the swap comes with this send
    assert r.renewals == 1 and len(made) == 2 and len(made[1].scripts) == 1 and "echo b" in made[1].scripts[0]
    assert made[0].shutdowns == [{"wait": False, "cancel_futures": True}]


# ---- the login shape says what is known ------------------------------------------------------------------------------

def test_the_login_check_notice_says_how_long_and_what_the_service_says():
    young = CanaryResult(ok=False, error="timeout", service="pending", out_s=40.0, task_id="t-9")
    words = _login_check_notice(young) or ""
    assert "allocating" not in words and "bringing up the login node" in words
    assert "pending (task t-9)" in words and "by its task id" in words and "longer than" not in words
    old = CanaryResult(ok=False, error="timeout", service="pending", out_s=LOGIN_SLOW_S + 60, task_id="t-9")
    words = _login_check_notice(old) or ""
    assert "longer than a login node takes to start" in words and "teardown_endpoint" in words
    assert _login_check_notice(CanaryResult(ok=False, error="timeout")) is None   # nothing looked up: plain words


class _ScriptedRunner:
    """A runner whose checks answer as scripted, for the server's words (the real runner's are tested above)."""

    def __init__(self, eid, answers):
        self.endpoint_id, self.answers, self.walltime, self.timeout = eid, list(answers), 60.0, 0.05
        self.kills_at_ceiling = False

    async def canary(self, timeout=8.0):
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]

    def pending_check(self):
        return None

    def task_client(self):
        return None

    def close(self):
        pass


async def test_ensure_endpoint_up_on_the_login_shape_says_what_the_service_says():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    slow = CanaryResult(ok=False, error="timeout", service="pending", out_s=LOGIN_SLOW_S + 30, task_id="t-3")
    app.runner_factory = lambda eid, **_kw: _ScriptedRunner(eid, [slow])
    st = await _ensure_endpoint_up(app, shape="login")
    assert st.status == "provisioning"
    assert "allocating nodes" not in (st.notice or "") and "pending (task t-3)" in (st.notice or "")
    assert "longer than a login node takes to start" in (st.notice or "")


async def test_an_answer_read_from_the_service_says_so_when_the_block_is_up():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    found = CanaryResult(ok=True, worker_host="polaris-login-02", via_rest=True, service="success",
                         answered_at=time.monotonic())
    app.runner_factory = lambda eid, **_kw: _ScriptedRunner(eid, [found])
    st = await _ensure_endpoint_up(app, shape="login")
    assert st.status == "up" and STREAM_LOST_NOTE in (st.notice or "")


# ---- the incident, end to end: the login shape on a dead result stream -----------------------------------------------

async def test_the_login_shape_recovers_from_a_dead_result_stream_without_ssh_or_a_resend():
    svc, made = _Service(), []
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
    first = await _ensure_endpoint_up(app, shape="login")
    assert first.status == "provisioning" and "Globus Compute lists it as pending" in (first.notice or "")
    check = made[0].sent[0]
    svc.done(check.task_id, _Res(_CANARY_OUT), ago=15.0)   # it ran on the login node; the stream lost the result
    app.shapes["login"].runner._looked.clear()
    up = await _ensure_endpoint_up(app, shape="login")
    assert up.status == "up" and STREAM_LOST_NOTE in (up.notice or "")
    assert len(made[0].sent) == 1                      # the check was read, never sent again
    out = await _run_shell(app, "qstat -u me", shape="login")
    assert len(made) == 2 and len(made[1].sent) == 1   # the command went out once, on a NEW result stream
    assert len(made[0].sent) == 1                      # ...and nothing more on the old one
    assert out.phase in ("running", "complete")


def _warm_login(app):
    """The login shape bound to the endpoint and confirmed warm a moment ago (its runner built first: a new runner
    voids a confirmation)."""
    from hpc_bridge.lifecycle import EndpointState

    app.state = EndpointState(endpoint_id="fake-eid")
    warmth._runner_for(app, "login")
    rt = app.shapes["login"]
    rt.block.warm_confirmed_at = time.monotonic()
    return rt


async def test_poll_task_reads_a_result_the_stream_lost_from_the_service():
    svc, made = _Service(), []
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
    rt = _warm_login(app)   # warm: the check is not what this test is about
    out = await _run_shell(app, "sleep 60; echo done", shape="login")
    assert out.phase == "running" and out.task_id
    fut = made[-1].sent[-1]
    assert (await _poll_task(app, out.task_id)).phase == "running"   # the service has it pending too
    svc.done(fut.task_id, _Res("done\n"), ago=30.0)
    rt.runner._looked.clear()
    polled = await _poll_task(app, out.task_id)
    assert polled.phase == "complete" and "done" in (polled.stdout or "")
    assert "read from Globus Compute by its task id" in (polled.notice or "")
    assert out.task_id not in app.tasks and rt.runner.renewals == 1
    assert sum(len(e.sent) for e in made) == 1         # the command was read, never sent again


async def test_poll_task_takes_a_failure_the_service_holds():
    svc, made = _Service(), []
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
    _warm_login(app)
    out = await _run_shell(app, "false", shape="login")
    fut = made[-1].sent[-1]
    svc.failed(fut.task_id, "ManagerLost: the worker died")
    polled = await _poll_task(app, out.task_id)
    assert polled.phase == "failed" and "ManagerLost" in ((polled.stderr_snippet or "") + (polled.notice or ""))
    assert not fut.done()   # the handle took a future of our own; the SDK's is never written (review round 3)
    assert out.task_id not in app.tasks   # the service's verdict: nothing is still out


# ---- a host sleep ----------------------------------------------------------------------------------------------------

class _Renewing:
    def __init__(self):
        self.renewed: list[str] = []

    def renew(self, why):
        self.renewed.append(why)


def test_a_sleep_renews_every_shape_runner_and_the_env_runner_and_is_said_once(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    login, compute, env, swarm = _Renewing(), _Renewing(), _Renewing(), _Renewing()
    server._shape_runtime(app, "login").runner = login
    server._shape_runtime(app, "compute").runner = compute
    app.env_runner = env
    app.swarm_logins["ep-far"] = swarm            # the login node of a swarm whose facility is not connected
    clock = iter([1000.0, 1030.0, 1030.0 + 600.0, 1030.0 + 600.0 + 5.0])
    monkeypatch.setattr(warmth, "sleep_counter", lambda: next(clock))
    assert warmth.note_wake(app) is None            # the first look only marks the clocks
    assert warmth.note_wake(app) is None            # 30 s: a stall, not a sleep
    assert warmth.note_wake(app) == pytest.approx(600.0)
    assert login.renewed and compute.renewed and env.renewed and swarm.renewed
    note = warmth.take_wake_note(app)
    assert note and "asleep for about 10 min" in note and warmth.take_wake_note(app) is None
    assert warmth.note_wake(app) is None and len(login.renewed) == 1


def test_a_sleep_is_said_once_to_each_client_of_the_server(monkeypatch):
    """Whichever client's call finds it: the renewed connections are every client's. One that connects later is told
    nothing of it."""
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    server._shape_runtime(app, "login").runner = _Renewing()
    core = Core(app)
    a, b = (app.for_client(core.new_client()) for _ in range(2))
    clock = iter([0.0, 900.0])
    monkeypatch.setattr(warmth, "sleep_counter", lambda: next(clock))
    warmth.note_wake(a)
    assert warmth.note_wake(a) == pytest.approx(900.0)
    later = app.for_client(core.new_client())
    for told in (a, b, app):
        assert "asleep for about 15 min" in (warmth.take_wake_note(told) or "")
        assert warmth.take_wake_note(told) is None
    assert warmth.take_wake_note(later) is None


async def test_the_tool_boundary_checks_for_a_sleep_first_and_says_it_in_the_answer(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    login = _Renewing()
    server._shape_runtime(app, "login").runner = login
    clock = iter([0.0, 900.0, 900.0, 900.0])
    monkeypatch.setattr(warmth, "sleep_counter", lambda: next(clock))
    seen: list[int] = []

    @server._fills_spend
    async def tool(call):
        seen.append(len(login.renewed))   # the renewal came BEFORE the tool's own work
        return EndpointStatus(status="up", block_state="warm", notice="worker live")

    call = SimpleNamespace(app=app)         # a tool call, as core.ToolCall is one
    await tool(call)                        # marks the clocks
    out = await tool(call)                   # 900 s asleep since
    assert seen == [0, 1] and (out.notice or "").startswith("This machine was asleep for about 15 min")
    assert "worker live" in (out.notice or "")
    again = await tool(call)
    assert "asleep" not in (again.notice or "")


def test_the_sleep_counter_does_not_move_in_a_stall():
    a = warmth.sleep_counter()
    time.sleep(0.2)
    assert abs(warmth.sleep_counter() - a) < 1.0


async def test_after_a_sleep_the_next_check_goes_out_on_a_new_stream_and_nothing_is_sent_twice(monkeypatch):
    # the incident's order: a check out on a stream the sleep killed; the next call finds the sleep, renews before it
    # sends, reads the old check by its task id, and its next check rides a NEW Executor
    svc, made = _Service(), []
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
    asleep = {"s": 0.0}
    monkeypatch.setattr(warmth, "sleep_counter", lambda: asleep["s"])
    first = await _ensure_endpoint_up(app, shape="login")
    assert first.status == "provisioning" and len(made) == 1 and len(made[0].sent) == 1
    _sent_earlier(app.shapes["login"].runner, 3600.0)               # sent an hour ago, before the sleep
    svc.done(made[0].sent[0].task_id, _Res(_CANARY_OUT), ago=600.0)   # it ran before the sleep; never delivered
    asleep["s"] = 3600.0                                              # an hour asleep since the last call
    again = await _ensure_endpoint_up(app, shape="login")
    assert made[0].shutdowns, "the sleep renewed the stream before anything was sent"
    assert len(made[0].sent) == 1                                     # nothing sent again on the old stream
    assert len(made) == 2 and len(made[1].sent) == 1                  # the next check went out on a new one
    assert again.status in ("up", "provisioning")
    assert app.wake_note is not None                                  # said by the MCP tool's own answer, once
