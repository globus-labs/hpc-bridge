"""One wait instead of repeated polls: ensure_endpoint_up's `wait_s` (default 0: the answer at once, as before; at most
90, counted from the call's start). A wait only WATCHES the check the call's own pass left out on the block: it never
sends a check, rebuilds a runner, bootstraps, probes or submits (review round 1 of feat/tool-display, finding 2). It
answers as soon as that check lands — up, or the failure's own answer — or with the block still coming up at the limit,
or, when the endpoint, runtime or runner changed under it, with nothing looked at."""
from __future__ import annotations

import asyncio
import math
import time
from types import SimpleNamespace

import pytest
from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge import bring_up, connect, queues, server, warmth
from hpc_bridge.context import AppCtx
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _shape_runtime
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _Ctx

_UP = CanaryResult(ok=True, worker_host="a070", worker_python="3.11.7", worker_dill="0.3.9")
_COLD = CanaryResult(ok=False, error="timeout")


@pytest.fixture(autouse=True)
def _quick(monkeypatch):
    monkeypatch.setattr("hpc_bridge.bring_up._WAIT_POLL_S", 0.01)


# What a test makes happen DURING a wait (a check landing, a teardown, a logout…), queued by `_soon` and started at the
# wait's first poll — never on a wall-clock timer from the call's start: a slow CI runner's first pass outlasted 50 ms,
# the event landed before the wait began, and three tests failed at random (2026-12-15, py3.11 runners).
_DURING_THE_WAIT: list[tuple[float, object]] = []


@pytest.fixture(autouse=True)
def _events_start_with_the_wait(monkeypatch):
    _DURING_THE_WAIT.clear()
    real = bring_up._wait_sleep

    async def sleep(s: float) -> None:
        loop = asyncio.get_running_loop()
        while _DURING_THE_WAIT:
            delay, fn = _DURING_THE_WAIT.pop(0)
            loop.call_later(delay, fn)  # type: ignore[arg-type]
        await real(s)

    monkeypatch.setattr("hpc_bridge.bring_up._wait_sleep", sleep)
    yield
    _DURING_THE_WAIT.clear()


def _cold_app(pilots: str = "", *, compute: bool = True) -> tuple[AppCtx, list[_FakeRunner]]:
    """A facility whose block is still coming up (its check times out, so it stays out); its login runner answers the
    pilot probe with `pilots`. The runners of the watched shape are returned (compute, or the login shape's with
    `compute=False`), so a test can land their check."""
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    built: list[_FakeRunner] = []

    def factory(eid, user_endpoint_config=None, **_kw):
        is_compute = bool((user_endpoint_config or {}).get("compute"))
        if is_compute != compute:   # the other shape: the pilot probe's login runner (warm)
            return _FakeRunner(eid, _Res(0, pilots, ""))
        r = _FakeRunner(eid, _Res(0, "", ""), canary_result=_COLD)
        built.append(r)
        return r

    app.runner_factory = factory
    return app, built


def _spy(monkeypatch) -> list[dict]:
    """Every `_ensure_endpoint_up` call the tool makes, with its arguments and whether it ran under a wait's watch."""
    calls: list[dict] = []
    real = bring_up._ensure_endpoint_up

    async def spy(app, shape="compute", *args, **kwargs):
        calls.append({"args": args, "watched": warmth.WATCH.get() is not None, **kwargs})
        return await real(app, shape, *args, **kwargs)

    monkeypatch.setattr("hpc_bridge.bring_up._ensure_endpoint_up", spy)
    return calls


def _soon(fn, delay: float = 0.05) -> None:
    """`fn` runs `delay` after the wait has begun (its first poll: `_events_start_with_the_wait`)."""
    _DURING_THE_WAIT.append((delay, fn))


def _land(runner: _FakeRunner, answer: CanaryResult) -> None:
    """The check out on `runner` lands: answered (ok) or failed, as the SDK delivers it."""
    check = runner.checks[-1]
    runner._canary = answer
    if answer.ok:
        check.finish(_Res(0, "HPCB_CANARY", ""))
    else:
        check.fail(TaskExecutionFailed(answer.error or "failed", "0"))


async def test_the_default_answers_at_once_as_before_and_offers_the_wait(monkeypatch):
    app, _built = _cold_app()
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True)
    assert st.status == "provisioning" and len(calls) == 1
    assert "After waiting" not in st.notice
    assert "ensure_endpoint_up(wait_s=60) waits for it in one call." in st.notice


async def test_a_wait_answers_once_the_watched_check_lands_up(monkeypatch):
    app, built = _cold_app()
    calls = _spy(monkeypatch)
    _soon(lambda: _land(built[-1], _UP))
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=30)
    assert st.status == "up" and st.notice.startswith("After waiting ") and "worker live" in st.notice
    assert "As this call began: " in st.notice and "wait_s=60" not in st.notice
    assert st.block is not None   # the receipt of the call's own yes, kept
    # one pass, then ONE look that read the landed check: one runner, one check sent, the look sent none
    assert [c["watched"] for c in calls] == [False, True] and len(built) == 1 and len(built[-1].checks) == 1
    assert built[-1].reads == 1


async def test_the_look_carries_no_terms_and_no_yes(monkeypatch):
    app, built = _cold_app()
    calls = _spy(monkeypatch)
    _soon(lambda: _land(built[-1], _UP))
    await server.ensure_endpoint_up(_Ctx(app), partition="debug", confirm_spend=True, wait_s=30)
    first, look = calls
    assert first["args"][1] is True   # the call's own yes, once
    assert look["args"] == () and look.get("say_env") is False
    assert "confirm_spend" not in look and "partition" not in look and "walltime" not in look


async def test_a_check_that_fails_is_answered_with_its_failure_never_checked_again(monkeypatch):
    """Review round 1 (2): a check that failed with a real error was waited on, each look rebuilding the runner and
    sending a fresh check. Now the failure is the answer, at once: no rebuild, no other check, no wait offered."""
    app, built = _cold_app()
    calls = _spy(monkeypatch)
    _soon(lambda: _land(built[-1], CanaryResult(ok=False, error="Executor is shutdown")))
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "provisioning" and "Executor is shutdown" in st.notice
    assert len(calls) == 2 and len(built) == 1 and len(built[-1].checks) == 1
    assert "wait_s=60" not in st.notice   # no wait offered beside a failure (nor carried over from the first answer)


async def test_a_terminal_failure_is_the_answer(monkeypatch):
    app, built = _cold_app()
    _soon(lambda: _land(built[-1], CanaryResult(ok=False, error="Identity failed to map to a local user name.")))
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "down" and "NO ACCOUNT" in st.notice and len(built[-1].checks) == 1


async def test_a_failed_check_offers_no_wait_at_all(monkeypatch):
    """The first answer after a check that failed (not a timeout) has nothing out to watch: no offer, and a wait asked
    for answers at once."""
    app, built = _cold_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    _land(built[-1], CanaryResult(ok=False, error="Executor is shutdown"))
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), wait_s=60)
    assert "Executor is shutdown" in st.notice and "wait_s=60" not in st.notice and len(calls) == 1


async def test_a_wait_is_capped_and_still_coming_up_says_so(monkeypatch):
    app, built = _cold_app()
    calls = _spy(monkeypatch)
    real = bring_up._wait_for_block

    async def capped(app_, shape, first, *, started, wait_s, **kw):
        # the cap counts from the call's start: set as the wait begins, so the wait itself has 0.3 s of it whatever the
        # first pass took (a fixed 0.3 s was spent by a slow first pass under a loaded test run: nothing was waited for)
        monkeypatch.setattr("hpc_bridge.bring_up._WAIT_MAX_S", time.monotonic() - started + 0.3)
        return await real(app_, shape, first, started=started, wait_s=wait_s, **kw)

    monkeypatch.setattr("hpc_bridge.bring_up._wait_for_block", capped)
    t0 = time.monotonic()
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=10_000)
    assert time.monotonic() - t0 < 30
    assert st.status == "provisioning" and st.notice.startswith("Still coming up after waiting ")
    assert st.notice.count("ensure_endpoint_up(wait_s=60) waits for it in one call.") == 1   # offered again, once
    assert "As this call began: " in st.notice
    assert len(calls) == 1 and len(built[-1].checks) == 1   # no look at all: the check never landed


async def test_a_check_past_its_time_is_not_offered_again(monkeypatch):
    """Past `_CANARY_MAX_WAIT_S` the next call sends the check again: the wait ends, and offers no wait."""
    app, built = _cold_app()

    def expire():
        built[-1].pending_check = lambda: None

    _soon(expire)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.notice.startswith("Still coming up after waiting ") and "The next ensure_endpoint_up looks again" in (
        st.notice)
    assert "wait_s=60" not in st.notice and len(built[-1].checks) == 1


@pytest.mark.parametrize("shape", ["compute", "login"])
async def test_a_teardown_during_the_wait_is_never_bootstrapped_over(monkeypatch, shape):
    """Review round 1 (6): the login shape's wait could have re-bootstrapped over a concurrent teardown. A wait only
    watches: once the endpoint is gone it answers, nothing provisioned or sent."""
    app, built = _cold_app(compute=shape == "compute")
    calls = _spy(monkeypatch)

    def teardown():
        app.state = EndpointState(endpoint_id=None)
        app.shapes.clear()
        app.facility.provisioned = False

    _soon(teardown)
    st = await server.ensure_endpoint_up(_Ctx(app), shape=shape, confirm_spend=shape == "compute", wait_s=60)
    assert st.notice.startswith("Stopped waiting after ") and "may be out of date" in st.notice
    assert app.facility.provisioned is False and app.state.endpoint_id is None and app.shapes == {}
    assert len(calls) == 1 and len(built[-1].checks) == 1


async def test_a_look_under_a_watch_that_no_longer_holds_does_nothing():
    """The look's own guard (server._ensure_up_steps, under the session's lock): a watch that does not hold raises,
    before any runtime is made or anything provisioned."""
    app, _built = _cold_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    watch = warmth.watch_of(app, "compute")
    assert watch is not None
    app.state = EndpointState(endpoint_id=None)
    app.shapes.clear()
    app.facility.provisioned = False
    token = warmth.WATCH.set(watch)
    try:
        with pytest.raises(warmth.WatchMoved):
            await server._ensure_endpoint_up(app, say_env=False)
    finally:
        warmth.WATCH.reset(token)
    assert app.facility.provisioned is False and app.shapes == {}


async def test_a_look_that_cannot_be_made_in_time_answers_within_the_margin(monkeypatch):
    """Review round 1 (3): the call answers within the limit plus `_WAIT_MARGIN_S`, however long the look would take."""
    app, built = _cold_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    first = await server._ensure_endpoint_up(app)
    assert first._waits
    real = bring_up._ensure_endpoint_up

    async def stuck(*a, **k):
        if warmth.WATCH.get() is not None:
            await asyncio.sleep(3600)
        return await real(*a, **k)

    monkeypatch.setattr("hpc_bridge.bring_up._ensure_endpoint_up", stuck)
    monkeypatch.setattr("hpc_bridge.bring_up._WAIT_MARGIN_S", 0.2)
    _soon(lambda: _land(built[-1], _UP), 0.02)
    t0 = time.monotonic()
    st = await server._wait_for_block(app, "compute", first, started=t0, wait_s=0.5)
    assert time.monotonic() - t0 < 5 and st.notice.startswith("Stopped waiting after ")
    # review rounds 2 and 3 (3; 2): its true reason — the check WAS answered, this call could not read it in time —
    # never "not answered yet", and no blame laid on another call (a slow service can overrun the margin as well)
    head = st.notice.split("As this call began")[0]
    assert "has been answered" in head and "could not read the answer in time" in head
    assert "not been answered" not in head and "wait_s=60" not in head and "was busy" not in head


async def test_a_login_gone_during_the_wait_is_said_as_such(monkeypatch):
    """Review round 2 (3): a look that met no stored Globus login stops saying so — not as a stop or a teardown."""
    from hpc_bridge.login import LoginNeededError

    app, built = _cold_app()

    async def gone(app_):
        raise LoginNeededError("no login")

    def land_after_logout():
        monkeypatch.setattr(warmth, "_require_login", gone)
        _land(built[-1], _UP)

    _soon(land_after_logout)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    head = st.notice.split("As this call began")[0]
    assert st.notice.startswith("Stopped waiting after ") and "Globus login went away" in head
    assert "teardown" not in head


async def test_a_wait_never_confirms_a_block_whose_yes_is_gone(monkeypatch):
    app, built = _cold_app()
    under_watch: list[bool] = []
    real = queues.before_submit

    async def estimate(*a, **k):
        under_watch.append(warmth.WATCH.get() is not None)
        return await real(*a, **k)

    monkeypatch.setattr(queues, "before_submit", estimate)

    def reaped_then_landed():
        _shape_runtime(app, "compute").spend_confirmed = False   # a reap or a rejection voided the yes meanwhile
        _land(built[-1], _UP)

    _soon(reaped_then_landed)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "needs_confirmation" and _shape_runtime(app, "compute").spend_confirmed is False
    assert True not in under_watch   # review round 2 (2): the look's spend question reads nothing on the scheduler


async def test_no_wait_on_a_spend_question(monkeypatch):
    app, _built = _cold_app()
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), wait_s=60)   # no yes: the question, at once
    assert st.status == "needs_confirmation" and len(calls) == 1


async def test_no_wait_on_a_held_pilot(monkeypatch):
    """A verdict the scheduler gave (HELD) does not change by waiting: answered at once, with no wait offered."""
    app, _built = _cold_app(pilots="H 5.pbsserver - held by the site\n")
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "provisioning" and "HELD" in st.notice and len(calls) == 1
    assert "wait_s=60" not in st.notice and not st._waits


async def test_a_likely_rejection_past_the_grace_is_not_waited_on():
    app, _built = _cold_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    _shape_runtime(app, "compute").block.cold_since = time.monotonic() - (server.PROVISION_GRACE_S + 10)
    st = await server._ensure_endpoint_up(app)
    assert st.status == "provisioning" and "REJECTED" in st.notice and not st._waits and "wait_s=60" not in st.notice


async def test_a_queued_pilot_is_still_one_to_wait_on():
    app, _built = _cold_app(pilots="PENDING 8675991\n")
    st = await server._ensure_endpoint_up(app, confirm_spend=True)
    assert st.status == "provisioning" and "8675991" in st.notice and st._waits


async def test_no_wait_when_the_login_has_expired():
    app, built = _cold_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    built[-1]._canary = CanaryResult(ok=False, error="invalid_grant", login_expired=True)
    st = await server._ensure_endpoint_up(app)
    assert st.status == "provisioning" and not st._waits


async def test_the_login_node_coming_up_is_one_to_wait_on_and_keeps_the_calls_own_notes(monkeypatch):
    """Review round 1 (5): an answer after a wait dropped the first answer's notes on the call's own arguments (the
    login shape's ignored partition). It keeps the first answer whole, after "As this call began:"."""
    app, built = _cold_app(compute=False)
    first = await server._ensure_endpoint_up(app, shape="login", partition="debug")
    assert first.status == "provisioning" and first._waits
    assert "ensure_endpoint_up(shape='login', wait_s=60) waits for it in one call." in first.notice
    _soon(lambda: _land(built[-1], _UP))
    st = await server.ensure_endpoint_up(_Ctx(app), shape="login", partition="debug", wait_s=30)
    assert st.status == "up" and "ignored 'debug'" in st.notice and "wait_s=60" not in st.notice


# ---- the real GlobusRunner, with a stand-in Executor (review round 2) ------------------------------------------------

class _Ex:
    """An Executor stand-in: each submit is a future the test resolves."""

    def __init__(self):
        import concurrent.futures

        self.futs: list[concurrent.futures.Future] = []
        self._mk = concurrent.futures.Future

    def submit(self, fn, **kw):
        f = self._mk()
        self.futs.append(f)
        return f

    def shutdown(self, *a, **k):
        pass


_ANSWER = SimpleNamespace(stdout="HPCB_CANARY\nHPCB_JOB 4242\n", stderr="", returncode=0)


def _real_app() -> tuple[AppCtx, list[_Ex]]:
    """A facility whose compute runners are real GlobusRunners on stand-in Executors (the login runner a warm fake)."""
    from hpc_bridge import runner as runner_mod

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    exs: list[_Ex] = []

    def factory(eid, user_endpoint_config=None, **kw):
        if not (user_endpoint_config or {}).get("compute"):
            return _FakeRunner(eid, _Res(0, "", ""))
        ex = _Ex()
        exs.append(ex)
        return runner_mod.GlobusRunner(eid, executor_factory=lambda: ex, user_endpoint_config=user_endpoint_config,
                                       timeout=kw.get("timeout", 5.0), walltime=kw.get("walltime"))

    app.runner_factory = factory
    return app, exs


@pytest.fixture
def _short_checks(monkeypatch):
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)
    monkeypatch.setattr("hpc_bridge.bring_up._WAIT_POLL_S", 0.3)


async def test_the_real_runner_reads_only_the_watched_check_once_and_sends_none():
    """GlobusRunner.pending_check and read_check: a look reads that one check's own answer, once, whatever its age —
    never another check, never a synthetic answer, never a send."""
    from hpc_bridge import runner as runner_mod

    ex = _Ex()
    r = runner_mod.GlobusRunner("eid", executor_factory=lambda: ex)
    assert r.pending_check() is None and r.read_check(None) is None and ex.futs == []
    assert (await r.canary(timeout=0.05)).error == "timeout" and len(ex.futs) == 1   # the call's own check: out
    check = r.pending_check()
    assert check is ex.futs[0] and r.read_check(check) is None   # not landed: nothing to read
    check.set_result(_ANSWER)
    r._canary_done_at = time.monotonic() - 3600                  # landed long ago: still that check's own answer
    got = r.read_check(check)
    assert got is not None and got.ok and got.worker_job == "4242" and len(ex.futs) == 1
    assert r.read_check(check) is None and len(ex.futs) == 1     # read once
    await r.canary(timeout=0.05)                                  # a call's own check: sent again
    failed_check = r.pending_check()
    failed_check.set_exception(RuntimeError("Executor is shutdown"))
    failed = r.read_check(failed_check)
    assert failed is not None and not failed.ok and "Executor is shutdown" in (failed.error or "")
    r2 = runner_mod.GlobusRunner("eid", executor_factory=lambda: ex)
    await r2.canary(timeout=0.05)
    other = r2.pending_check()
    other.set_result(_ANSWER)
    assert (await r2.canary(timeout=0.05)).ok                     # another reader takes the landed answer first…
    assert r2.read_check(other) is None                           # …so a look finds it is not its to read
    await r2.canary(timeout=0.05)
    r2._canary_submitted_at = time.monotonic() - runner_mod._CANARY_MAX_WAIT_S - 1
    assert r2.pending_check() is None                             # past its time: the next call sends it again


async def test_a_check_another_call_read_first_is_not_a_reap(_short_checks):
    """Review round 2 (1), the reviewer's probe: the watched check lands, another call (a plain ensure_endpoint_up)
    takes the lock first and reads it — the block is up and dated. The wait's look then answers up from that state:
    never a reap, never a synthetic answer over the real one, nothing sent."""
    app, exs = _real_app()
    first = await server._ensure_endpoint_up(app, confirm_spend=True)
    assert first.status == "provisioning" and first._waits, first.notice
    task = asyncio.create_task(server._wait_for_block(app, "compute", first, started=time.monotonic(), wait_s=5))
    await asyncio.sleep(0.05)
    exs[-1].futs[0].set_result(_ANSWER)
    other = await server._ensure_endpoint_up(app)          # the concurrent call, inside the wait's 0.3 s poll gap
    st = await task
    rt = app.shapes["compute"]
    assert other.status == "up"
    assert st.status == "up" and rt.reap.why is None and rt.spend_confirmed and rt.block.since is not None
    assert rt.last_canary is not None and rt.last_canary.ok and rt.last_canary.worker_job == "4242"
    assert len(exs) == 1 and len(exs[-1].futs) == 1


async def test_two_waits_on_one_check_do_not_reap_the_block(monkeypatch, _short_checks):
    """Review round 2 (1, 2), the reviewer's probe: two calls wait on the same block; the first look reads the landed
    check and dates the block, the second answers up from that state. Neither reads the scheduler.

    The check lands once BOTH calls wait — never after a fixed delay: a first pass outlasting it under a loaded test run
    read the landed check itself (up, no wait), and the other call's own pass then sent a new check, as every status
    probe does (failed at random, CI py3.14, 2026-12-16). A check read between a call's locked step and its answer is
    the next test's."""
    app, exs = _real_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    seen: list[bool] = []
    real = queues.before_submit

    async def spy(*a, **k):
        seen.append(warmth.WATCH.get() is not None)
        return await real(*a, **k)

    monkeypatch.setattr(queues, "before_submit", spy)
    waiting: set[asyncio.Task] = set()
    real_sleep = bring_up._wait_sleep

    async def sleep(s: float) -> None:   # a call in its wait: its first pass answered, offering the wait
        waiting.add(asyncio.current_task())
        await real_sleep(s)

    monkeypatch.setattr("hpc_bridge.bring_up._wait_sleep", sleep)
    t1 = asyncio.create_task(server.ensure_endpoint_up(_Ctx(app), wait_s=60))
    t2 = asyncio.create_task(server.ensure_endpoint_up(_Ctx(app), wait_s=60))
    end = time.monotonic() + 30
    while len(waiting) < 2 and not (t1.done() or t2.done()):
        assert time.monotonic() < end, "the two calls never both waited"
        await asyncio.sleep(0.01)
    assert len(waiting) == 2, (t1.done() and t1.result(), t2.done() and t2.result())
    exs[-1].futs[0].set_result(_ANSWER)
    a, b = await t1, await t2
    rt = app.shapes["compute"]
    assert a.status == "up" and b.status == "up" and rt.reap.why is None and rt.spend_confirmed
    assert True not in seen and len(exs) == 1 and len(exs[-1].futs) == 1


async def test_a_check_another_call_reads_while_this_answer_is_finished_is_still_waited_on(monkeypatch,
                                                                                          _short_checks):
    """The race behind the flake above (2026-12-16): a call's locked step decides `provisioning` with its check out,
    and finishes its answer off the lock (the pilot probe rides the login shape). Another call takes the lock meanwhile
    and reads the landed check: the block is up. The answer still offers the wait on the check its own pass left out
    (taken under the lock), so the wait's look answers up from the state that call left — never "allocating nodes…" of
    a block already up, with no wait, as when the check was looked up again after the probe (none was out by then)."""
    app, exs = _real_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)   # the block's check: out
    real = bring_up._probe_cold_block
    other: list = []

    async def probe(*a, **k):
        got = await real(*a, **k)
        if not other:   # (once) this call's answer is decided: the check lands, another call reads it first
            other.append(None)
            exs[-1].futs[0].set_result(_ANSWER)
            other[0] = await server._ensure_endpoint_up(app)
        return got

    monkeypatch.setattr("hpc_bridge.bring_up._probe_cold_block", probe)
    st = await server.ensure_endpoint_up(_Ctx(app), wait_s=60)
    rt = app.shapes["compute"]
    assert other[0].status == "up"
    assert st.status == "up" and st.notice.startswith("After waiting "), st.notice
    assert rt.reap.why is None and len(exs) == 1 and len(exs[-1].futs) == 1   # nothing sent, nothing reaped


async def test_a_check_that_lands_inside_the_locked_step_is_still_waited_on(monkeypatch, _short_checks):
    """Review round 1 of #377 (the reviewer's probe): the SDK's thread lands the check after the canary's wait gave up
    and before the answer is decided, still under the lock (here: from the env repair `_provision` runs next). No call
    has read it, so it is no longer "out" (`pending_check`) — but it is the runner's own, unread
    (`warmth.landed_unread`): the answer still offers the wait on it, and the wait's one look reads it — up — never
    "allocating nodes…" at once."""
    app, exs = _real_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)   # the block's check: out
    real = warmth._repair_broken_env
    landed: list[bool] = []

    async def repair(app_, shape, rt, block):
        if not landed and exs[-1].futs and not exs[-1].futs[0].done():
            landed.append(True)
            exs[-1].futs[0].set_result(_ANSWER)   # the SDK's thread lands it now, under the lock
        return await real(app_, shape, rt, block)

    monkeypatch.setattr(warmth, "_repair_broken_env", repair)
    st = await server.ensure_endpoint_up(_Ctx(app), wait_s=60)
    assert landed and st.status == "up" and st.notice.startswith("After waiting "), st.notice
    assert len(exs) == 1 and len(exs[-1].futs) == 1 and app.shapes["compute"].reap.why is None


@pytest.mark.parametrize("wait_s", [0, 60])
async def test_a_check_another_call_read_as_failed_meanwhile_is_offered_no_wait(monkeypatch, _short_checks, wait_s):
    """Review round 1 of #377: while this call finishes its answer off the lock, another call reads the watched check
    as FAILED (its runner marked for a rebuild). The answer offers no wait on it (`_still_watchable`); a wait_s call
    still watches it and says the failure that call recorded — never a wait on a check known to have failed."""
    app, exs = _real_app()
    await server._ensure_endpoint_up(app, confirm_spend=True)
    real = bring_up._probe_cold_block
    other: list = []

    async def probe(*a, **k):
        got = await real(*a, **k)
        if not other:
            other.append(None)
            exs[-1].futs[0].set_exception(RuntimeError("Executor is shutdown"))
            other[0] = await server._ensure_endpoint_up(app)   # another call reads the failure first
        return got

    monkeypatch.setattr("hpc_bridge.bring_up._probe_cold_block", probe)
    st = await server.ensure_endpoint_up(_Ctx(app), wait_s=wait_s)
    assert app.shapes["compute"].runner_stale and "Executor is shutdown" in (other[0].notice or "")
    assert "waits for it in one call" not in st.notice, st.notice
    if wait_s:
        head = st.notice.split("As this call began")[0]
        assert "another call read the check this call waited for, and it had failed" in head, st.notice
    assert len(exs) == 1   # nothing rebuilt or sent by this call


@pytest.mark.parametrize("what", ["new_login", "partition_switch"])
async def test_a_runner_marked_stale_for_another_reason_is_not_said_as_a_failed_check(what, _short_checks):
    """Review round 3 (1), the reviewer's probe: "another call read the check … and it had failed" only when the watched
    check landed and another call read it. A runner marked for a rebuild for another reason (a Globus login landing in
    another call; another call switching the queue) while the check is still out is what the wait watched changing."""
    app, exs = _real_app()
    first = await server._ensure_endpoint_up(app, confirm_spend=True)
    assert first._waits
    task = asyncio.create_task(server._wait_for_block(app, "compute", first, started=time.monotonic(), wait_s=5))
    await asyncio.sleep(0.05)
    if what == "new_login":
        warmth._forget_identity_verdicts(app)            # a Globus login landed in another call (authenticate)
    else:
        await server._ensure_endpoint_up(app, partition="other")   # another call names another queue: a switch
    st = await task
    head = st.notice.split("As this call began")[0]
    assert not exs[0].futs[0].done()                     # the watched check is still out
    assert "had failed" not in head and "changed meanwhile" in head, head


async def test_a_failure_another_call_read_first_is_answered_from_its_record(_short_checks):
    """The other reader took a landed FAILURE: the look answers from what it recorded (`last_canary`, the real one),
    never overwriting it with a synthetic timeout."""
    app, exs = _real_app()
    first = await server._ensure_endpoint_up(app, confirm_spend=True)
    task = asyncio.create_task(server._wait_for_block(app, "compute", first, started=time.monotonic(), wait_s=5))
    await asyncio.sleep(0.05)
    exs[-1].futs[0].set_exception(RuntimeError("Executor is shutdown"))
    await server._ensure_endpoint_up(app)                 # the concurrent call reads the failure
    st = await task
    rt = app.shapes["compute"]
    assert rt.last_canary is not None and "Executor is shutdown" in (rt.last_canary.error or "")
    head = st.notice.split("As this call began")[0]
    assert st.status == "provisioning" and rt.reap.why is None and len(exs) == 1   # no rebuild from the wait
    assert "another call read the check this call waited for, and it had failed" in head
    assert "Executor is shutdown" in head and "teardown" not in head


@pytest.mark.parametrize("given,limit", [(0, 0.0), (None, 0.0), (-5, 0.0), (math.nan, 0.0), ("x", 0.0), (30, 30.0),
                                         (90, 90.0), (10_000, 90.0), (math.inf, 90.0)])
def test_the_wait_limit(given, limit):
    assert server._wait_limit(given) == limit


# ---- connect_facility: no wait of its own; it offers ensure_endpoint_up's where that would watch a check -----------

def test_connect_has_no_wait_of_its_own():
    import inspect

    assert "wait_s" not in inspect.signature(server.connect_facility).parameters


@pytest.mark.parametrize("out,listing", [(True, None), (True, object()), (False, None), (False, object())])
def test_connect_offers_the_login_wait_only_while_its_check_is_out(out, listing):
    runner = SimpleNamespace(pending_check=lambda: object() if out else None)
    app = SimpleNamespace(shapes={"login": SimpleNamespace(runner=runner, runner_stale=False)})
    words = connect._coming_up_words(app, SimpleNamespace(allocation=listing))
    then = " to read your allocations" if listing is not None else ""
    if out:
        assert words == ("bringing up the login node: ensure_endpoint_up(shape='login', wait_s=60) waits for it in "
                         f"one call; then call connect_facility again{then}.")
    else:
        assert words == f"bringing up the login node; call connect_facility again shortly{then}."
