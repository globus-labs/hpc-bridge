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

from hpc_bridge import connect, server, warmth
from hpc_bridge.context import AppCtx
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _shape_runtime
from tests.fakes import FakeFacility
from tests.test_server import _Ctx, _FakeRunner, _Res

_UP = CanaryResult(ok=True, worker_host="a070", worker_python="3.11.7", worker_dill="0.3.9")
_COLD = CanaryResult(ok=False, error="timeout")


@pytest.fixture(autouse=True)
def _quick(monkeypatch):
    monkeypatch.setattr(server, "_WAIT_POLL_S", 0.01)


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
    real = server._ensure_endpoint_up

    async def spy(app, shape="compute", *args, **kwargs):
        calls.append({"args": args, "watched": warmth.WATCH.get() is not None, **kwargs})
        return await real(app, shape, *args, **kwargs)

    monkeypatch.setattr(server, "_ensure_endpoint_up", spy)
    return calls


def _soon(fn, delay: float = 0.05) -> None:
    asyncio.get_running_loop().call_later(delay, fn)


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
    monkeypatch.setattr(server, "_WAIT_MAX_S", 0.3)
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
    real = server._ensure_endpoint_up

    async def stuck(*a, **k):
        if warmth.WATCH.get() is not None:
            await asyncio.sleep(3600)
        return await real(*a, **k)

    monkeypatch.setattr(server, "_ensure_endpoint_up", stuck)
    monkeypatch.setattr(server, "_WAIT_MARGIN_S", 0.2)
    _soon(lambda: _land(built[-1], _UP), 0.02)
    t0 = time.monotonic()
    st = await server._wait_for_block(app, "compute", first, started=t0, wait_s=0.5)
    assert time.monotonic() - t0 < 5 and st.notice.startswith("Still coming up after waiting ")
    assert "wait_s=60" not in st.notice.split("As this call began")[0]   # the check has landed: nothing to watch now


async def test_a_wait_never_confirms_a_block_whose_yes_is_gone(monkeypatch):
    app, built = _cold_app()

    def reaped_then_landed():
        _shape_runtime(app, "compute").spend_confirmed = False   # a reap or a rejection voided the yes meanwhile
        _land(built[-1], _UP)

    _soon(reaped_then_landed)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "needs_confirmation" and _shape_runtime(app, "compute").spend_confirmed is False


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


async def test_the_real_runner_reads_its_check_out_and_never_sends_one_for_a_look():
    """GlobusRunner.pending_check and canary(send=False), on the real runner with a stand-in Executor."""
    import concurrent.futures

    from hpc_bridge import runner as runner_mod

    class _Ex:
        def __init__(self):
            self.futs: list[concurrent.futures.Future] = []

        def submit(self, fn, **kw):
            f: concurrent.futures.Future = concurrent.futures.Future()
            self.futs.append(f)
            return f

    ex = _Ex()
    r = runner_mod.GlobusRunner("eid", executor_factory=lambda: ex)
    assert r.pending_check() is None and (await r.canary(timeout=0.05, send=False)).error == "timeout"
    assert ex.futs == []                                   # a look with nothing out sends nothing
    assert (await r.canary(timeout=0.05)).error == "timeout" and len(ex.futs) == 1   # the call's own check: out
    assert r.pending_check() is ex.futs[0]
    assert (await r.canary(timeout=0.05, send=False)).error == "timeout" and len(ex.futs) == 1
    ex.futs[0].set_exception(RuntimeError("Executor is shutdown"))
    assert r.pending_check() is None                       # landed: nothing out to watch
    failed = await r.canary(timeout=0.05, send=False)
    assert not failed.ok and "Executor is shutdown" in (failed.error or "") and len(ex.futs) == 1   # handed back
    assert (await r.canary(timeout=0.05, send=False)).error == "timeout" and len(ex.futs) == 1     # never re-sent
    await r.canary(timeout=0.05)                           # a call's own check: sent again
    r._canary_submitted_at = time.monotonic() - runner_mod._CANARY_MAX_WAIT_S - 1
    assert r.pending_check() is None                       # past its time: the next call sends it again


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
