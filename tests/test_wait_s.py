"""One wait instead of repeated polls: ensure_endpoint_up's and connect_facility's `wait_s` (default 0: the answer at
once, as before; at most 90). While the block is still coming up the call waits server-side and answers once — up, or
anything that ends the waiting (down, a spend question, a scheduler verdict). Each look is the call made again with no
terms and no confirm_spend: a wait never starts, holds or confirms a block."""
from __future__ import annotations

import math
import time

import pytest

from hpc_bridge import server
from hpc_bridge.context import AppCtx
from hpc_bridge.models import ConnectFacilityResult, EndpointStatus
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


def _cold_app(pilots: str = "") -> tuple[AppCtx, list[_FakeRunner]]:
    """A facility whose compute block is still coming up (its check times out); its login runner answers the pilot
    probe with `pilots`. The compute runners built are returned, so a test can bring the block up."""
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    built: list[_FakeRunner] = []

    def factory(eid, user_endpoint_config=None, **_kw):
        if not (user_endpoint_config or {}).get("compute"):   # the login runner: the pilot probe reads this
            return _FakeRunner(eid, _Res(0, pilots, ""))
        r = _FakeRunner(eid, _Res(0, "", ""), canary_result=_COLD)
        built.append(r)
        return r

    app.runner_factory = factory
    return app, built


def _spy(monkeypatch, before=None) -> list[dict]:
    """Every `_ensure_endpoint_up` call the tool makes, with its arguments; `before(n)` runs ahead of the n-th."""
    calls: list[dict] = []
    real = server._ensure_endpoint_up

    async def spy(app, shape="compute", *args, **kwargs):
        calls.append({"args": args, **kwargs})
        if before is not None:
            before(len(calls))
        return await real(app, shape, *args, **kwargs)

    monkeypatch.setattr(server, "_ensure_endpoint_up", spy)
    return calls


async def test_the_default_answers_at_once_as_before_and_names_the_wait(monkeypatch):
    app, _built = _cold_app()
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True)
    assert st.status == "provisioning" and len(calls) == 1
    assert "After waiting" not in st.notice
    assert "ensure_endpoint_up(wait_s=60) waits for it in one call." in st.notice


async def test_a_wait_answers_once_the_block_is_up(monkeypatch):
    app, built = _cold_app()

    def come_up(n):
        if n == 3:   # the second look: a worker answers now
            built[-1]._canary = _UP

    calls = _spy(monkeypatch, come_up)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=30)
    assert st.status == "up" and len(calls) == 3, (st.status, len(calls))
    assert st.notice.startswith("After waiting ") and "worker live" in st.notice
    assert st.block is not None   # the receipt of the call's own yes, kept
    assert "wait_s=60" not in st.notice


async def test_each_look_carries_no_terms_and_no_yes(monkeypatch):
    app, built = _cold_app()

    def come_up(n):
        if n == 3:
            built[-1]._canary = _UP

    calls = _spy(monkeypatch, come_up)
    await server.ensure_endpoint_up(_Ctx(app), partition="debug", confirm_spend=True, wait_s=30)
    first, looks = calls[0], calls[1:]
    assert first["args"][1] is True   # the call's own yes, once
    assert len(looks) == 2 and all(c["args"] == () and c.get("say_env") is False for c in looks), looks
    assert all("confirm_spend" not in c and "partition" not in c and "walltime" not in c for c in looks), looks


async def test_a_wait_is_capped_and_answers_with_the_last_look(monkeypatch):
    app, _built = _cold_app()
    calls = _spy(monkeypatch)
    monkeypatch.setattr(server, "_WAIT_MAX_S", 2.0)   # room for a loaded machine's first pass, then at least one look
    t0 = time.monotonic()
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=10_000)
    assert time.monotonic() - t0 < 60 and len(calls) >= 2   # never the 10,000 s asked (60: a loaded machine's slack)
    assert st.status == "provisioning" and st.notice.startswith("After waiting ")
    assert "ensure_endpoint_up(wait_s=60)" in st.notice   # still coming up: the way to wait again


@pytest.mark.parametrize("given,limit", [(0, 0.0), (None, 0.0), (-5, 0.0), (math.nan, 0.0), ("x", 0.0), (30, 30.0),
                                         (90, 90.0), (10_000, 90.0), (math.inf, 90.0)])
def test_the_wait_limit(given, limit):
    assert server._wait_limit(given) == limit


async def test_a_wait_ends_at_once_on_a_terminal_answer(monkeypatch):
    app, built = _cold_app()

    def no_account(n):
        if n == 2:   # the facility's endpoint maps this identity to no local account: terminal
            built[-1]._canary = CanaryResult(ok=False, error="Identity failed to map to a local user name.")

    calls = _spy(monkeypatch, no_account)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "down" and len(calls) == 2 and "NO ACCOUNT" in st.notice


async def test_a_likely_rejection_past_the_grace_ends_the_wait(monkeypatch):
    """Past the cold-start grace with no pilot listed, the probe says likely REJECTED: a verdict to tell the user, not
    a queue to wait out."""
    app, _built = _cold_app()

    def past_grace(n):
        if n == 2:
            _shape_runtime(app, "compute").block.cold_since = time.monotonic() - (server.PROVISION_GRACE_S + 10)

    calls = _spy(monkeypatch, past_grace)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "provisioning" and "REJECTED" in st.notice and len(calls) == 2
    assert "wait_s=60" not in st.notice


async def test_a_wait_never_confirms_a_block_whose_yes_is_gone(monkeypatch):
    app, _built = _cold_app()

    def reaped(n):
        if n == 2:   # the block's yes is gone meanwhile (a reap, a rejection): the next look is the spend question
            _shape_runtime(app, "compute").spend_confirmed = False

    calls = _spy(monkeypatch, reaped)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "needs_confirmation" and len(calls) == 2
    assert _shape_runtime(app, "compute").spend_confirmed is False


async def test_no_wait_on_a_spend_question(monkeypatch):
    app, _built = _cold_app()
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), wait_s=60)   # no yes: the question, at once
    assert st.status == "needs_confirmation" and len(calls) == 1


async def test_no_wait_on_a_held_pilot(monkeypatch):
    """A verdict the scheduler gave (HELD) does not change by waiting: answered at once, with no wait advice."""
    app, _built = _cold_app(pilots="H 5.pbsserver - held by the site\n")
    calls = _spy(monkeypatch)
    st = await server.ensure_endpoint_up(_Ctx(app), confirm_spend=True, wait_s=60)
    assert st.status == "provisioning" and "HELD" in st.notice and len(calls) == 1
    assert "wait_s=60" not in st.notice and not st._waits


async def test_a_queued_pilot_is_still_one_to_wait_on():
    app, _built = _cold_app(pilots="PENDING 8675991\n")
    st = await server._ensure_endpoint_up(app, confirm_spend=True)
    assert st.status == "provisioning" and "8675991" in st.notice and st._waits


async def test_no_wait_when_the_login_has_expired(monkeypatch):
    app, built = _cold_app()
    st = await server._ensure_endpoint_up(app, confirm_spend=True)
    built[-1]._canary = CanaryResult(ok=False, error="invalid_grant", login_expired=True)
    st = await server._ensure_endpoint_up(app)
    assert st.status == "provisioning" and not st._waits


async def test_the_login_node_coming_up_is_one_to_wait_on():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""),
                                                                                    canary_result=_COLD)
    st = await server._ensure_endpoint_up(app, shape="login")
    assert st.status == "provisioning" and st._waits
    assert "ensure_endpoint_up(shape='login', wait_s=60) waits for it in one call." in st.notice


# ---- connect_facility --------------------------------------------------------------------------------------------

def _connects(monkeypatch, answers: list[ConnectFacilityResult]) -> list[dict]:
    calls: list[dict] = []

    async def fake(app, facility, ssh_host=None, details=None, route=None):
        calls.append({"facility": facility, "ssh_host": ssh_host, "details": details, "route": route})
        return answers[min(len(calls), len(answers)) - 1].model_copy(deep=True)

    monkeypatch.setattr(server, "_connect_facility", fake)
    return calls


_COMING = ConnectFacilityResult(phase="provisioning", facility="anvil",
                                notice="Globus login landed as alice. bringing up the login node; call "
                                       "connect_facility again shortly — with wait_s=60 one call waits for it.")
_BOUND = ConnectFacilityResult(phase="needs_account", facility="anvil", notice="login node is up; the terms …")


async def test_connect_answers_at_once_by_default(monkeypatch):
    calls = _connects(monkeypatch, [_COMING, _BOUND])
    res = await server.connect_facility("anvil", _Ctx(AppCtx(facility=FakeFacility(), profile=Profile())))
    assert res.phase == "provisioning" and len(calls) == 1


async def test_connect_waits_for_the_login_node_and_says_what_its_first_answer_said(monkeypatch):
    from hpc_bridge.models import FacilityDetails

    calls = _connects(monkeypatch, [_COMING, _COMING, _BOUND])
    details = FacilityDetails(ssh_host="login.example.org", interface="ib0", env_setup="true", scratch_root="/s",
                              partition="debug")
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    res = await server.connect_facility("anvil", _Ctx(app), ssh_host="login.example.org", details=details,
                                        route="personal", wait_s=60)
    assert res.phase == "needs_account" and len(calls) == 3
    assert res.notice.startswith("Globus login landed as alice. After waiting ")   # said once, kept
    assert res.notice.endswith("login node is up; the terms …")
    assert calls[0]["details"] is details
    assert all(c["details"] is None and c["ssh_host"] == "login.example.org" and c["route"] == "personal"
               for c in calls[1:])   # the session polls the config the first call gave


async def test_connect_wait_is_capped(monkeypatch):
    still = _COMING.model_copy(update={"notice": "bringing up the login node; call connect_facility again shortly."})
    calls = _connects(monkeypatch, [_COMING, still])
    monkeypatch.setattr(server, "_WAIT_MAX_S", 1.0)
    res = await server.connect_facility("anvil", _Ctx(AppCtx(facility=FakeFacility(), profile=Profile())),
                                        wait_s=600)
    assert res.phase == "provisioning" and len(calls) >= 2
    assert res.notice.startswith("Globus login landed as alice. After waiting ") and res.notice.endswith("shortly.")


def test_an_answer_with_no_waiting_words_keeps_its_own_notice():
    first = EndpointStatus(status="provisioning", block_state="cold", notice="something else entirely")
    last = EndpointStatus(status="up", block_state="warm", notice="worker live")
    assert server._after_wait(first, last, 12.0, "allocating nodes").notice == "After waiting 12 s: worker live"
