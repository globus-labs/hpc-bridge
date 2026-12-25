"""The consent to the Academy exchange is apart from the login (vault `Planned/Stewards.md` §8, B, 2026-12-17), and
stewards never need it given: work placed without it has none. What cannot go on without it asks for it and waits: a
compute block, or a campaign, on an endpoint hpc-bridge set up (section 6).

hpc-bridge's own Globus login asks only what hpc-bridge itself needs (Globus Compute and Auth). The Academy exchange's
consent is a second, separate login against the same app and store (login.LoginFlow(exchange=True)), asked once per
server by the first steward placement that finds no exchange token, and never waited for. Declining it — or never
answering — means "hpc-bridge works, without stewards", never "no login": the record says `no_exchange_consent`, the
agent is told once, in one plain line, how to give it later (authenticate(stewards=True)), and a consent given later is
read by the next placement, with no restart.

Every Globus store here is an in-memory one holding made-up token data, read by the REAL Globus app the product builds
(login._default_app_factory), so "which login is complete" is the SDK's own verdict. Nothing reaches a network: every
flow is in paste mode (a link built locally, never a browser), and an HTTP request fails the test.
"""
from __future__ import annotations

import time
import urllib.parse
import uuid

import pytest

from hpc_bridge import (
    bring_up,
    config,
    core,
    exchange,
    ledger_session,
    login,
    login_flow_manager,
    login_gate,
    stewards,
)
from hpc_bridge.context import AppCtx
from hpc_bridge.credentials import _required_scopes
from hpc_bridge.login import LoginFlow
from hpc_bridge.models import CampaignResult
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility
from tests.test_stewards import HOUR, STEWARD_MARKS, TOKEN, _box, _script, _submit, _world

pytestmark = pytest.mark.usefixtures("no_http", "no_browser", "no_identity_lookup")


# ---- the store, the flows, and no network ------------------------------------------------------------------------

def _x() -> tuple[str, str]:
    """The hosted exchange's resource server and scope (academy-py's)."""
    got = exchange.exchange_scope()
    assert got is not None
    return got


@pytest.fixture(autouse=True)
def _hosted_exchange(monkeypatch):
    for k in ("HPC_BRIDGE_EXCHANGE_URL", "HPC_BRIDGE_EXCHANGE_SCOPE", "HPC_BRIDGE_STEWARD_TEST_TOKEN_S"):
        monkeypatch.delenv(k, raising=False)


@pytest.fixture
def no_http(monkeypatch):
    import requests

    def refuse(self, req, **_kw):
        pytest.fail(f"an HTTP request was made: {req.method} {req.url}")

    monkeypatch.setattr(requests.Session, "send", refuse)


@pytest.fixture
def no_identity_lookup(monkeypatch):
    """"…given as <who>": the label of a login that landed, which the real helper reads from Globus Auth."""
    monkeypatch.setattr(login_gate, "globus_identity_label", lambda: "someone@example.org")


@pytest.fixture
def no_browser(monkeypatch):
    from hpc_bridge import login_flow_manager

    def refuse(**_kw):
        pytest.fail("a browser login was armed")

    monkeypatch.setattr(login_flow_manager.CapturingLocalServerManager, "build", staticmethod(refuse))


@pytest.fixture
def store(monkeypatch):
    """The Compute SDK's token store, in memory — the login's namespace, and the stewards' consent's own namespace
    (login._exchange_namespace) beside it: `hold(core=…, exchange=…)` stores made-up token data, as a login (and a
    consent) of those scopes would."""
    from globus_compute_sdk.sdk.auth import token_storage as gc_storage
    from globus_sdk.token_storage import MemoryTokenStorage, TokenStorageData

    st, consent = MemoryTokenStorage(), MemoryTokenStorage()
    monkeypatch.setattr(gc_storage, "get_token_storage", lambda: st)
    monkeypatch.setattr(login, "_exchange_namespace", lambda _core: consent)

    def put(where, scopes: dict[str, list[str]]) -> None:
        where.store_token_data_by_resource_server({
            rs: TokenStorageData(resource_server=rs, identity_id="ident-0000-made-up", scope=" ".join(s),
                                 access_token=f"at-made-up-{rs[:8]}", refresh_token=f"rt-made-up-{rs[:8]}",
                                 expires_at_seconds=int(time.time()) + 3600, token_type="Bearer")
            for rs, s in scopes.items()})

    def hold(*, core: bool = True, exchange: bool = False) -> None:
        if core:
            put(st, {rs: list(s) for rs, s in _required_scopes().items()})
        if exchange:   # the consent's own login: openid and the exchange's scope, into its own namespace
            rs, scope = _x()
            put(consent, {"auth.globus.org": ["openid"], rs: [scope]})

    st.hold, st.consent = hold, consent
    return st


def _consent_flow() -> LoginFlow:
    """The stewards' optional consent's flow (login.LoginFlow.exchange), in paste mode: a link, never a browser."""
    flow = LoginFlow(mode_override="paste")
    flow.exchange = True
    return flow


def _consented() -> bool:
    return not _consent_flow().login_required()


@pytest.fixture
def refresh(monkeypatch):
    """login.exchange_token as the real one answers, without its network refresh: a made-up token while the stored
    login holds the exchange consent (the real SDK app's verdict), else none."""
    calls: list[int] = []

    def fake(app_factory=None):
        calls.append(1)
        return (TOKEN, time.time() + 48 * HOUR) if _consented() else None

    monkeypatch.setattr(login, "exchange_token", fake)
    return calls


def _world_with_login(tmp_path, monkeypatch, *, on: bool):
    w = _world(tmp_path, on=on)
    monkeypatch.setattr(stewards, "_now", w.clock)
    w.app.login_flow = LoginFlow(mode_override="paste")   # hpc-bridge's own login, gating as the server's does
    w.app.exchange_flow = _consent_flow()
    return w


CAP = {"cap": 40}   # the first job's envelope: room for the jobs each test submits (4 an hour each)


def _scopes_of(url: str) -> set[str]:
    return set(urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["scope"][0].split())


def _url_in(notice: str) -> str:
    return next(t for t in notice.split() if t.startswith("https://auth.globus.org/")).rstrip(".,;")


# ---- 1. a login with only hpc-bridge's own scopes is complete -------------------------------------------------------

async def test_a_login_holding_only_hpc_bridges_own_scopes_is_complete_and_stored_with_stewards_on(monkeypatch, store):
    """Red on main: with stewards on, the login also required the exchange's scope, so this login was "missing"."""
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "1")
    store.hold(core=True)
    rs, _scope = _x()
    assert rs not in login.required_scopes()                       # hpc-bridge's own login never asks the exchange
    assert LoginFlow().login_required() is False                   # the SDK's own verdict: a complete login
    login.require_stored_login()                                   # the gate before every Compute SDK Client
    assert LoginFlow().check_stored_login() == ("works", None)     # valid tokens: no refresh, no network
    app = AppCtx(facility=FakeFacility(), profile=Profile(), stewards=True, login_flow=LoginFlow(mode_override="paste"))
    assert await login_gate._login_for(app) is None                # a tool's gate: nothing to ask
    got = await login_gate._authenticate(app)
    assert got.phase == "logged_in" and got.login_url is None, got
    # ...and the consent's own flow sees it as not given — that alone, a separate login
    assert _consent_flow().login_required() is True


# ---- 2. no consent: the job submits, with no steward and one plain line -------------------------------------------

async def test_with_stewards_on_and_no_exchange_consent_a_job_submits_with_none_and_one_plain_line(tmp_path,
                                                                                                    monkeypatch, store):
    """Red on main: the login held only hpc-bridge's own scopes, so the job was refused for want of a login."""
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert out.phase == "queued", (out.phase, out.notice)
    box = _box(w, out.job.job_id)
    assert box is not None and (box["mailbox"], box["why_none"]) == (None, "no_exchange_consent"), box
    assert not any(m in _script(w, out.job.job_id) for m in STEWARD_MARKS)   # the script with no steward
    # said plainly, once: what it is for, where that is described, what works without it, the link, and how to give it
    # later
    notice = out.notice or ""
    assert notice.count(config.EXCHANGE_CONSENT_LATER) == 1, notice
    for words in ("Academy exchange", "job stewards report through it", "docs/user/login.md",
                  "submit_job work without it", "complete_login(code, stewards=True)", "authenticate(stewards=True)"):
        assert words in notice, words
    url = _url_in(notice)
    assert _scopes_of(url) == {"openid", _x()[1]}                 # the consent's own login: never the login's scopes
    assert w.app.exchange_flow.waits_for_code()
    # the next job: no steward still, and the ask is not repeated
    again = await _submit(w.app, command="sleep 60")
    assert again.phase == "queued" and _box(w, again.job.job_id)["why_none"] == "no_exchange_consent"
    assert config.EXCHANGE_CONSENT_LATER not in (again.notice or "") and "Academy exchange" not in (again.notice or "")
    assert w.app.exchange_flow._gen == 1                           # armed once, never again
    assert LoginFlow().login_required() is False                   # hpc-bridge's own login: untouched throughout


# ---- 3. a consent given later turns stewards on, with no restart ---------------------------------------------------

async def test_a_consent_given_later_turns_stewards_on_without_a_restart(tmp_path, monkeypatch, store, refresh):
    from hpc_bridge import login_flow_manager

    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    first = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert _box(w, first.job.job_id)["why_none"] == "no_exchange_consent"
    pasted: list[tuple[str, bool]] = []

    def stored(client, code, *, exchange=False):   # the code's tokens, as Globus gives them for the consent's scopes
        pasted.append((code, exchange))
        store.hold(core=False, exchange=True)

    monkeypatch.setattr(login_flow_manager, "store_paste_tokens", stored)
    done = await login_gate._complete_login(w.app, "made-up-one-time-code")   # the ask's own link, pasted back
    assert done.phase == "logged_in" and "Academy exchange" in (done.notice or "") and "no restart" in done.notice
    assert pasted == [("made-up-one-time-code", True)]
    second = await _submit(w.app, command="sleep 60")                # the same server: no restart
    assert _box(w, second.job.job_id)["mailbox"] is not None, second.notice
    assert "--role steward" in _script(w, second.job.job_id)
    # (a held consent is checked by a refresh before it is called held: tests/test_optional_exchange_consent_r1.py)


async def test_authenticate_with_stewards_asks_the_consent_alone_and_a_decline_changes_nothing_else(
        tmp_path, monkeypatch, store, refresh):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    asked = await login_gate._authenticate(w.app, stewards=True)
    assert asked.phase == "needs_login" and asked.login_mode == "paste", asked
    assert _x()[1] in _scopes_of(asked.login_url) and "submit_job work without it" in asked.notice
    assert "complete_login(code, stewards=True)" in asked.notice and "Globus password" in asked.notice
    # asked by the agent: a placement asks no more, and the job still submits
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert out.phase == "queued" and _box(w, out.job.job_id)["why_none"] == "no_exchange_consent"
    assert "Academy exchange" not in (out.notice or "")
    # declined (Globus answers the flow with an error: the real path is tests/test_optional_exchange_consent_r1.py):
    # said, and nothing else changes
    start = login.LoginStart(login_url="https://auth.globus.org/v2/oauth2/authorize?made=up", mode="browser",
                             expires_at=0.0)

    async def declined(flow, mode=None, *, rearm=True):
        assert rearm is False and flow is w.app.exchange_flow     # never the login's own flow, never re-armed
        flow.declined, flow.error = True, "declined in the browser (Globus answered 'access_denied')"
        return start, "failed"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", declined)
    got = await login_gate._authenticate(w.app, stewards=True)
    assert (got.phase, got.consent, got.consent_stands) == ("failed", "declined", False), got
    assert "job stewards stay off" in got.notice and "login commands and submit_job work" in got.notice
    assert LoginFlow().login_required() is False and not _consented()


# ---- 4. both consents held: no prompt -----------------------------------------------------------------------------

async def test_a_user_who_gave_both_consents_sees_no_prompt(tmp_path, monkeypatch, store, refresh):
    """Green on main as well (one login asked both then): pinned so the split never asks such a user anything."""
    store.hold(core=True, exchange=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    assert LoginFlow().login_required() is False and _consented()
    assert await login_gate._login_for(w.app) is None
    out = await _submit(w.app, command="sleep 60")
    assert _box(w, out.job.job_id)["mailbox"] is not None and "--role steward" in _script(w, out.job.job_id)
    assert w.app.exchange_flow.status() == "idle" and "Academy exchange" not in (out.notice or "")
    assert (await login_gate._authenticate(w.app)).phase == "logged_in"


# ---- 5. stewards off: a job asks nothing, and a facility endpoint has no use for the consent ------------------------

async def test_with_stewards_off_a_job_never_asks_for_the_exchange(tmp_path, monkeypatch, store):
    from hpc_bridge.login_flow_manager import paste_flow_url

    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "0")
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=False)
    out = await _submit(w.app, command="sleep 60")
    assert out.phase == "queued" and _box(w, out.job.job_id) is None
    assert w.app.exchange_flow.status() == "idle" and not w.app.exchange_note
    rs, scope = _x()
    assert rs not in login.required_scopes() and scope not in _scopes_of(paste_flow_url()[0])


async def test_with_stewards_off_the_consent_can_still_be_given_where_compute_needs_it(tmp_path, monkeypatch, store,
                                                                                       refresh):
    """An endpoint hpc-bridge set up: its blocks take their commands through the exchange. On a facility's own endpoint
    only stewards would use it, so with them off nothing is asked."""
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=False)
    asked = await login_gate._authenticate(w.app, stewards=True)
    assert (asked.phase, asked.consent) == ("needs_login", "asked") and _x()[1] in _scopes_of(asked.login_url), asked
    assert "compute blocks and campaigns" in asked.notice and "optional" not in asked.notice, asked.notice
    w.app.exchange_flow = _consent_flow()
    w.app.facility.supported_shapes = ("compute",)
    got = await login_gate._authenticate(w.app, stewards=True)
    assert got.phase == "failed" and got.notice == login_gate.CONSENT_STEWARDS_OFF and got.login_url is None
    assert w.app.exchange_flow.status() == "idle"


async def test_the_consent_is_said_to_be_for_compute_only_where_compute_uses_the_exchange(tmp_path, monkeypatch, store):
    """Not on an endpoint the user runs (HPC_BRIDGE_ENDPOINT_ID, its facility names no scheduler): Globus Compute
    starts its blocks, and only stewards use the exchange. With nothing connected yet, it is said as it is for a
    facility reached over SSH."""
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    fac = w.app.facility
    assert login_gate._consent_why(w.app) == config.COMPUTE_CONSENT_WHY
    fac.profile.scheduler = None
    asked = await login_gate._authenticate(w.app, stewards=True)
    assert asked.consent == "asked" and "compute block" not in asked.notice, asked.notice
    assert login_gate._consent_why(w.app) == config.EXCHANGE_CONSENT_WHY
    assert login_gate._with_it(w.app) == login_gate.CONSENT_ON and login_gate._without_it(w.app) == login_gate.STAY_OFF
    fac.implicit = True
    assert login_gate._consent_why(w.app) == config.COMPUTE_CONSENT_WHY


# ---- 6. a compute block, or a campaign, cannot go on without it: asked with a link that is good now ------------------

def _block(app, **kw):
    return bring_up._ensure_endpoint_up(app, **kw)


def _campaign(app, **kw):
    return core._open_campaign(app, pool={"partition": "main", "cores": 4, "walltime": "01:00:00",
                                          "task_walltime_s": 60, "max_blocks": 1},
                               **kw)


def _stands(out) -> str:
    return out.phase if isinstance(out, CampaignResult) else out.status


@pytest.fixture
def pasted(monkeypatch, store):
    """The code a user pastes back is taken by Globus, which stores the consent."""
    def stored(client, code, *, exchange=False):
        store.hold(core=False, exchange=exchange)

    monkeypatch.setattr(login_flow_manager, "store_paste_tokens", stored)


@pytest.mark.parametrize("ask", [_block, _campaign])
@pytest.mark.parametrize("on", [True, False], ids=["stewards-on", "stewards-off"])
async def test_compute_asks_the_consent_and_goes_on_once_it_is_given(tmp_path, monkeypatch, store, refresh, pasted,
                                                                     no_identity_lookup, on, ask):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=on)
    first, again = await ask(w.app), await ask(w.app, confirm_spend=True)
    for out in (first, again):
        assert _stands(out) in ("down", "refused"), out
        for words in ("Academy exchange", "complete_login(code, stewards=True), then make this call again",
                      "Nothing was submitted, and nothing bills"):
            assert words in out.notice, (words, out.notice)
        assert "hpc-bridge login" not in out.notice and "optional" not in out.notice, out.notice
    assert _scopes_of(_url_in(first.notice)) == {"openid", _x()[1]}
    assert _url_in(first.notice) == _url_in(again.notice)          # one page, however often the call is made
    assert not w.sched.jobs()
    done = await login_gate._complete_login(w.app, "made-up-one-time-code", stewards=True)
    assert (done.consent, "compute blocks and campaigns can start" in done.notice) == ("given", True), done
    assert ("stewards are on" in done.notice) is on, done
    assert _stands(await ask(w.app)) == "needs_confirmation"


@pytest.mark.parametrize("ask", [_block, _campaign])
async def test_a_consent_given_while_the_call_waits_lets_that_call_go_on(tmp_path, monkeypatch, store, refresh,
                                                                        no_identity_lookup, ask):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=False)
    start = login.LoginStart(login_url="https://auth.globus.org/v2/oauth2/authorize?made=up", mode="browser",
                             expires_at=0.0)

    async def given(flow, mode=None, *, rearm=True):
        assert flow is w.app.exchange_flow
        store.hold(core=False, exchange=True)
        return start, "done"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", given)
    out = await ask(w.app)
    assert _stands(out) == "needs_confirmation", out
    assert out.notice.startswith("Consent for the Academy exchange given as someone@example.org"), out.notice


async def test_a_declined_consent_starts_no_block_and_the_next_call_asks_again(tmp_path, monkeypatch, store, refresh):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=False)
    ends = ["declined", "failed"]

    async def ended(flow, mode=None, *, rearm=True):
        how = ends.pop(0)
        flow.declined, flow.error = how == "declined", "no browser could be opened" if how == "failed" else "declined"
        flow.oauth_error = "access_denied" if how == "declined" else None
        return login.LoginStart(login_url="", mode="browser", expires_at=0.0), "failed"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", ended)
    out = await _block(w.app, confirm_spend=True)
    assert out.status == "down" and "without a consent" in out.notice and "asks again" in out.notice, out
    assert "access_denied" in out.notice and "oauth_error" not in out.notice, out   # (this answer has no such field)
    out = await _block(w.app, confirm_spend=True)   # no browser here: the link to open anywhere, and a code to paste
    assert out.status == "down" and _x()[1] in _scopes_of(_url_in(out.notice)), out
    assert "one-time authorization CODE" in out.notice and not w.sched.jobs(), out


async def test_hpc_bridges_own_login_comes_before_the_consent(tmp_path, monkeypatch, store, refresh):
    w = _world_with_login(tmp_path, monkeypatch, on=False)
    out = await _block(w.app)
    assert out.status == "down" and "A Globus login is needed" in out.notice, out
    assert _x()[1] not in _scopes_of(_url_in(out.notice)) and w.app.exchange_flow.status() == "idle", out


# ---- the reads and the rotation never ask -----------------------------------------------------------------------

async def test_a_read_with_no_consent_says_why_and_never_asks(tmp_path, monkeypatch, store):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    led = ledger_session.ledger_of(w.app)
    led.add_steward_box("job", "job-0123456789ac", mailbox=str(uuid.uuid4()), why_none=None, now=time.time(),
                        exchange=exchange.DEFAULT_URL)
    assert await stewards.read(w.app, "job", "job-0123456789ac") is False
    said = led.steward_box("job", "job-0123456789ac")["read_error"]
    assert said == "not read: no exchange token here (no_exchange_consent)", said
    assert await stewards.rotate(w.app) in ("none", "down", "no_exchange_consent")
    assert w.app.exchange_flow.status() == "idle" and not w.app.exchange_asked and not w.app.exchange_note
