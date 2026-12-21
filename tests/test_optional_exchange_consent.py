"""The stewards' exchange consent is OPTIONAL (vault `Planned/Stewards.md` §8, B — the maintainer's call, 2026-12-17).

hpc-bridge's own Globus login asks only what hpc-bridge itself needs (Globus Compute and Auth). The Academy exchange's
consent is a second, separate login against the same app and store (login.LoginFlow(exchange=True)), asked once per
server by the first steward placement that finds no exchange token, and never waited for. Declining it — or never
answering — means "hpc-bridge works, without stewards", never "no login": the record says `no_exchange_consent`, the
agent is told once, in one plain line, how to turn stewards on later (authenticate(stewards=True)), and a consent given
later is read by the next placement, with no restart.

Every Globus store here is an in-memory one holding made-up token data, read by the REAL Globus app the product builds
(login._default_app_factory), so "which login is complete" is the SDK's own verdict. Nothing reaches a network: every
flow is in paste mode (a link built locally, never a browser), and an HTTP request fails the test.
"""
from __future__ import annotations

import time
import urllib.parse
import uuid

import pytest

from hpc_bridge import batch, config, exchange, login, login_gate, stewards
from hpc_bridge.context import AppCtx
from hpc_bridge.credentials import _required_scopes
from hpc_bridge.login import LoginFlow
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

@pytest.mark.slow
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
    # said plainly, once: optional, the pointer to what stewards send, the link, and how to turn them on later
    notice = out.notice or ""
    assert notice.count(config.EXCHANGE_CONSENT_LATER) == 1, notice
    for words in ("Academy exchange", "optional", "docs/user/stewards.md", "Declining or ignoring it changes nothing",
                  "complete_login(code, stewards=True)", "authenticate(stewards=True)"):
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

@pytest.mark.slow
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


@pytest.mark.slow
async def test_authenticate_with_stewards_asks_the_consent_alone_and_a_decline_changes_nothing_else(
        tmp_path, monkeypatch, store, refresh):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    asked = await login_gate._authenticate(w.app, stewards=True)
    assert asked.phase == "needs_login" and asked.login_mode == "paste", asked
    assert _x()[1] in _scopes_of(asked.login_url) and "optional" in asked.notice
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
    assert got.phase == "failed" and got.notice == login_gate.CONSENT_DECLINED, got
    assert "stay off" in got.notice and "everything else works" in got.notice
    assert LoginFlow().login_required() is False and not _consented()


# ---- 4. both consents held: no prompt -----------------------------------------------------------------------------

@pytest.mark.slow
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


# ---- 5. stewards off: the exchange is never asked -----------------------------------------------------------------

@pytest.mark.slow
async def test_with_stewards_off_the_exchange_is_never_asked(tmp_path, monkeypatch, store):
    from hpc_bridge.login_flow_manager import paste_flow_url

    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "0")
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=False)
    out = await _submit(w.app, command="sleep 60")
    assert out.phase == "queued" and _box(w, out.job.job_id) is None
    assert w.app.exchange_flow.status() == "idle" and not w.app.exchange_note
    got = await login_gate._authenticate(w.app, stewards=True)
    assert got.phase == "failed" and got.notice == login_gate.CONSENT_STEWARDS_OFF and got.login_url is None
    assert w.app.exchange_flow.status() == "idle"
    rs, scope = _x()
    assert rs not in login.required_scopes() and scope not in _scopes_of(paste_flow_url()[0])


# ---- the reads and the rotation never ask -----------------------------------------------------------------------

async def test_a_read_with_no_consent_says_why_and_never_asks(tmp_path, monkeypatch, store):
    store.hold(core=True)
    w = _world_with_login(tmp_path, monkeypatch, on=True)
    led = batch.ledger_of(w.app)
    led.add_steward_box("job", "job-0123456789ac", mailbox=str(uuid.uuid4()), why_none=None, now=time.time(),
                        exchange=exchange.DEFAULT_URL)
    assert await stewards.read(w.app, "job", "job-0123456789ac") is False
    said = led.steward_box("job", "job-0123456789ac")["read_error"]
    assert said == "not read: no exchange token here (no_exchange_consent)", said
    assert await stewards.rotate(w.app) in ("none", "down", "no_exchange_consent")
    assert w.app.exchange_flow.status() == "idle" and not w.app.exchange_asked and not w.app.exchange_note
