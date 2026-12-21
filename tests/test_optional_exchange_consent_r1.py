"""Review round 1 of #399 (the optional exchange consent): what the round found, red on the PR's first head.

1. A consent Globus refuses to renew (revoked at app.globus.org, or expired unused) read as held: no placement asked
   it again, authenticate(stewards=True) — even with force=True — said "held", and stewards stayed off for good.
2. A consent code pasted after its ~10-minute link lapsed (the ask is never waited for, so the common case) reached
   hpc-bridge's own login flow and got its remedy; with both links waiting, a consent code went to the login's flow.
3. A decline in the browser marked the browser failed, so every later ask went to paste mode.
4. "Work placed from now on gets a steward" promised more than a consent allows.
And the design point: the consent's login asked hpc-bridge's own scopes again, so it re-issued the login's tokens. It
is now a login of its own — `openid` and the exchange's scope, into a namespace of its own — as the login's identity.

Nothing reaches a network or a browser. A fake Globus Auth answers the SDK's own HTTP calls (requests.Session.send):
the code exchange (with PKCE), a refresh (refused for a revoked token), the OpenID configuration and its key, so the
id_token the SDK decodes is signed and checked for real. A fake browser stands in for webbrowser: it reads the authorize
URL the SDK built and calls the REAL loopback listener with a code, or with Globus's error (a decline). Made-up ids and
tokens only.
"""
from __future__ import annotations

import base64
import hashlib
import json
import threading
import time
import urllib.parse
import urllib.request
import uuid

import pytest

from hpc_bridge import config, login, login_gate
from hpc_bridge.credentials import _required_scopes
from hpc_bridge.login import LoginFlow
from tests.test_stewards import _box, _script, _submit, _world

IDENT = "00000000-0000-4000-8000-0000000000a1"   # the login's Globus identity (made up)
OTHER = "00000000-0000-4000-8000-0000000000b2"   # another identity (made up)
CAP = {"cap": 40}
AUTH = "https://auth.globus.org"


def _x() -> tuple[str, str]:
    from hpc_bridge.exchange import exchange_scope

    got = exchange_scope()
    assert got is not None
    return got


def _rs_of(scope: str) -> str:
    if scope == "openid" or scope.startswith("urn:globus:auth:scope:auth.globus.org:"):
        return "auth.globus.org"
    for rs, scopes in _required_scopes().items():
        if scope in scopes:
            return rs
    assert scope == _x()[1], scope
    return _x()[0]


# ---- a fake Globus Auth, answering the SDK's own HTTP calls ----------------------------------------------------------

class FakeAuth:
    """Globus Auth as the SDK reaches it: `approve(url, code, identity)` stands for the user approving the authorize
    URL's page (its scopes and PKCE challenge are kept for the code); the token endpoint exchanges such a code (the
    verifier must match: a code is refused with another flow's), and refreshes a refresh token it issued or was told
    of (`known`) — unless it was revoked (`revoke`)."""

    def __init__(self) -> None:
        from cryptography.hazmat.primitives.asymmetric import rsa
        from jwt.algorithms import RSAAlgorithm

        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.jwk = json.loads(RSAAlgorithm.to_jwk(self.key.public_key()))
        self.codes: dict[str, tuple[list[str], str, str]] = {}
        self.refresh: dict[str, tuple[str, str]] = {}   # refresh token -> (resource server, scope)
        self.revoked: set[str] = set()
        self.posts: list[dict] = []
        self.n = 0

    def known(self, rt: str, rs: str, scope: str) -> None:
        self.refresh[rt] = (rs, scope)

    def revoke(self, rt: str) -> None:
        self.revoked.add(rt)

    def approve(self, url: str, code: str, identity: str = IDENT) -> None:
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        self.codes[code] = (q["scope"][0].split(), q["code_challenge"][0], identity)

    def _id_token(self, identity: str) -> str:
        import jwt
        from globus_compute_sdk.sdk.auth.globus_app import DEFAULT_CLIENT_ID

        now = int(time.time())
        return jwt.encode({"sub": identity, "aud": DEFAULT_CLIENT_ID, "iss": AUTH, "iat": now, "exp": now + 3600},
                          self.key, algorithm="RS512")

    def _token(self, rs: str, scope: str) -> dict:
        self.n += 1
        rt = f"rt-made-up-{self.n}"
        self.refresh[rt] = (rs, scope)
        return {"access_token": f"at-made-up-{self.n}", "refresh_token": rt, "resource_server": rs, "scope": scope,
                "expires_in": 172800, "token_type": "Bearer"}

    def answer(self, req) -> tuple[int, dict]:
        url = req.url.split("?")[0].rstrip("/")
        if req.method == "GET" and url == f"{AUTH}/.well-known/openid-configuration":
            return 200, {"issuer": AUTH, "jwks_uri": f"{AUTH}/jwk.json",
                         "id_token_signing_alg_values_supported": ["RS512"]}
        if req.method == "GET" and url == f"{AUTH}/jwk.json":
            return 200, {"keys": [self.jwk]}
        assert req.method == "POST" and url == f"{AUTH}/v2/oauth2/token", (req.method, req.url)
        body = req.body.decode() if isinstance(req.body, bytes) else str(req.body)
        form = {k: v[0] for k, v in urllib.parse.parse_qs(body).items()}
        self.posts.append(form)
        if form.get("grant_type") == "refresh_token":
            rt = form["refresh_token"]
            if rt in self.revoked or rt not in self.refresh:
                return 400, {"error": "invalid_grant"}
            rs, scope = self.refresh[rt]
            self.n += 1
            return 200, {"access_token": f"at-made-up-{self.n}", "refresh_token": rt, "resource_server": rs,
                         "scope": scope, "expires_in": 172800, "token_type": "Bearer", "other_tokens": []}
        scopes, challenge, identity = self.codes.pop(form["code"], ([], "", ""))
        made = base64.urlsafe_b64encode(hashlib.sha256(form.get("code_verifier", "").encode()).digest())
        if not scopes or made.decode().rstrip("=") != challenge:
            return 400, {"error": "invalid_grant"}
        by_rs: dict[str, list[str]] = {}
        for s in scopes:
            by_rs.setdefault(_rs_of(s), []).append(s)
        tokens = [self._token(rs, " ".join(ss)) for rs, ss in by_rs.items()]
        top = next((t for t in tokens if t["resource_server"] == "auth.globus.org"), tokens[0])
        out = {**top, "other_tokens": [t for t in tokens if t is not top]}
        if "openid" in scopes:
            out["id_token"] = self._id_token(identity)
        return 200, out


@pytest.fixture
def auth(monkeypatch):
    import requests

    fake = FakeAuth()

    def send(self, req, **_kw):
        status, data = fake.answer(req)
        r = requests.Response()
        r.status_code, r._content, r.url, r.request = status, json.dumps(data).encode(), req.url, req
        r.headers["Content-Type"] = "application/json"
        return r

    monkeypatch.setattr(requests.Session, "send", send)
    return fake


# ---- the stores, the flows, the browser -----------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _hosted_exchange(monkeypatch):
    for k in ("HPC_BRIDGE_EXCHANGE_URL", "HPC_BRIDGE_EXCHANGE_SCOPE", "HPC_BRIDGE_STEWARD_TEST_TOKEN_S", "SSH_TTY",
              "SSH_CONNECTION"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("HPC_BRIDGE_LOGIN_WAIT_S", "20")
    monkeypatch.setattr(login_gate, "globus_identity_label", lambda: "someone@example.org")

    def no_real_browser(*_a, **_k):
        pytest.fail("a real browser was asked for")

    import webbrowser

    monkeypatch.setattr(webbrowser, "open", no_real_browser)


@pytest.fixture
def stores(monkeypatch, auth):
    """The Compute SDK's store (the login's namespace) and the consent's own namespace, both in memory. `hold(…)`
    stores made-up token data as a login of those scopes would, each refresh token known to the fake Globus Auth."""
    from globus_compute_sdk.sdk.auth import token_storage as gc_storage
    from globus_sdk.token_storage import MemoryTokenStorage, TokenStorageData

    core, consent = MemoryTokenStorage(), MemoryTokenStorage()
    monkeypatch.setattr(gc_storage, "get_token_storage", lambda: core)
    monkeypatch.setattr(login, "_exchange_namespace", lambda _core: consent, raising=False)

    def hold(where, scopes: dict[str, list[str]], *, identity: str = IDENT, expired: bool = False) -> dict[str, str]:
        rts = {}
        data = {}
        for rs, ss in scopes.items():
            rt = f"rt-held-{uuid.uuid4().hex[:8]}"
            auth.known(rt, rs, " ".join(ss))
            rts[rs] = rt
            data[rs] = TokenStorageData(resource_server=rs, identity_id=identity, scope=" ".join(ss),
                                        access_token=f"at-held-{rs[:8]}", refresh_token=rt, token_type="Bearer",
                                        expires_at_seconds=int(time.time()) + (-60 if expired else 3600))
        where.store_token_data_by_resource_server(data)
        return rts

    core_scopes = {rs: list(ss) for rs, ss in _required_scopes().items()}
    rs, scope = _x()
    ns = type("Stores", (), {})()
    ns.core, ns.consent, ns.hold = core, consent, hold
    ns.core_scopes, ns.consent_scopes = core_scopes, {"auth.globus.org": ["openid"], rs: [scope]}
    ns.legacy_scopes = {**core_scopes, rs: [scope]}   # 0.1.36: one login asked both, into the login's namespace
    return ns


def _snapshot(st) -> dict[str, tuple[str, str | None]]:
    return {rs: (td.access_token, td.refresh_token) for rs, td in st.get_token_data_by_resource_server().items()}


def _paste_flow(**kw) -> LoginFlow:
    flow = LoginFlow(mode_override="paste", **kw)
    flow.exchange = True
    return flow


def _world_with_login(tmp_path, monkeypatch, *, consent: LoginFlow | None = None):
    from hpc_bridge import stewards

    w = _world(tmp_path, on=True)
    monkeypatch.setattr(stewards, "_now", w.clock)
    w.app.login_flow = LoginFlow(mode_override="paste")
    w.app.exchange_flow = consent or _paste_flow()
    return w


def _url_in(notice: str) -> str:
    return next(t for t in notice.split() if t.startswith(f"{AUTH}/v2/oauth2/authorize")).rstrip(".,;")


def _scopes_of(url: str) -> set[str]:
    return set(urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["scope"][0].split())


class FakeBrowser:
    """webbrowser, as the SDK's loopback flow opens it: reads the authorize URL it is given and calls the REAL loopback
    listener back — with a code the fake Globus Auth will exchange (`approve`), or with Globus's error (`decline`)."""

    def __init__(self, auth: FakeAuth) -> None:
        self.auth, self.answers, self.urls = auth, [], []

    def __call__(self, url: str) -> None:
        self.urls.append(url)
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        back = {"state": q["state"][0]}
        how = self.answers.pop(0)
        if how == "decline":
            back.update(error="access_denied", error_description="The user declined")
        else:
            code = f"made-up-code-{len(self.urls)}"
            self.auth.approve(url, code, identity=how)
            back["code"] = code
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        threading.Thread(target=lambda: opener.open(f"{q['redirect_uri'][0]}?{urllib.parse.urlencode(back)}",
                                                    timeout=10).read(), daemon=True).start()


@pytest.fixture
def browser(monkeypatch, auth):
    from globus_sdk.login_flows.local_server_login_flow_manager import local_server_login_flow_manager as lsm

    fake = FakeBrowser(auth)
    monkeypatch.setattr(lsm, "_open_webbrowser", fake)
    monkeypatch.setattr(login, "_browser_available", lambda: True)
    return fake


# ---- 1. a consent Globus refuses to renew is asked again ------------------------------------------------------------

@pytest.mark.slow
async def test_a_consent_globus_refuses_to_renew_is_asked_again_once_and_the_new_one_turns_stewards_on(
        tmp_path, monkeypatch, stores, auth):
    """Red on the PR's first head: the dead consent read as held — the placement asked nothing and said nothing."""
    rts = stores.hold(stores.core, stores.legacy_scopes)   # a user of 0.1.36: one login gave both
    auth.revoke(rts[_x()[0]])                               # ...then revoked the client at app.globus.org
    before = _snapshot(stores.core)
    w = _world_with_login(tmp_path, monkeypatch)
    assert login.exchange_token() is None                   # the real refresh: refused
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert out.phase == "queued" and _box(w, out.job.job_id)["why_none"] == "no_exchange_consent"
    notice = out.notice or ""
    assert "no longer works" in notice and notice.count(config.EXCHANGE_CONSENT_LATER) == 1, notice
    url = _url_in(notice)
    again = await _submit(w.app, command="sleep 60")       # asked once: never again in this server
    assert "Academy exchange" not in (again.notice or "")
    asked = await login_gate._authenticate(w.app, stewards=True)   # never "held" for a dead one
    assert asked.phase == "needs_login" and "asked again" in asked.notice, asked
    auth.approve(url, "made-up-paste-code-1")
    done = await login_gate._complete_login(w.app, "made-up-paste-code-1", stewards=True)   # the real code exchange
    assert done.phase == "logged_in" and "where its facility and size allow" in done.notice, done
    third = await _submit(w.app, command="sleep 60")
    assert _box(w, third.job.job_id)["mailbox"] is not None and "--role steward" in _script(w, third.job.job_id)
    assert _snapshot(stores.core) == before                 # the login's tokens: never touched or re-issued


async def test_authenticate_stewards_checks_a_held_consent_and_force_asks_again(tmp_path, monkeypatch, stores, auth):
    """Red on the PR's first head: `force` was ignored with stewards=True, and "held" promised a steward to all work."""
    stores.hold(stores.core, stores.core_scopes)
    stores.hold(stores.consent, stores.consent_scopes)
    w = _world_with_login(tmp_path, monkeypatch)
    held = await login_gate._authenticate(w.app, stewards=True)
    assert held.phase == "logged_in" and held.notice == login_gate.CONSENT_HELD, held
    assert "where its facility and size allow" in held.notice and "gets a steward" not in held.notice
    assert [p["grant_type"] for p in auth.posts] == ["refresh_token", "refresh_token"]   # checked, not assumed
    forced = await login_gate._authenticate(w.app, stewards=True, force=True)
    assert forced.phase == "needs_login" and _x()[1] in _scopes_of(forced.login_url), forced


# ---- 2. a pasted code reaches its own flow, or is refused in words ---------------------------------------------------

@pytest.mark.slow
async def test_a_consent_code_after_its_link_lapsed_is_told_so_and_never_reaches_the_login(tmp_path, monkeypatch,
                                                                                           stores, auth):
    """Red on the PR's first head: the code went to the login's flow, whose remedy then said "logged in"."""
    stores.hold(stores.core, stores.core_scopes)
    w = _world_with_login(tmp_path, monkeypatch, consent=_paste_flow(ttl_s=0.05))
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert "Academy exchange" in (out.notice or "")
    time.sleep(0.1)                                         # the user comes back after the link lapsed
    got = await login_gate._complete_login(w.app, "made-up-paste-code-2")   # the code alone, as an agent may hand it
    assert got.phase == "failed" and "authenticate(stewards=True)" in got.notice, got.notice
    assert "call authenticate() for a fresh link" not in got.notice and got.notice == login_gate.CONSENT_LINK_GONE
    said = await login_gate._complete_login(w.app, "made-up-paste-code-2", stewards=True)
    assert said.notice == login_gate.CONSENT_LINK_GONE
    assert login_gate.CONSENT_COMPLETE in (out.notice or "")   # what the ask told the agent to call
    assert auth.posts == [] and w.app.login_flow.status() == "idle"   # nothing exchanged; the login's flow untouched


@pytest.mark.slow
async def test_with_both_links_waiting_a_code_is_never_guessed_and_a_consent_code_reaches_its_flow(
        tmp_path, monkeypatch, stores, auth):
    """Red on the PR's first head: a consent code went to the login's flow (its PKCE verifier: Globus refuses it)."""
    stores.hold(stores.core, stores.core_scopes)
    before = _snapshot(stores.core)
    w = _world_with_login(tmp_path, monkeypatch)
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    url = _url_in(out.notice or "")
    core = await login_gate._authenticate(w.app, force=True)   # hpc-bridge's own login asked again meanwhile
    assert core.phase == "needs_login" and w.app.login_flow.waits_for_code()
    auth.approve(url, "made-up-paste-code-3")
    unsaid = await login_gate._complete_login(w.app, "made-up-paste-code-3")
    assert auth.posts == [], "a code was exchanged with a guessed flow"
    assert unsaid.phase == "failed" and unsaid.notice == login_gate.BOTH_WAITING, unsaid
    said = await login_gate._complete_login(w.app, "made-up-paste-code-3", stewards=True)
    assert said.phase == "logged_in", said
    assert w.app.login_flow.waits_for_code() and _snapshot(stores.core) == before
    assert login.exchange_token() is not None


# ---- 3. a decline in the browser is not a browser failure ------------------------------------------------------------

@pytest.mark.slow
async def test_a_browser_decline_keeps_the_browser_and_the_next_ask_can_be_allowed(tmp_path, monkeypatch, stores,
                                                                                   auth, browser):
    """The real loopback listener and Globus app; only the browser is a fake. Red on the PR's first head: the decline
    marked the browser failed, so the user's change of mind went to paste mode."""
    stores.hold(stores.core, stores.core_scopes)
    before = _snapshot(stores.core)
    w = _world_with_login(tmp_path, monkeypatch, consent=LoginFlow(exchange=True))
    browser.answers = ["decline", IDENT]
    no = await login_gate._authenticate(w.app, stewards=True)
    flow = w.app.exchange_flow
    assert no.phase == "failed", no
    assert not flow._browser_failed, "a decline marked the browser failed: the next ask would go to paste mode"
    assert flow.declined and "access_denied" in (flow.error or "") and no.notice == login_gate.CONSENT_DECLINED, no
    yes = await login_gate._authenticate(w.app, stewards=True)   # the user changes their mind: the browser again
    assert yes.phase == "logged_in" and "where its facility and size allow" in yes.notice, yes
    assert len(browser.urls) == 2 and login.exchange_token() is not None
    for url in browser.urls:   # its own login: openid and the exchange's scope alone, as the login's identity
        assert _scopes_of(url) == {"openid", _x()[1]}, url
        assert urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["session_required_identities"] == [IDENT]
    assert _snapshot(stores.core) == before


# ---- the consent's own login: its scopes, its store, its identity ----------------------------------------------------

@pytest.mark.slow
async def test_the_consent_is_a_login_of_its_own_that_never_reissues_the_logins_tokens(tmp_path, monkeypatch, stores,
                                                                                         auth):
    """The design point of the round: the consent asks `openid` and the exchange's scope alone, as the login's identity,
    into its own namespace (the REAL paste path: store_paste_tokens, the id_token decoded and checked). Red on the PR's
    first head: it asked the login's scopes again, and its tokens replaced the login's."""
    stores.hold(stores.core, stores.core_scopes)
    before = _snapshot(stores.core)
    w = _world_with_login(tmp_path, monkeypatch)
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    url = _url_in(out.notice or "")
    assert _scopes_of(url) == {"openid", _x()[1]}
    assert urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["session_required_identities"] == [IDENT]
    auth.approve(url, "made-up-paste-code-4")
    done = await login_gate._complete_login(w.app, "made-up-paste-code-4")   # the one link waiting decides
    assert done.phase == "logged_in", done
    assert _snapshot(stores.core) == before
    assert set(stores.consent.get_token_data_by_resource_server()) == {"auth.globus.org", _x()[0]}
    assert stores.consent.get_token_data(_x()[0]).identity_id == IDENT


@pytest.mark.slow
async def test_a_consent_given_as_another_identity_is_never_used_nor_kept(tmp_path, monkeypatch, stores, auth):
    """Red on the PR's first head: the shared store refused it with the SDK's error, unexplained."""
    stores.hold(stores.core, stores.core_scopes)
    w = _world_with_login(tmp_path, monkeypatch)
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    auth.approve(_url_in(out.notice or ""), "made-up-paste-code-5", identity=OTHER)
    got = await login_gate._complete_login(w.app, "made-up-paste-code-5")   # the one link waiting decides
    assert got.phase == "failed" and got.notice == login_gate.CONSENT_OTHER_IDENTITY, got
    assert stores.consent.get_token_data_by_resource_server() == {} and login.exchange_token() is None


@pytest.mark.slow
async def test_a_consent_0136_stored_in_the_login_is_adopted_and_never_asked_again(tmp_path, monkeypatch, stores,
                                                                                   auth):
    """A user who gave both under 0.1.36 (one login, the login's namespace) keeps working with no prompt."""
    stores.hold(stores.core, stores.legacy_scopes)
    w = _world_with_login(tmp_path, monkeypatch)
    out = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert _box(w, out.job.job_id)["mailbox"] is not None and "Academy exchange" not in (out.notice or "")
    assert "--role steward" in _script(w, out.job.job_id)
    assert w.app.exchange_flow.status() == "idle" and not w.app.exchange_asked
    assert stores.consent.get_token_data(_x()[0]) is not None   # adopted into the consent's own namespace
