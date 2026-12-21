"""Train C (2026-12-17): what the stewards consent's answers say.

The maintainer's real login check of #399: authenticate() said signed in; authenticate(stewards=True, force=True),
   then Deny on Globus's page, answered with the headline "Globus login failed" and the words "job stewards stay off
   in this server"; authenticate(stewards=True) then said the consent is held and works, stewards on, with no page.
   The declined re-ask had rightly left the earlier consent in place, but the words were wrong twice:
   - a consent outcome never says the Globus LOGIN failed: it has its own headline (`LoginStatus.consent`);
   - after a declined, lapsed or failed ask, the answer says what stands: a working consent still stored ⇒ stewards
     stay on (`consent_stands`); none ⇒ stewards stay off, the login unaffected.
   The behaviour matches the words: a declined re-ask never turns stewards off while a working consent is stored.
   Any OAuth error redirect without a code reads as a decline, so the words do not claim it was one: Globus's own
   error code is kept in the structured answer (`oauth_error`), never the headline.

Nothing reaches a network or a browser: #399's own fakes (a fake Globus Auth behind the SDK, a fake browser calling the
real loopback listener). Made-up ids and tokens only.
"""
from __future__ import annotations

import threading
import time
import urllib.parse
import urllib.request

import pytest

from hpc_bridge import display, login_gate
from hpc_bridge.login import LoginFlow
from hpc_bridge.models import LoginStatus
from tests.test_optional_exchange_consent_r1 import (
    CAP,
    IDENT,
    FakeBrowser,
    _hosted_exchange,
    _world_with_login,
    auth,
    browser,
    stores,
)
from tests.test_stewards import _box, _script, _submit

_FIXTURES = (_hosted_exchange, auth, browser, stores)   # #399's pytest fixtures, used by name as test parameters below

AUTH_CALL = display.Call(tool="authenticate")


def _head(out: LoginStatus) -> str:
    return display.headline(out, AUTH_CALL)


class ErrorBrowser(FakeBrowser):
    """FakeBrowser, but Globus redirects back with an OAuth error that is not a decline (`error:<code>`)."""

    def __call__(self, url: str) -> None:
        if not (self.answers and self.answers[0].startswith("error:")):
            return super().__call__(url)
        self.urls.append(url)
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        back = {"state": q["state"][0], "error": self.answers.pop(0)[len("error:"):]}
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        threading.Thread(target=lambda: opener.open(f"{q['redirect_uri'][0]}?{urllib.parse.urlencode(back)}",
                                                    timeout=10).read(), daemon=True).start()
        return None


@pytest.fixture
def errbrowser(monkeypatch, auth):
    from globus_sdk.login_flows.local_server_login_flow_manager import local_server_login_flow_manager as lsm

    from hpc_bridge import login

    fake = ErrorBrowser(auth)
    monkeypatch.setattr(lsm, "_open_webbrowser", fake)
    monkeypatch.setattr(login, "_browser_available", lambda: True)
    return fake


# ---- 1. a declined re-ask with a working consent stored: stewards stay on, and the words say so ----------------------

@pytest.mark.slow
async def test_a_declined_forced_re_ask_keeps_the_earlier_consent_and_says_stewards_stay_on(
        tmp_path, monkeypatch, stores, auth, browser):
    """The maintainer's steps. Red on the train's head before this commit: the headline said "Globus login failed"
    and the notice "job stewards stay off in this server", though the earlier consent was stored and worked."""
    stores.hold(stores.core, stores.core_scopes)
    stores.hold(stores.consent, stores.consent_scopes)
    w = _world_with_login(tmp_path, monkeypatch, consent=LoginFlow(exchange=True))
    browser.answers = ["decline"]
    out = await login_gate._authenticate(w.app, stewards=True, force=True)
    assert (out.consent, out.consent_stands, out.oauth_error) == ("declined", True, "access_denied"), out
    head = _head(out)
    assert "Globus login failed" not in head and head.startswith("stewards consent: declined"), head
    assert "stewards on" in head, head
    notice = out.notice or ""
    assert "earlier consent still stands, so stewards stay on" in notice, notice
    assert "stay off" not in notice and "access_denied" not in head
    # the behaviour matches: no per-server "declined" suppresses placements while a working consent is stored
    job = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert _box(w, job.job.job_id)["mailbox"] is not None and "--role steward" in _script(w, job.job.job_id)
    held = await login_gate._authenticate(w.app, stewards=True)
    assert (held.consent, held.notice) == ("held", login_gate.CONSENT_HELD), held
    assert _head(held) == "stewards consent: held"


@pytest.mark.slow
async def test_a_declined_first_ask_says_stewards_stay_off_and_the_login_is_unaffected(
        tmp_path, monkeypatch, stores, auth, browser):
    stores.hold(stores.core, stores.core_scopes)
    w = _world_with_login(tmp_path, monkeypatch, consent=LoginFlow(exchange=True))
    browser.answers = ["decline"]
    out = await login_gate._authenticate(w.app, stewards=True)
    assert (out.phase, out.consent, out.consent_stands, out.oauth_error) == ("failed", "declined", False,
                                                                           "access_denied"), out
    assert _head(out) == "stewards consent: declined — stewards off", _head(out)
    notice = out.notice or ""
    assert notice == login_gate.CONSENT_DECLINED
    assert "job stewards stay off" in notice and "Globus login is unaffected" in notice, notice
    assert "authenticate(stewards=True) asks again" in notice
    job = await _submit(w.app, command="sleep 60", envelope=CAP)
    assert _box(w, job.job.job_id)["why_none"] == "no_exchange_consent"


async def test_an_oauth_error_that_is_not_a_decline_is_kept_in_the_structured_answer(
        tmp_path, monkeypatch, stores, auth, errbrowser):
    """Any error redirect without a code reads as a decline; the words never claim more, and Globus's own code is in
    the structured answer, so a server error is told from a Deny."""
    stores.hold(stores.core, stores.core_scopes)
    w = _world_with_login(tmp_path, monkeypatch, consent=LoginFlow(exchange=True))
    errbrowser.answers = ["error:server_error"]
    out = await login_gate._authenticate(w.app, stewards=True)
    assert (out.consent, out.oauth_error, out.consent_stands) == ("declined", "server_error", False), out
    assert "server_error" not in _head(out)
    assert "without a consent" in (out.notice or "") and "oauth_error" in (out.notice or "")
    assert "was declined in the browser" not in (out.notice or "")


async def test_a_lapsed_re_ask_with_a_working_consent_stored_says_it_stands(
        tmp_path, monkeypatch, stores, auth, browser):
    stores.hold(stores.core, stores.core_scopes)
    stores.hold(stores.consent, stores.consent_scopes)
    monkeypatch.setattr(login_gate, "_start_login_and_wait", _armed_then("expired"))
    w = _world_with_login(tmp_path, monkeypatch, consent=LoginFlow(exchange=True))
    out = await login_gate._authenticate(w.app, stewards=True, force=True)
    assert (out.consent, out.consent_stands) == ("lapsed", True), out
    assert _head(out) == "stewards consent: link lapsed — earlier consent stands, stewards on"
    assert "stay off" not in (out.notice or "") and "still stands" in (out.notice or "")


def _armed_then(status: str):
    async def fake(flow, mode=None, *, rearm=True):
        from hpc_bridge.login import LoginStart

        return LoginStart(login_url="https://auth.globus.org/v2/oauth2/authorize?x=1", mode="browser",
                          expires_at=time.monotonic()), status
    return fake


async def test_a_consent_given_reads_as_given_never_as_a_login(tmp_path, monkeypatch, stores, auth):
    from tests.test_optional_exchange_consent_r1 import _url_in

    stores.hold(stores.core, stores.core_scopes)
    w = _world_with_login(tmp_path, monkeypatch)
    asked = await login_gate._authenticate(w.app, stewards=True)
    assert asked.phase == "needs_login" and asked.consent == "asked", asked
    assert _head(asked) == "stewards consent: open the link it gives"
    auth.approve(_url_in(asked.notice or ""), "made-up-paste-code-9", identity=IDENT)
    done = await login_gate._complete_login(w.app, "made-up-paste-code-9", stewards=True)
    assert (done.phase, done.consent, done.consent_stands) == ("logged_in", "given", True), done
    assert _head(done) == "stewards consent: given"


def test_the_login_s_own_headlines_are_unchanged_and_its_answers_carry_no_new_field():
    assert _head(LoginStatus(phase="failed")) == "Globus login failed"
    assert _head(LoginStatus(phase="logged_in")) == "Globus login: signed in"
    dumped = LoginStatus(phase="logged_in", notice="x").model_dump()
    assert not {"consent", "consent_stands", "oauth_error"} & set(dumped), dumped
    assert tuple(dumped)[:4] == ("summary", "phase", "login_url", "login_mode")   # leads as it did
    assert set(LoginStatus(phase="failed", consent="declined", consent_stands=False,
                           oauth_error="access_denied").model_dump()) >= {"consent", "consent_stands", "oauth_error"}
