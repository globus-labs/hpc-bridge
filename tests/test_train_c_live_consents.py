"""Train C (2026-12-17), the maintainer's decision: a live sweep makes sure every consent it needs is CURRENT, not just
present. Before any sweep, `run.globus_state()` checks, each by a real refresh (never "a token is stored"):
hpc-bridge's own Globus login, and with stewards on the Academy exchange's consent (#399's `consent_state`, a forced
refresh of the consent's own tokens). Either missing or not current (a refresh refused: revoked, or expired unused)
⇒ the sweep refuses with the exact command, `python -m live.run --globus-login`, which asks again whichever is not
current, and only that one.

Fake flows only (hpc_bridge.login.LoginFlow replaced): never the real token store, never a browser. The sweep is the
`--stewards` runner of tests/test_live_stewards.py, every remote step a fake.
"""
from __future__ import annotations

import types
from typing import Any

import pytest

from live import run
from tests.test_live_stewards import cli

_FIXTURES = (cli,)   # the runner's CLI fixture, used by name as a test parameter below
REAL_STATE = run.globus_state   # before `cli` replaces it with "both current"


class Flow:
    """A LoginFlow as the sweep sees it. `held`: a token is stored; `refresh`: what a forced refresh says (works |
    expired | unchecked). A re-ask (start, then wait) leaves it stored and current."""

    app_factory = object()   # a test's flow: login_gate.consent_state reads no real identity

    def __init__(self, *, held: bool = True, refresh: str = "works") -> None:
        self.held, self.refresh, self.started, self.error = held, refresh, 0, None

    def login_required(self) -> bool:
        return not self.held

    def check_stored_login(self, *, force_refresh: bool = False) -> tuple[str, str | None]:
        assert force_refresh, "checked by a real refresh, never only 'a token is stored'"
        return self.refresh, None if self.refresh == "works" else "Globus Auth refused the refresh (invalid_grant)"

    def start(self, mode: Any = None) -> Any:
        self.started += 1
        return types.SimpleNamespace(mode="browser", login_url="https://auth.globus.org/v2/oauth2/authorize?x=1")

    def wait(self, timeout_s: float) -> str:
        self.held, self.refresh = True, "works"
        return "done"

    def status(self) -> str:
        return "done"


@pytest.fixture
def flows(cli, monkeypatch):
    """hpc_bridge.login.LoginFlow as fakes — the login's (`False`) and the consent's (`True`, `exchange=True`) — and
    the runner's own `globus_state` back (the `cli` fixture had it answer "both current")."""
    from hpc_bridge import login

    made = {False: Flow(), True: Flow()}
    monkeypatch.setattr(login, "LoginFlow", lambda *a, exchange=False, **kw: made[exchange])
    monkeypatch.setattr(run, "globus_state", REAL_STATE)
    return made


def _sweep(cli, *extra: str) -> int:
    return run.main([*cli["args"], *extra], ask=lambda p: "")


def test_a_current_login_with_a_stale_consent_is_refused_and_only_the_consent_is_asked_again(cli, flows, capsys):
    flows[True].refresh = "expired"   # stored, but Globus refuses to renew it: present, not current
    assert _sweep(cli, "--stewards") == run.EXIT_REFUSED
    out = capsys.readouterr().out
    # the runner names this interpreter (sys.executable: `python3` on CI's runners), so match from its `-m` on
    assert " -m live.run --globus-login" in out and "Nothing was run." in out, out
    assert "the Academy exchange's consent: not current" in out and "hpc-bridge's login: not current" not in out
    assert not cli["fakes"]                                    # nothing remote
    assert _sweep(cli, "--globus-login") == run.EXIT_OK        # asks again only what is not current
    assert (flows[False].started, flows[True].started) == (0, 1)
    assert "the Academy exchange's consent" in capsys.readouterr().out
    assert _sweep(cli, "--stewards") == run.EXIT_OK            # both current now: it runs
    assert cli["fakes"]


def test_a_missing_consent_is_refused_the_same_way(cli, flows, capsys):
    flows[True].held = False
    assert _sweep(cli, "--stewards") == run.EXIT_REFUSED
    out = capsys.readouterr().out
    assert "the Academy exchange's consent: not stored" in out and "--globus-login" in out
    assert not cli["fakes"]


@pytest.mark.parametrize("extra", [("--stewards",), (), ("--no-stewards",)])
def test_a_stale_login_is_refused_whatever_the_stewards(cli, flows, capsys, extra):
    flows[False].refresh = "expired"
    assert _sweep(cli, *extra) == run.EXIT_REFUSED
    out = capsys.readouterr().out
    assert "hpc-bridge's login: not current" in out and " -m live.run --globus-login" in out, out
    assert "Nothing was run." in out and not cli["fakes"]


def test_the_login_alone_is_asked_again_when_only_it_is_stale(cli, flows, capsys):
    flows[False].refresh = "expired"
    assert _sweep(cli, "--globus-login") == run.EXIT_OK
    assert (flows[False].started, flows[True].started) == (1, 0)


def test_both_current_runs_and_says_so(cli, flows, capsys):
    assert _sweep(cli, "--stewards") == run.EXIT_OK
    out = capsys.readouterr().out
    assert "current (each refreshed just now)" in out, out
    assert (flows[False].started, flows[True].started) == (0, 0)


def test_with_stewards_off_the_consent_is_never_read(cli, flows, monkeypatch):
    flows[True].held = False   # would refuse a sweep with stewards on
    assert run.globus_state()["consent"] == ("missing", None)   # the product's default: stewards on
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "0")
    assert run.globus_state() == {"login": ("works", None)}
