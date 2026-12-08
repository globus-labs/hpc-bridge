"""Swarm phase 2, fix round 4 (the second live check of 2026-12-02): Globus's id_tokens carry `last_authentication`,
its time of the user's last actual sign-in. Red on 78b557c, green after.

What it covers: `last_authentication` (from the VERIFIED claims) must fall between the request and now, each widened by
SKEW_S, in the confirm command and in every server-side trust decision; a token without it confirms nothing, the message
naming it — so "the user re-entered their credentials" is checked by hpc-bridge, not only promised by Globus for
prompt=login; the command prints `last_authentication: <time> (after the request: yes/NO)` (since the styled screen of
2026-12-08: its "fresh sign-in" check, ✔ with the time, or ✘ naming last_authentication and its value). The nonce and
iat checks stay.
"""
from __future__ import annotations

import sqlite3
import time

import pytest

from tests.test_confirm_screen import claim_row
from tests.test_swarm_phase2 import COORD, USER, _ask, _call, _fake_globus, _ledger, _rows, _world


async def test_the_command_shows_the_last_authentication_and_a_fresh_one_confirms(tmp_path, monkeypatch, capsys):
    from hpc_bridge import confirm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    capsys.readouterr()
    done = confirm.confirm(sid, sign_in=g.sign_in(), ask=lambda q: "yes")
    assert done.ok, done
    shown = capsys.readouterr().out
    (claims,) = g.signed.values()
    fresh = claim_row(shown, "fresh sign-in")                      # the check passed, with the time Globus sent
    assert "✔" in fresh and f"{confirm._when(claims['last_authentication'])}, after the request" in fresh, shown
    assert (await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)).phase == "open"


@pytest.mark.parametrize("when,reason", [("missing", "no_last_authentication"), ("before", "stale_sign_in"),
                                         ("ahead", "stale_sign_in")])
async def test_a_sign_in_without_a_fresh_last_authentication_confirms_nothing(tmp_path, monkeypatch, capsys, when,
                                                                              reason):
    """A fresh token (iat now, the nonce right) whose last_authentication is missing, from an old session reused
    (before the request) or from a clock far ahead of ours proves no re-entered credentials: nothing is confirmed, and
    a row written around the command with such a token opens nothing."""
    from hpc_bridge import confirm, swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    last = {"missing": None, "before": int(ask.swarm.requested_at) - 3600, "ahead": int(time.time()) + 3600}[when]
    capsys.readouterr()
    done = confirm.confirm(sid, sign_in=g.sign_in(last_authentication=last), ask=lambda q: "yes")
    assert not done.ok and done.reason == reason and "last_authentication" in done.text.splitlines()[-1], done
    shown = capsys.readouterr().out
    fresh = claim_row(shown, "fresh sign-in")                      # the check failed, named with its value
    assert "✘" in fresh and ("last_authentication MISSING" in fresh if when == "missing" else
                              f"{confirm._when(last)} (last_authentication), not between the request" in fresh), shown
    assert _rows("swarm_confirm") == []
    nonce = swarm.confirm_nonce(sid, ask.digest)
    claims = {"sub": USER, "nonce": nonce, "iat": int(time.time())}
    if last is not None:
        claims["last_authentication"] = last
    con = sqlite3.connect(_ledger().path)
    con.execute("insert into swarm_confirm (swarm_id, digest, identity, nonce, iat, id_token, confirmed_at) "
                "values (?,?,?,?,?,?,?)", (sid, ask.digest, USER, nonce, claims["iat"], g.mint(claims), time.time()))
    con.commit()
    con.close()
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "needs_confirmation" and out.reason == "confirmation_invalid", out
    assert "last_authentication" in (out.notice or ""), out.notice
