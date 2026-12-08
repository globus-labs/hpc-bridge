"""Swarm phase 2, fix round 3 (the live check of 2026-12-02): Globus Auth's id_tokens carry NO `auth_time`. Red on
26c50c9, green after.

What it covers: a Globus-shaped token (sub, nonce, iat, exp, iss; no auth_time) confirms a swarm and opens it; freshness
is the swarm-bound nonce plus `iat` within [the request − SKEW_S, now + SKEW_S] (Globus enforcing prompt=login was
observed live); the deadline counts from the verified `iat`; the command says auth_time was not sent and is not needed,
and its refusals no longer name it. (Since the styled screen of 2026-12-08: auth_time is named nowhere; the screen's
three checks pass, and a stale `iat` is the failed check named.)
"""
from __future__ import annotations

import sqlite3
import time

import pytest

from tests.test_confirm_screen import claim_row
from tests.test_swarm_phase2 import COORD, USER, _ask, _call, _fake_globus, _ledger, _rows, _world


async def test_a_globus_shaped_token_with_no_auth_time_confirms_and_opens(tmp_path, monkeypatch, capsys):
    from hpc_bridge import confirm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    capsys.readouterr()
    done = confirm.confirm(sid, sign_in=g.sign_in(), ask=lambda q: "yes")
    assert done.ok, done
    shown = capsys.readouterr().out
    for check in ("identity", "this request", "fresh sign-in"):     # every check passed; none of them is auth_time
        assert "✔" in claim_row(shown, check), (check, shown)
    assert "auth_time" not in shown, shown
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "open", out
    (conf,) = _rows("swarm_confirm", swarm_id=sid)
    issued = g.verify(conf["id_token"])["iat"]
    assert out.swarm.deadline_at == pytest.approx(issued + ask.terms.deadline_hours * 3600, abs=1)   # from iat


@pytest.mark.parametrize("when", ["before", "ahead"])
async def test_a_token_issued_outside_the_window_confirms_nothing(tmp_path, monkeypatch, capsys, when):
    """iat must fall between the request (less SKEW_S) and now (plus SKEW_S): issued before the swarm was asked for,
    or by a clock far ahead of ours, it proves no sign-in for this request."""
    from hpc_bridge import confirm, swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    iat = int(ask.swarm.requested_at) - 3600 if when == "before" else int(time.time()) + 3600
    done = confirm.confirm(sid, sign_in=g.sign_in(iat=iat), ask=lambda q: "yes")
    assert not done.ok and done.reason == "stale_sign_in" and "auth_time" not in done.text, done
    fresh = claim_row(done.text, "fresh sign-in")                  # the failed check, named: the token's iat
    assert "✘" in fresh and f"token issued {confirm._when(iat)} (iat), not between the request" in fresh, done.text
    assert _rows("swarm_confirm") == []
    # …and a row written around the command with such a token opens nothing either
    con = sqlite3.connect(_ledger().path)
    con.execute("insert into swarm_confirm (swarm_id, digest, identity, nonce, iat, id_token, confirmed_at) "
                "values (?,?,?,?,?,?,?)", (sid, ask.digest, USER, swarm.confirm_nonce(sid, ask.digest), iat,
                                           g.mint({"sub": USER, "nonce": swarm.confirm_nonce(sid, ask.digest),
                                                   "iat": iat}), time.time()))
    con.commit()
    con.close()
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "needs_confirmation" and out.reason == "confirmation_invalid", out


def test_the_confirmation_row_keeps_no_auth_time_column():
    """Nothing reads auth_time any more: the column is gone (the schema is unreleased)."""
    led = _ledger()
    try:
        cols = {r[1] for r in led._con.execute("pragma table_info(swarm_confirm)")}
    finally:
        led.close()
    assert "auth_time" not in cols and {"iat", "nonce", "id_token"} <= cols
