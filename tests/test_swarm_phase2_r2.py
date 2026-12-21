"""Swarm phase 2, fix round 2 (the review of e1e8fdb). Each test of 1–3 and the nits was red on e1e8fdb.

What it covers: a swarm's deadline counts from the user's verified sign-in (its token's `iat` since fix round 3 —
Globus's id_tokens carry no `auth_time` — + the terms' `deadline_hours`, at most 168 h) — no column extends it and re-opening gives no fresh window; a swarm past its deadline is closed, its
token deleted, even when no server holds it, when the same terms are asked again; when Globus cannot be reached to
check a confirmation nothing changes and the answer says so, while a confirmation that no longer verifies closes its
swarm so it can be asked for again — every such answer naming cancel("swm-…") and `hpc-bridge close`; the decoder is
pinned to Globus's production Auth, checks the issuer and fetches the keys once more when a signature fails; the
coordinator's agent id is part of the signed terms; the sign-in message is at most 255 characters in every case; a
null `reason` is left out of every serialisation.
"""
from __future__ import annotations

import json
import sqlite3
import time

import pydantic_core
import pytest

from tests.test_swarm_phase2 import (
    COORD,
    OTHER,
    W1,
    _ask,
    _call,
    _fake_globus,
    _ledger,
    _opened,
    _rows,
    _world,
)


def _sql(q: str, *args) -> None:
    con = sqlite3.connect(_ledger().path)
    con.execute(q, args)
    con.commit()
    con.close()


def _try_sql(q: str, *args) -> None:
    """A write the build may no longer have the column for (the deadline is not a column any more)."""
    try:
        _sql(q, *args)
    except sqlite3.OperationalError:
        pass


def _ends(sid: str, notice: str | None) -> bool:
    return f'cancel("{sid}")' in (notice or "") and f"hpc-bridge close {sid}" in (notice or "")


# ---- 1. the deadline counts from the user's verified sign-in -------------------------------------------------------------

async def test_the_deadline_counts_from_the_users_sign_in_never_a_column(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id                  # deadline_hours 4 (the walltime + 2 h for the queue)
    (conf,) = _rows("swarm_confirm", swarm_id=sid)
    signed_in = g.verify(conf["id_token"])["iat"]
    _try_sql("update swarm set deadline_at = ? where id = ?", time.time() + 1000 * 3600, sid)
    w.app.swarms.clear()                                         # a restarted server
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "open", out
    assert out.swarm.deadline_at == pytest.approx(signed_in + 4 * 3600, abs=1), out.swarm
    assert w.app.swarms[sid]["deadline_at"] == pytest.approx(signed_in + 4 * 3600, abs=1)


@pytest.mark.slow
async def test_reopening_a_swarm_never_gives_it_a_fresh_window(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    first = (await _opened(w, g)).swarm.deadline_at
    sid = next(iter(w.app.swarms))
    time.sleep(1.1)
    _sql("update swarm set state = 'requested', opened_at = null where id = ?", sid)
    _try_sql("update swarm set deadline_at = null where id = ?", sid)
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "open" and out.swarm.deadline_at == pytest.approx(first, abs=0.5), (out.swarm, first)


# ---- 3. an expired swarm's token goes, whoever holds it ------------------------------------------------------------------

@pytest.mark.slow
async def test_an_expired_swarm_is_closed_and_its_token_deleted_when_the_same_terms_are_asked_again(tmp_path,
                                                                                                    monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    # (stage B round 1: a one-minute swarm whose time is then made up — a one-second one cannot be reserved before
    # its deadline passes on a loaded machine, now that collecting it submits its job)
    sid = (await _opened(w, g, walltime="00:01:00")).swarm.swarm_id
    _sql("update swarm_confirm set iat = iat - 3 * 3600 where swarm_id = ?", sid)   # its time (2.02 h) is up
    w.app.swarms.clear()                                         # no server holds it
    again = await _ask(w, walltime="00:01:00")
    assert again.phase == "needs_confirmation" and again.swarm.swarm_id != sid, again
    from hpc_bridge import swarm_nodes
    await swarm_nodes.tick(w.app)                                      # (stage B r2) the loop ends what is owed
    assert _ledger().swarm(sid)["state"] == "closed"
    assert all(r["id_token"] is None for r in _rows("swarm_confirm", swarm_id=sid))


# ---- 2. Globus unreachable vs. a confirmation that no longer verifies ------------------------------------------------------

@pytest.mark.slow
async def test_when_globus_cannot_be_reached_nothing_changes_and_the_answer_says_so(tmp_path, monkeypatch):
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id

    def unreachable(token):
        raise ConnectionError("auth.globus.org unreachable")

    monkeypatch.setattr(swarm, "verify_id_token", unreachable)
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "refused" and out.reason == "globus_unreachable" and _ends(sid, out.notice), out
    again = await _ask(w)                                        # the same request: the same answer
    assert again.reason == "globus_unreachable", again
    assert sid in w.app.swarms and _ledger().swarm(sid)["state"] == "open"
    worker = await _call(w.app, "ensure_endpoint_up", agent=W1, shape="compute", confirm_spend=True)
    assert worker.status == "refused" and worker.reason == "swarm_worker", worker   # its roles still hold
    monkeypatch.setattr(swarm, "verify_id_token", g.verify)     # Globus is back
    assert (await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)).phase == "open"


@pytest.mark.slow
@pytest.mark.parametrize("why", ["signature", "identity"])
async def test_an_open_swarm_whose_confirmation_no_longer_verifies_is_closed_and_can_be_asked_again(
        tmp_path, monkeypatch, why):
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id
    if why == "signature":
        g.signed.clear()                                         # Globus no longer vouches for the token
    else:
        monkeypatch.setattr(swarm, "login_identity", lambda app: OTHER)   # hpc-bridge now logged in as another
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "refused" and out.reason == "closed" and "open_swarm" in (out.notice or ""), out
    from hpc_bridge import swarm_nodes
    await swarm_nodes.tick(w.app)                                      # (stage B r2) the loop ends what is owed
    assert _ledger().swarm(sid)["state"] == "closed" and sid not in w.app.swarms
    assert all(r["id_token"] is None for r in _rows("swarm_confirm", swarm_id=sid))
    if why == "signature":
        again = await _ask(w)
        assert again.phase == "needs_confirmation" and again.swarm.swarm_id != sid, again


async def test_a_confirmation_that_does_not_verify_names_how_to_end_the_swarm(tmp_path, monkeypatch):
    from hpc_bridge import swarm

    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    _sql("insert into swarm_confirm (swarm_id, digest, identity, iat, nonce, id_token, confirmed_at) "
         "values (?,?,?,?,?,?,?)", sid, ask.digest, "x", time.time(), swarm.confirm_nonce(sid, ask.digest),
         "idt-not-globus", time.time())
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.reason == "confirmation_invalid" and _ends(sid, out.notice), out


# ---- the decoder: pinned, issuer checked, keys fetched once more ------------------------------------------------------------

class _Decoder:
    def __init__(self, outcome):
        self.outcome = outcome

    def decode(self, token):
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return dict(self.outcome)


GOOD = {"sub": "s", "iss": "https://auth.globus.org", "iat": 1}


def _decoders(monkeypatch, *outcomes):
    from hpc_bridge import swarm

    made: list = []

    def new():
        d = _Decoder(outcomes[min(len(made), len(outcomes) - 1)])
        made.append(d)
        return d

    monkeypatch.setattr(swarm, "_decoder", None)
    monkeypatch.setattr(swarm, "_new_decoder", new)
    return made


def test_a_failed_signature_fetches_globus_keys_once_more(monkeypatch):
    import jwt

    from hpc_bridge import swarm

    made = _decoders(monkeypatch, jwt.InvalidSignatureError("kid"), GOOD)
    assert swarm.verify_id_token("t")["sub"] == "s" and len(made) == 2
    made = _decoders(monkeypatch, jwt.InvalidSignatureError("bad"), jwt.InvalidSignatureError("bad"))
    with pytest.raises(jwt.InvalidSignatureError):
        swarm.verify_id_token("t")
    assert len(made) == 2                                        # once more, not forever


def test_globus_unreachable_is_told_apart_from_a_bad_token(monkeypatch):
    import globus_sdk

    from hpc_bridge import swarm

    _decoders(monkeypatch, globus_sdk.GlobusConnectionError("down", ConnectionError("no route")))
    with pytest.raises(swarm.GlobusUnavailable):
        swarm.verify_id_token("t")
    _decoders(monkeypatch, dict(GOOD, iss="https://auth.example.org"))
    with pytest.raises(Exception) as e:                          # another issuer: a bad token, never "unreachable"
        swarm.verify_id_token("t")
    assert not isinstance(e.value, swarm.GlobusUnavailable)


def test_the_decoder_is_pinned_to_globus_production_auth(monkeypatch):
    from hpc_bridge import swarm

    monkeypatch.setenv("GLOBUS_SDK_ENVIRONMENT", "sandbox")
    monkeypatch.setenv("GLOBUS_SDK_SERVICE_URL_AUTH", "https://auth.example.org/")
    d = swarm._new_decoder()
    assert d._auth_client.base_url.rstrip("/") == "https://auth.globus.org"
    assert d.jwt_options.get("verify_exp") is False


# ---- nits ---------------------------------------------------------------------------------------------------------------------

async def test_the_coordinator_is_part_of_the_signed_terms(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    opened = await _opened(w, g)
    sid = opened.swarm.swarm_id
    assert opened.terms.coordinator == COORD
    _sql("update swarm set coordinator = ? where id = ?", W1, sid)   # the unsigned column
    w.app.swarms.clear()
    stolen = await _call(w.app, "open_swarm", agent=W1, swarm_id=sid)
    assert stolen.phase == "refused" and stolen.reason == "swarm_worker", stolen
    assert (await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)).phase == "open"


def test_the_sign_in_message_is_at_most_255_characters_in_every_case():
    from hpc_bridge.confirm import SESSION_MESSAGE_MAX, sign_in_message

    t = {"jobs": 12, "request": "sbatch --nodes=1 --time=02:00:00 --partition=" + "p" * 300, "cap": 123456.789,
         "unit": "billing units", "deadline_hours": 168}
    for terms in (t, dict(t, unit="x" * 300), dict(t, request="sbatch", unit="u" * 600)):
        m = sign_in_message("swm-0123456789ab", "f" * 64, terms)
        assert len(m) <= SESSION_MESSAGE_MAX == 255 and m.endswith("f" * 12) and "swm-0123456789ab" in m, m


def test_a_null_reason_is_left_out_of_every_serialisation_and_the_schema_is_unchanged():
    from hpc_bridge.models import EndpointStatus, ShellOutcome

    for m in (ShellOutcome(phase="complete", block_state="warm"), EndpointStatus(status="up", block_state="warm")):
        assert "reason" not in m.model_dump() and "reason" not in json.loads(pydantic_core.to_json(m))
        assert "reason" in type(m).model_json_schema()["properties"]
    assert ShellOutcome(phase="refused", reason="swarm_worker", block_state="cold").model_dump()["reason"]
