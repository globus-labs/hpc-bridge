"""Swarm phase 2, fix round 1 (the review of 8047524). Each test was red on 8047524 and is green after.

What it covers: a swarm past its deadline is closed (the same terms can be asked again, the roles lapse); consent is
taken only from a Globus-signed id_token kept for the swarm's life (verified on every trust decision — never from the
row's columns or its state — and deleted when the swarm closes); one agent's budget envelope never admits another
agent's spend without that agent's own yes (submit_job, open_campaign, run_batch into a campaign); the browser sign-in
names the terms; a swarm can be closed (cancel("swm-…") by its coordinator, `hpc-bridge close` by the user); the
implicit agent cannot reach a named agent's shell; the sign-in's failures and Globus's clock are handled; answers carry
no `reason: null`; the same request is one swarm even when two servers ask at once.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import threading
import time

import pytest

from tests.test_swarm_phase2 import (
    COORD,
    OTHER,
    OTHER_ROOT,
    ROOT,
    USER,
    W1,
    W2,
    W3_OTHER,
    _ask,
    _call,
    _fake_globus,
    _ledger,
    _opened,
    _rows,
    _sessions,
    _user_confirms,
    _warm,
    _world,
)


def _sql(q: str, *args) -> None:
    con = sqlite3.connect(_ledger().path)
    con.execute(q, args)
    con.commit()
    con.close()


def _refused_role(out) -> bool:
    return (getattr(out, "phase", None) or getattr(out, "status", None)) == "refused" and out.reason == "swarm_worker"


# ---- 1. expiry ---------------------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_swarm_past_its_deadline_is_closed_and_the_same_terms_can_be_asked_again(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    # (flipped by swarm phase 3: a swarm's open submits its job, which a one-second deadline would outrun — so the
    # swarm gets a minute and its time is then made up: the sign-in an hour back, as the verified deadline counts)
    sid = (await _opened(w, g, walltime="00:01:00")).swarm.swarm_id     # (fix round 2: the deadline is no column)
    w.app.swarms[sid]["deadline_at"] = time.time() - 1
    con = sqlite3.connect(_ledger().path)
    con.execute("update swarm_confirm set iat = iat - 3600 where swarm_id = ?", (sid,))
    con.commit()
    con.close()
    out = await _call(w.app, "ensure_endpoint_up", agent=W1, shape="compute", confirm_spend=True)
    assert not _refused_role(out), out                                  # the roles lapsed with the deadline
    again = await _ask(w, walltime="00:01:00")                          # the same terms, asked again
    assert again.phase == "needs_confirmation" and again.swarm.swarm_id != sid, again
    old = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert old.phase == "refused" and old.reason == "closed", old
    from hpc_bridge import swarm_nodes
    await swarm_nodes.tick(w.app)                                      # (stage B r2) the loop ends what is owed
    assert _ledger().swarm(sid)["state"] == "closed"
    assert all(r["id_token"] is None for r in _rows("swarm_confirm", swarm_id=sid))   # deleted with the swarm


# ---- 2. consent only from a verified Globus token ---------------------------------------------------------------------

async def test_a_state_flipped_to_open_without_a_confirmation_is_not_open(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    _sql("update swarm set state = 'open', opened_at = ? where id = ?", time.time(), sid)
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    # fix round 2: an open row with no verifiable confirmation is closed (it can be asked for again)
    assert out.phase == "refused" and out.reason == "closed", out
    asked = await _ask(w)                                               # the same request: a new swarm
    assert asked.phase == "needs_confirmation" and asked.swarm.swarm_id != sid, asked
    assert w.app.swarms == {}
    worker = await _call(w.app, "ensure_endpoint_up", agent=W1, shape="compute", confirm_spend=True)
    assert not _refused_role(worker), worker                            # no roles from a swarm that is not open


@pytest.mark.parametrize("also_digest", [False, True])
async def test_terms_edited_after_the_users_confirmation_do_not_open(tmp_path, monkeypatch, also_digest):
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    t = json.loads(_ledger().swarm(sid)["terms"])
    t["cap"], t["deadline_hours"] = 1e6, 168.0
    if also_digest:   # the digest re-written to match: the user's sign-in (its nonce) was for the old one
        _sql("update swarm set terms = ?, digest = ? where id = ?", json.dumps(t, sort_keys=True),
             swarm.terms_digest(t), sid)
    else:
        _sql("update swarm set terms = ? where id = ?", json.dumps(t, sort_keys=True), sid)
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase != "open", out
    assert _ledger().swarm(sid)["state"] == "requested"


@pytest.mark.parametrize("forge", ["unsigned", "other_identity", "issued_future", "other_nonce", "issued_before",
                                   "exp_first"])
async def test_consent_comes_from_the_verified_token_never_the_columns(tmp_path, monkeypatch, forge):
    """Every column of the row says a fresh yes from the user for these terms; the token says otherwise (or is not
    Globus's): nothing opens. (Fix round 3: Globus's id_tokens carry no auth_time; freshness is the nonce and iat.)"""
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid, asked = ask.swarm.swarm_id, ask.swarm.requested_at
    good = {"sub": USER, "nonce": swarm.confirm_nonce(sid, ask.digest), "iat": int(time.time()) + 1,
            "last_authentication": int(time.time()) + 1, "exp": int(time.time()) + 3600}
    claims = dict(good)
    if forge == "other_identity":
        claims["sub"] = OTHER
    elif forge == "issued_future":
        claims["iat"] = int(time.time()) + 3600
    elif forge == "other_nonce":
        claims["nonce"] = swarm.confirm_nonce(sid, "e" * 64)
    elif forge == "issued_before":
        claims["iat"] = int(asked) - 3600
    elif forge == "exp_first":
        claims["exp"] = claims["iat"] - 1
    token = "idt-not-globus" if forge == "unsigned" else g.mint(claims)
    _sql("insert into swarm_confirm (swarm_id, digest, identity, nonce, iat, exp, id_token, confirmed_at) "
         "values (?,?,?,?,?,?,?,?)", sid, ask.digest, good["sub"], good["nonce"], good["iat"], good["exp"], token,
         time.time())
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "needs_confirmation" and out.reason == "confirmation_invalid", out
    assert _ledger().swarm(sid)["state"] == "requested"


@pytest.mark.slow
async def test_re_collecting_an_open_swarm_verifies_its_token_again(tmp_path, monkeypatch):
    """After a restart the coordinator collects again: a verifiable token re-opens it in the new process; an open row
    whose token is gone is not open."""
    from tests.test_campaign_phase3a import _world as campaign_world

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id
    w2 = campaign_world(tmp_path / "second")          # another server process on the same ledger
    again = await _call(w2.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert again.phase == "open" and sid in w2.app.swarms, again
    _sql("update swarm_confirm set id_token = null where swarm_id = ?", sid)
    w3 = campaign_world(tmp_path / "third")
    gone = await _call(w3.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert gone.phase == "refused" and gone.reason == "closed", gone   # fix round 2: closed, so it can be asked again
    assert sid not in w3.app.swarms


async def test_the_confirmation_keeps_the_token_for_the_swarms_life(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    (row,) = _rows("swarm_confirm", swarm_id=sid)
    assert row["id_token"] in g.signed


# ---- 3. an envelope's yes covers its conversation, never another's (the user's ruling of 2026-12-20) ---------------

@pytest.mark.slow
async def test_an_envelopes_yes_covers_its_conversation_and_never_another_conversations_job(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    a = await _call(w.app, "submit_job", agent=W1, command="echo a", walltime="00:10:00",
                    envelope={"deadline_hours": 2, "cap": 100}, confirm_spend=True)
    assert a.phase not in ("needs_confirmation", "refused"), a
    same = await _call(w.app, "submit_job", agent=W2, command="echo s", walltime="00:10:00")   # W1's conversation
    assert same.phase not in ("needs_confirmation", "refused"), same
    held = len(_rows("job"))
    b = await _call(w.app, "submit_job", agent=W3_OTHER, root=OTHER_ROOT, command="echo b", walltime="00:10:00")
    assert b.phase == "needs_confirmation" and b.reason == "envelope_other_agent", b
    nameless = await _call(w.app, "submit_job", command="echo n", walltime="00:10:00")   # the implicit agent
    assert nameless.phase == "needs_confirmation" and nameless.reason == "envelope_other_agent", nameless
    assert len(_rows("job")) == held                                    # nothing of theirs was reserved
    c = await _call(w.app, "submit_job", agent=W3_OTHER, root=OTHER_ROOT, command="echo b", walltime="00:10:00",
                    confirm_spend=True)
    assert c.phase not in ("needs_confirmation", "refused"), c          # its own conversation's yes: admitted
    d = await _call(w.app, "submit_job", agent=W2, root=OTHER_ROOT, command="echo c", walltime="00:10:00")
    assert d.phase not in ("needs_confirmation", "refused"), d          # ...and covers that conversation from then on


POOL = {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "main", "whole_node": True,
        "workers_per_node": 4}


async def _campaign(w, agent, pool=None, root=ROOT):
    kw = {"pool": dict(pool or POOL), "envelope": {"deadline_hours": 24, "cap": 1000}}
    first = await _call(w.app, "open_campaign", agent=agent, root=root, **kw)
    if first.phase == "open":
        return first
    return await _call(w.app, "open_campaign", agent=agent, root=root, confirm_spend=True, **kw)


async def test_an_envelope_never_opens_another_conversations_campaign(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    a = await _campaign(w, W1)
    assert a.phase == "open", a
    b = await _call(w.app, "open_campaign", agent=W3_OTHER, root=OTHER_ROOT, pool=dict(POOL, max_blocks=2),
                    envelope={"deadline_hours": 24, "cap": 1000})
    assert b.phase == "needs_confirmation" and b.reason == "envelope_other_agent", b
    assert len(_rows("campaign")) == 1


@pytest.mark.slow
async def test_rows_enter_a_campaign_on_their_conversations_yes_and_another_needs_its_own(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    cid = (await _campaign(w, W1)).campaign.campaign_id
    rows = [{"x": 1}, {"x": 2}]
    mine = await _call(w.app, "run_batch", agent=W2, command="echo {x}", rows=rows, task_walltime_s=60,
                       campaign_id=cid)                                 # W1's conversation: no question
    assert mine.batch_id and mine.phase not in ("needs_confirmation", "refused"), mine
    held = len(_rows("batch"))
    b = await _call(w.app, "run_batch", agent=W3_OTHER, root=OTHER_ROOT, command="echo {x}", rows=rows,
                    task_walltime_s=60, campaign_id=cid)
    assert b.phase == "needs_confirmation" and b.reason == "envelope_other_agent", b
    assert len(_rows("batch")) == held
    c = await _call(w.app, "run_batch", agent=W3_OTHER, root=OTHER_ROOT, command="echo {x}", rows=rows,
                    task_walltime_s=60, campaign_id=cid, confirm_spend=True)
    assert c.batch_id and c.phase not in ("needs_confirmation", "refused"), c


# ---- 4. the browser sign-in names the terms -------------------------------------------------------------------------

async def test_the_sign_in_page_names_the_terms(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    assert _user_confirms(g, ask.swarm.swarm_id).ok
    msg = g.sign_ins[-1]["message"]
    assert ask.terms.request in msg and ask.digest[:12] in msg and ask.swarm.swarm_id in msg
    assert f"{ask.terms.cap:g}" in msg and f"{ask.terms.deadline_hours:g} h" in msg
    assert len(msg) <= 255


# ---- 5. a swarm can be closed --------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_the_coordinator_closes_its_swarm_with_cancel(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id
    refused = await _call(w.app, "ensure_endpoint_up", agent=W1, shape="compute", confirm_spend=True)
    assert f'cancel("{sid}")' in refused.notice and f"hpc-bridge close {sid}" in refused.notice, refused.notice
    worker = await _call(w.app, "cancel", agent=W1, id=sid)
    assert worker.status == "refused", worker
    out = await _call(w.app, "cancel", agent=COORD, id=sid)
    assert out.status == "down", out
    assert _ledger().swarm(sid)["state"] == "closed" and w.app.swarms == {}
    assert all(r["id_token"] is None for r in _rows("swarm_confirm", swarm_id=sid))
    after = await _call(w.app, "ensure_endpoint_up", agent=W1, shape="compute", confirm_spend=True)
    assert not _refused_role(after), after


@pytest.mark.slow
async def test_the_user_closes_a_swarm_from_the_terminal(tmp_path, monkeypatch, capsys):
    from hpc_bridge import server

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id
    monkeypatch.setattr(server.mcp, "run", lambda *a, **k: pytest.fail("the MCP server started"))
    monkeypatch.setattr(sys, "argv", ["hpc-bridge", "close", sid])
    from hpc_bridge import confirm  # phase 3: close ends the swarm's job over its endpoint's login shape (the world's)

    monkeypatch.setattr(confirm, "_login_runner_for", lambda row: lambda cmd: w.login.submit(cmd).result().stdout)
    try:
        rc = server.main()
    except SystemExit as exc:
        rc = exc.code
    assert rc == 0, capsys.readouterr().out
    assert _ledger().swarm(sid)["state"] == "closed"
    after = await _call(w.app, "ensure_endpoint_up", agent=W1, shape="compute", confirm_spend=True)
    assert not _refused_role(after), after                              # this server's roles lift too


# ---- 6. the implicit agent cannot reach a named agent's shell ------------------------------------------------------------

async def test_a_session_of_another_agent_is_refused():
    from hpc_bridge import agents

    app, made = _warm()
    await _call(app, "run_shell", agent=W1, command="cd /tmp", shape="login")
    theirs = agents.Agent(id=W1).session("default")
    sent = len(_sessions(made))
    out = await _call(app, "run_shell", command="pwd", shape="login", session_id=theirs)      # no _meta
    assert out.phase in ("failed", "refused") and "another agent" in (out.notice or ""), out
    reset = await _call(app, "reset_session", shape="login", session_id=theirs)
    assert reset.phase in ("failed", "refused"), reset
    assert len(_sessions(made)) == sent


# ---- nits: the sign-in's failures, Globus's clock -------------------------------------------------------------------------

@pytest.mark.parametrize("exc", [ValueError("invalid_grant"), KeyboardInterrupt(), EOFError()])
async def test_a_failed_sign_in_says_so_without_a_traceback(tmp_path, monkeypatch, capsys, exc):
    from hpc_bridge import confirm

    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id

    def boom(**kw):
        raise exc

    done = confirm.confirm(sid, sign_in=boom, ask=lambda q: "yes")
    out = capsys.readouterr()
    assert not done.ok and done.reason == "sign_in_failed", done
    assert "Traceback" not in out.out + out.err
    assert _rows("swarm_confirm") == []


@pytest.mark.slow
async def test_globus_clock_may_differ_by_the_stated_skew(tmp_path, monkeypatch):
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    near = _user_confirms(g, ask.swarm.swarm_id, iat=int(ask.swarm.requested_at) - 120)   # within the skew
    assert near.ok and swarm.SKEW_S >= 120, near
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=ask.swarm.swarm_id)
    assert out.phase == "open", out


# ---- the answers, the ledger --------------------------------------------------------------------------------------------

def test_answers_carry_no_null_reason():
    from hpc_bridge.models import EndpointStatus, ShellOutcome

    assert "reason" not in ShellOutcome(phase="complete", block_state="warm").model_dump(mode="json")
    assert "reason" not in EndpointStatus(status="up", block_state="warm").model_dump(mode="json")
    assert ShellOutcome(phase="refused", reason="swarm_worker", block_state="cold").model_dump()["reason"]


async def test_two_servers_asking_the_same_at_once_make_one_swarm(tmp_path, monkeypatch):
    """The lookup and the insert are one transaction: two servers on one ledger, asking at once, get one swarm."""
    from hpc_bridge.ledger import Ledger, Owner

    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    terms = json.loads(_ledger().swarm(ask.swarm.swarm_id)["terms"])
    got: list[str] = []

    def one(i: int) -> None:
        led = Ledger.open()
        row = led.ask_swarm(f"swm-{i:012x}", facility="f", endpoint_id=None, root_id=None, coordinator="conv-x",
                            identity=USER, terms=terms, digest="d" * 64, owner=Owner.here())
        got.append(row["id"])
        led.close()

    threads = [threading.Thread(target=one, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(got)) == 1 and len(_rows("swarm", coordinator="conv-x")) == 1


def test_the_tool_description_is_short_and_the_terms_show_the_dead_man_time():
    """Flipped by swarm phase 3: the dead-man switch is built, so the terms the user confirms show its time (D19); the
    deadline's behaviour (drain) is fixed, never a term."""
    from hpc_bridge import server
    from hpc_bridge.models import SwarmTerms

    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    assert len((tools["open_swarm"].description or "").split()) <= 150
    assert "dead_man_minutes" in SwarmTerms.model_fields and "at_deadline" not in SwarmTerms.model_fields
