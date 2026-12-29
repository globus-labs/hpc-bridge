"""Swarm phase 3, stage B round 2: the review of 037d4c1 (vault `Planned/Agent swarms.md` §13 "Phase 3, as built").

What it pins, each written failing first against 037d4c1:
1. A teardown that cancels a swarm reads its job until the scheduler lists it no more (bounded) before the endpoint is
   deleted; a swarm whose endpoint cannot be read closes, unconfirmed, once its deadline plus its walltime has passed,
   saying so and giving the `qdel <id>` to run if the job is still listed.
2. A failed read of the job never skips the renewals.
3. No spend call waits on a swarm's owed end: that is the loop's.
4. A token that will not outlive the swarm is refused at the submit, plainly; a new token's client closes the old one.
5. A counterpart id found in the job's directory is taken only when that counterpart says it is that node of that swarm.
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
import types
import uuid
from pathlib import Path

from tests.swarm_world import new_server, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _clocked, _node_env, _open, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


def _reset_all(w) -> None:
    for n in w.exchange.nodes.values():
        n.act("reset", {})


def _renews(w) -> int:
    return sum(1 for c in w.exchange.calls if c[1] == "renew")


def _offline(monkeypatch, *, hang_s: float = 0.0) -> None:
    """The swarm's endpoint cannot be reached: every login-shape command of the swarm core fails (after `hang_s`).
    `_login_run` is swarm_sched's, and swarm_nodes imports it (`_discover`): it is patched in both."""
    from hpc_bridge import swarm_nodes, swarm_sched

    async def gone(app, cmd, *a, **kw):
        if hang_s:
            await asyncio.sleep(hang_s)
        raise ConnectionError("the endpoint is gone")

    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "_login_run", gone)


# ---- 1. a teardown that cancels a swarm; a swarm whose endpoint is gone -------------------------------------------------

async def test_a_teardown_that_cancels_a_swarm_waits_for_its_job_to_be_gone_before_deleting(tmp_path, monkeypatch):
    from hpc_bridge import live_work, server, swarm_sched
    from hpc_bridge.models import EndpointStatus

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    monkeypatch.setattr(swarm_sched, "GONE_POLL_S", 0.01, raising=False)
    w.sched.knob(cancel_lag=3)                                                 # qdel'd, still listed (E) a while
    at_delete: list[str] = []

    async def delete(app, jobs=None, campaigns=None, **kw):
        at_delete.append(_ledger().swarm(sid)["state"])
        return EndpointStatus(status="down", block_state="cold", endpoint_id=None)

    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_rest", delete)
    await server._teardown_endpoint(w.app, swarms="cancel")
    assert at_delete == ["closed"], at_delete                                  # gone before the endpoint was deleted
    assert live_work.seen(w.app).swarms == []
    _reset_all(w)


async def test_a_swarm_whose_endpoint_is_gone_closes_unconfirmed_after_its_deadline_and_walltime(tmp_path,
                                                                                                 monkeypatch):
    from hpc_bridge import counterpart, live_work, server, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    _ledger().close_swarm(sid, reason="the user closed it")                    # its end owed…
    _offline(monkeypatch)                                                      # …and its endpoint deleted
    await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["state"] == "closing"                          # before its time: still closing
    w.clock.advance(4 * 3600 + 2 * 3600 + counterpart.GRACE_S + 1)             # past its deadline plus its walltime
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed", row
    assert "unconfirmed" in (row["close_reason"] or "") and f"qdel {native}" in row["close_reason"], row
    assert live_work.seen(w.app).swarms == []
    ask = await server._stop_endpoint(w.app)
    assert not ask.swarms, ask                                                 # no stop names it forever
    _reset_all(w)


# ---- 2. a failed read never skips the renewals ---------------------------------------------------------------------------

async def test_a_failed_read_of_the_job_never_skips_the_renewals(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _running(w, g, monkeypatch)
    _offline(monkeypatch)                                                      # the login shape is unreachable
    before = _renews(w)
    w.clock.advance(swarm_nodes.RENEW_S)
    await swarm_nodes.tick(w.app)
    assert _renews(w) >= before + 4                                            # the leases still renewed
    _reset_all(w)


# ---- 3. no spend call waits on a swarm's owed end ------------------------------------------------------------------------

async def test_no_spend_call_waits_on_a_swarms_owed_end(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    _ledger().close_swarm(sid, reason="closed by the user")                    # a qdel owed…
    _offline(monkeypatch, hang_s=3.0)                                          # …to an endpoint that hangs
    t0 = time.monotonic()
    await _as(w.app, None, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    assert time.monotonic() - t0 < 1.5, time.monotonic() - t0                  # the loop's work, not this call's
    _reset_all(w)


# ---- 4. the token's life, checked at the submit; a new token's client --------------------------------------------------

async def test_a_token_that_would_not_outlive_the_swarm_is_refused_at_its_submit(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    g.exchange_life = 3600.0                                                   # the sign-in's exchange token: 1 h
    sid = (await _ask(w)).swarm.swarm_id                                       # a 2 h swarm
    assert _user_confirms(g, sid).ok
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "submit_failed", out
    assert "expires" in (out.notice or "") and "deadline" in (out.notice or ""), out.notice
    assert w.sched.calls("qsub") == [] and _ledger().swarm(sid)["state"] == "closed"


async def test_a_big_swarms_renewals_go_a_bounded_number_at_a_time(tmp_path, monkeypatch):
    """Every client of the server shares the one exchange: 200 nodes renewed all at once would be 200 requests at it."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    led, now = _ledger(), w.clock()
    n = 3 * swarm_nodes.RENEW_AT_ONCE + 1
    led.add_swarm_nodes(sid, led.swarm(sid)["job_id"], n)
    for i in range(n):
        led.update_swarm_node(sid, i, counterpart=str(uuid.uuid4()), state="free", last_seen=now)
    flight: list[int] = []

    class Counting:
        now = 0

        async def call(self, counterpart, action, args, *, timeout):
            self.now += 1
            flight.append(self.now)
            await asyncio.sleep(0.01)
            self.now -= 1
            return {"lease_until": now + 900}

    ex = Counting()
    monkeypatch.setattr(swarm_nodes, "exchange_of", lambda app: ex)
    await swarm_nodes._renew(w.app, led.swarm(sid), now + 60)
    assert len(flight) == n and max(flight) == swarm_nodes.RENEW_AT_ONCE
    assert [r["last_seen"] for r in led.swarm_nodes(sid)] == [now + 60] * n    # and every one of them renewed


async def test_a_node_given_back_while_its_renewal_is_out_can_be_given_out_again(tmp_path, monkeypatch):
    """It was `lost`, and answers: the next answer, asked for with no holder, frees it."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    led, now = _ledger(), w.clock()
    led.add_swarm_nodes(sid, led.swarm(sid)["job_id"], 1)
    held = led.assign_swarm_node(sid, "w1", "hnd-000000000001", per_agent=1, agents=2, now=now)
    assert held[0] == "assigned"
    led.update_swarm_node(sid, 0, state="lost", counterpart=str(uuid.uuid4()), last_seen=now)

    class GivenBack:
        async def call(self, counterpart, action, args, *, timeout):
            led.release_swarm_handle("hnd-000000000001", why="its worker", now=now)
            return {"lease_until": now + 900, "running": 0}

    monkeypatch.setattr(swarm_nodes, "exchange_of", lambda app: GivenBack())
    await swarm_nodes._renew(w.app, led.swarm(sid), now)
    assert led.swarm_nodes(sid)[0]["state"] == "lost"
    await swarm_nodes._renew(w.app, led.swarm(sid), now)
    assert led.swarm_nodes(sid)[0]["state"] == "free"
    assert led.assign_swarm_node(sid, "w2", "hnd-000000000002", per_agent=1, agents=2, now=now)[0] == "assigned"


async def test_an_answer_from_before_a_command_ran_does_not_free_its_node(tmp_path, monkeypatch):
    """The node answered `running: 0`; its worker then ran a command and gave the node back, while the look still
    waited for a silent node."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    led, now = _ledger(), w.clock()
    led.add_swarm_nodes(sid, led.swarm(sid)["job_id"], 2)
    assert led.assign_swarm_node(sid, "w1", "hnd-000000000001", per_agent=1, agents=2, now=now)[0] == "assigned"
    quick, silent = str(uuid.uuid4()), str(uuid.uuid4())
    led.update_swarm_node(sid, 0, state="assigned", counterpart=quick, last_seen=now - 60)
    led.update_swarm_node(sid, 1, state="free", counterpart=silent, last_seen=now)
    answered, given_back = asyncio.Event(), asyncio.Event()

    class OneSilent:
        async def call(self, counterpart, action, args, *, timeout):
            if counterpart == quick:
                answered.set()
                return {"lease_until": now + 900, "running": 0}
            await given_back.wait()
            raise TimeoutError

    monkeypatch.setattr(swarm_nodes, "exchange_of", lambda app: OneSilent())
    look = asyncio.create_task(swarm_nodes._renew(w.app, led.swarm(sid), now))
    await answered.wait()
    led.note_swarm_running(sid, 0, 1)
    assert led.release_swarm_handle("hnd-000000000001", why="its worker", now=now, node_state="draining", running=1)
    given_back.set()
    await look
    node = led.swarm_nodes(sid)[0]
    assert (node["state"], node["running"], node["last_seen"]) == ("draining", 1, now)
    assert led.assign_swarm_node(sid, "w2", "hnd-000000000002", per_agent=1, agents=2, now=now)[1]["idx"] == 1


async def test_a_look_that_was_slow_counts_no_node_second_twice(tmp_path, monkeypatch):
    """Its renewals took 10 s, and a worker's call accounted for the nodes meanwhile."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid, clock = (await _open(w, g)).swarm.swarm_id, w.clock
    led, began = _ledger(), clock()
    led.add_swarm_nodes(sid, led.swarm(sid)["job_id"], 1)
    led.update_swarm_node(sid, 0, state="free", acct_at=began)

    async def slow_renew(app, row, now):
        clock.advance(10)
        swarm_nodes.accrue(led, sid, clock())

    monkeypatch.setattr(swarm_nodes, "_renew", slow_renew)
    await swarm_nodes._tick_one(w.app, led.swarm(sid), began)
    swarm_nodes.accrue(led, sid, clock())
    assert led.swarm_nodes(sid)[0]["free_s"] == clock() - began


async def test_a_new_tokens_client_closes_the_old_ones_listener(monkeypatch):
    from hpc_bridge import exchange

    made: list = []

    class Client:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class Factory:
        def __init__(self, url, additional_headers=None, client_timeout=None) -> None:
            self.headers = additional_headers

        async def create_user_client(self, start_listener=True):
            made.append(Client())
            return made[-1]

    for name in ("academy", "academy.exchange", "academy.exchange.cloud"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    client_mod = types.ModuleType("academy.exchange.cloud.client")
    client_mod.HttpExchangeFactory = Factory
    client_mod.HttpExchangeTransport = type("HttpExchangeTransport", (), {"listen": None})   # what guard_listen wraps
    client_mod.DEFAULT_EXCHANGE_URL = exchange.DEFAULT_URL   # what needs_token compares
    client_mod.get_auth_headers = lambda method, **_kw: {}   # what guard_login replaces (in both modules)
    login_mod = types.ModuleType("academy.exchange.cloud.login")
    login_mod.get_auth_headers = client_mod.get_auth_headers
    monkeypatch.setitem(sys.modules, "academy.exchange.cloud.client", client_mod)
    monkeypatch.setitem(sys.modules, "academy.exchange.cloud.login", login_mod)
    ex = exchange.AcademyExchange("https://exchange.example.invalid/v1", "tok-1")
    first = await ex._user()
    ex.adopt_token("tok-2", time.time() + 48 * 3600)                           # another swarm's token
    second = await ex._user()
    await asyncio.gather(*ex._tasks)                                           # (it is closed behind the caller)
    assert second is not first and first.closed and not second.closed


# ---- 5. a counterpart id from the job's directory is checked with the counterpart ------------------------------------

async def test_a_counterpart_id_in_the_job_dir_is_taken_only_when_that_counterpart_says_so(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    w2 = new_server(w)                                                         # a restart while the job queued
    w.clock.advance(swarm_nodes.STALE_S + 1)
    made = {n.node: n for n in w.exchange.start(w, skip=(3,))}                 # node 3's counterpart never came up
    await swarm_nodes.tick(w2.app)                                             # 0, 1, 2 found in the job's dir
    by = {n["idx"]: n for n in _ledger().swarm_nodes(sid)}
    assert [by[i]["counterpart"] for i in (0, 1, 2)] == [made[i].id for i in (0, 1, 2)], by
    forged = Path(swarm_job(w)["script_path"]).parent / "counterparts" / "node3.json"
    for fake in (made[1].id, "6b1f0a52-9d3e-4f60-8a71-000000000003"):          # a worker's rewrite: its own node's id,
        forged.write_text(json.dumps({"node": 3, "host": "x", "counterpart": fake}) + "\n")   # or one no one answers
        await swarm_nodes.tick(w2.app)
        assert _ledger().swarm_nodes(sid)[3]["counterpart"] is None, fake      # never taken unconfirmed
    _reset_all(w)
