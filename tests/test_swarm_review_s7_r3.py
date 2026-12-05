"""Swarm review, slice 7, round 3: the adversarial review of round 2, each probe as a test that failed first.

1. (S1, the blocker) A counterpart's "started" message is read once: the read consumes it. What is read is kept at
   once, on its node's row (`said`: unconfirmed), and confirmed on each later look until that counterpart answers
   that it is this node of this swarm, or answers that it is not. A lost confirm answer, a read cut short by its
   timeout, or a restart never loses it: with the login shape out, renewals still begin.
2. (B1 × S1) A swarm heard only through the exchange (the login shape out: no listing) billed 0 while it ran. A
   confirmed counterpart proves its job started: the start is the earliest word of it — the counterpart's own start
   (it reports when it came up), until the scheduler's earlier stime is read; a later stime (a rerun) never moves it.
"""
from __future__ import annotations

import asyncio
import json

from tests.swarm_world import HOSTS, FakeExchange, new_server, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus
from tests.test_swarm_phase3 import _as, _clocked, _node_env, _open
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_review_s7_r2 import _login_out, _twenty_minutes

pytestmark = _phase3_marks


def _nodes(sid: str) -> list[dict]:
    from hpc_bridge.ledger import Ledger

    return Ledger.open().swarm_nodes(sid)


def _said(n: dict) -> list[dict]:
    return json.loads(n.get("said") or "[]")


async def _look(w, app=None) -> None:
    from hpc_bridge import swarm_nodes

    w.clock.advance(60)
    w.exchange.tick()
    await swarm_nodes.tick(app or w.app)


# ---- 1. (S1) nothing read is lost ------------------------------------------------------------------------------------

async def test_a_started_message_whose_confirm_answer_is_lost_is_kept_and_confirmed_later(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)                                      # no job directory, no listing: the mailbox only
    made = w.exchange.start(w, hosts=HOSTS[:2])
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.lose_answer.update(n.id for n in made)            # each one's first answer (its confirm) is lost
    await _look(w)
    assert w.exchange.boxes[box] == []                           # read: gone from the exchange…
    rows = _nodes(sid)
    assert [n.get("counterpart") for n in rows] == [None, None]
    assert sorted(s["counterpart"] for n in rows for s in _said(n)) == sorted(n.id for n in made)   # …kept here
    renews = await _twenty_minutes(w, w.app, sid)
    assert renews, "no lease renewed: the dead-man would end a healthy job"
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)
    assert all(not _said(n) for n in _nodes(sid))                # confirmed: nothing left unconfirmed
    assert swarm_job(w)["state"] == "RUNNING"


async def test_a_read_cut_short_by_its_timeout_keeps_what_it_had_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    async def one_then_hang(self, mailbox, keep):              # one message read, then the stream stalls
        if self.boxes.get(mailbox):
            keep(self.boxes[mailbox].pop(0))
        await asyncio.sleep(60)

    monkeypatch.setattr(FakeExchange, "read_started", one_then_hang)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)                                     # CALL_TIMEOUT_S 0.5: the read is cut short
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    made = w.exchange.start(w, hosts=HOSTS[:2])
    for _ in range(2):
        await _look(w)
    assert swarm_nodes.CALL_TIMEOUT_S == 0.5
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)


async def test_a_restarted_server_confirms_what_the_last_one_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    made = w.exchange.start(w, hosts=HOSTS[:2])
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.lose_answer.update(n.id for n in made)
    await _look(w)                                               # read and kept; the confirms lost
    assert w.exchange.boxes[box] == [] and all(n.get("counterpart") is None for n in _nodes(sid))
    w2 = new_server(w)                                           # the first server's process is gone
    w.clock.advance(swarm_nodes.STALE_S + 1)
    await _look(w2, w2.app)
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)


async def test_a_candidate_its_counterpart_disowns_is_dropped_and_the_real_one_taken(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    w.exchange.start(w, hosts=HOSTS[:2])
    n0, n1 = w.exchange.by_node(0), w.exchange.by_node(1)
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.boxes[box].insert(0, {**n1.started(), "node": 0})   # a message naming node 1's counterpart for node 0
    await _look(w)
    rows = _nodes(sid)
    assert [n["counterpart"] for n in rows] == [n0.id, n1.id]
    assert all(not _said(n) for n in rows)


# ---- 2. (B1 × S1) a swarm heard only through the exchange bills from its start ------------------------------------------

async def test_a_swarm_heard_only_through_the_exchange_bills_from_its_counterparts_start(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=4, walltime="02:00:00", dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)                                      # never a listing: no start time from the scheduler
    up = w.clock.t
    w.exchange.start(w, hosts=HOSTS[:4])
    await _look(w)
    first = await _as(w.app, COORD, "status", id=sid)
    assert Ledger.open().swarm(sid)["started_at"] == up          # the counterparts' own start, not the adoption's
    assert first.swarm.billed_node_hours > 0, first.notice       # never 0 with a node adopted
    for _ in range(89):                                          # 90 min of looks, the coordinator active
        await _look(w)
        st = await _as(w.app, COORD, "status", id=sid)
    assert swarm_job(w)["state"] == "RUNNING"
    assert st.swarm.billed_node_hours >= 4 * 1.5 - 0.01, st.swarm.billed_node_hours


async def test_the_schedulers_earlier_start_replaces_the_counterparts_and_a_later_one_never_does(tmp_path,
                                                                                                  monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    real = swarm_nodes._login_run
    _login_out(monkeypatch)
    up = w.clock.t
    w.exchange.start(w, hosts=HOSTS[:2])
    await _look(w)
    assert Ledger.open().swarm(sid)["started_at"] == up
    jid, early = str(swarm_job(w)["id"]), float(int(up) - 300)  # (qstat prints whole seconds)
    w.sched.set(jid, start_time=early)                           # PBS's stime: before the counterparts came up
    monkeypatch.setattr(swarm_nodes, "_login_run", real)         # the login node is back
    await _look(w)
    assert Ledger.open().swarm(sid)["started_at"] == early
    w.sched.set(jid, start_time=w.clock.t)                       # a rerun's start (`-r n` rules one out): later
    await _look(w)
    assert Ledger.open().swarm(sid)["started_at"] == early       # the bill never counts from the later one
