"""A swarm of several jobs, and nodes cut into slices (Wave 3C-2b; vault `Planned/Agent swarms.md`, `Modules/ledger.md`).

What it is: a swarm's envelope holds one or more jobs (`job` rows, source "swarm"), each with its own nodes
(`swarm_node`, by the job and the node's number in it), each node cut into one or more slices (`swarm_slice`, by the
swarm and a number of its own there): what a worker is given, by a handle. No tool asks for a second job or for a cut
yet, so these tests ask as hpc-bridge will: `swarm_sched.add_job`, and `ensure_job`'s own arguments.

- a ledger of 0.2.0 is split on opening, with nothing lost, once, and not under a server of that version that runs a
  swarm;
- two jobs of one swarm: each node is adopted for its own job, one job is cancelled and the other's work goes on, and
  whatever reads a swarm's job reads both;
- slices: one worker each, a hand-over that clears that slice alone, one write for the whole accounting.

The world is tests/swarm_world.py: real counterparts, a fake PBS, a fake exchange.
"""
from __future__ import annotations

import asyncio
import json
import random
import sqlite3
import subprocess
import sys
import threading
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from hpc_bridge import confirm, node_job, sched_channel, sched_jobs, swarm, swarm_nodes, swarm_sched, telemetry
from hpc_bridge import counterpart as cp
from hpc_bridge.ledger import Ledger, LedgerError, Owner, proc_start
from tests.swarm_world import BASH, pbs_world
from tests.test_swarm_phase2 import COORD, W1, W2, _fake_globus, _ledger
from tests.test_swarm_phase3 import W3, _as, _assign, _clocked, _node_env, _on, _open
from tests.test_swarm_telemetry import BUSY, _advertise, _asked, _on_telemetry, _post, _services

needs_bash = pytest.mark.skipif(BASH is None, reason="needs bash")

W4 = "conv-worker-0004"
BEFORE = Path(__file__).with_name("_ledger_0_2_0.sql")
OPEN, CLOSING, CLOSED, WAITING = (f"swm-00000000000{n}" for n in range(1, 5))


# ---- a ledger of 0.2.0 -----------------------------------------------------------------------------------------------

def _before(state: Path) -> dict[str, list[dict[str, Any]]]:
    """A state dir with the ledger of 0.2.0 (`_ledger_0_2_0.sql`: that version's own), and what is in it."""
    state.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(state / "ledger.sqlite3", isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("pragma journal_mode = wal")   # (as that version left it)
    con.executescript(BEFORE.read_text())
    return _all(con)


def _all(con: sqlite3.Connection) -> dict[str, list[dict[str, Any]]]:
    tables = [str(r[0]) for r in con.execute("select name from sqlite_master where type = 'table' and name not like "
                                             "'sqlite_%' order by name")]
    return {t: [dict(r) for r in con.execute(f"select * from {t} order by rowid")] for t in tables}


def test_a_ledger_of_0_2_0_is_split_into_nodes_and_slices_with_nothing_lost(tmp_path):
    was = _before(tmp_path)
    led = Ledger.open(tmp_path)
    now = _all(led._con)
    for table, rows in was.items():
        if table != "swarm_node":   # every other table as it was, but for the columns this version adds
            assert [{k: n[k] for k in w} for w, n in zip(rows, now[table], strict=True)] == rows, table
    assert len(was["swarm_node"]) == len(now["swarm_node"]) == len(now["swarm_slice"]) == 10
    up = {"free", "assigned", "draining"}
    for old in was["swarm_node"]:
        node = led.swarm_node(old["job_id"], old["idx"])
        cut = led.swarm_slice(old["swarm_id"], old["idx"])
        assert node is not None and cut is not None
        assert (node["swarm_id"], node["slices"], bool(node["lead"])) == (old["swarm_id"], 1, old["idx"] == 0)
        assert {k: node[k] for k in ("counterpart", "host", "last_seen", "said", "refused")} == {
            k: old[k] for k in ("counterpart", "host", "last_seen", "said", "refused")}
        assert node["state"] == ("up" if old["state"] in up else old["state"])
        assert cut["state"] == old["state"], old   # as an agent is told of it
        assert (cut["job_id"], cut["node_idx"], cut["slice_idx"], cut["fence"]) == (old["job_id"], old["idx"], 0, None)
        kept = ("handle", "worker", "running", "acct_at", "busy_s", "held_s", "free_s", "starting_s", "lost_s")
        assert {k: cut[k] for k in kept} == {k: old[k] for k in kept}, old
    # each swarm's start and stop are its job's
    for sw in was["swarm"]:
        for j in led.swarm_jobs(sw["id"]):
            assert [j[k] for k in ("started_at", "stop", "stop_at", "stop_step_at")] == [
                sw[k] for k in ("started_at", "stop", "stop_at", "stop_step_at")], sw["id"]
    assert [len(led.swarm_jobs(s)) for s in (OPEN, CLOSING, CLOSED, WAITING)] == [1, 1, 1, 0]
    # the handles in use are in use, and name the same node
    assert {h["handle"]: h["idx"] for h in led.swarm_handles(OPEN, live=True)} == {
        "hnd-000000000000": 0, "hnd-000000000001": 1, "hnd-000000000002": 2}
    assert led.ran_unnamed("hnd-000000000000") and not led.ran_unnamed("hnd-000000000001")
    led.close()


def test_the_split_is_made_once_whoever_opens_and_however_often(tmp_path):
    _before(tmp_path)
    ready, got, wrong = threading.Barrier(3), [], []

    def opens() -> None:
        try:
            ready.wait()
            led = Ledger.open(tmp_path)
            got.append(_all(led._con))
            led.close()
        except Exception as exc:  # noqa: BLE001 - shown below
            wrong.append(exc)

    them = [threading.Thread(target=opens) for _ in range(3)]
    for t in them:
        t.start()
    for t in them:
        t.join(30)
    assert not wrong and len(got) == 3 and got[0] == got[1] == got[2], wrong
    again = Ledger.open(tmp_path)
    assert _all(again._con) == got[0]
    assert "swarm_node_before" not in got[0]
    # and what was split takes this version's writes
    again.update_swarm_nodes(OPEN, {("job-000000000001", 0): {"last_seen": 5.0}}, {0: {"running": 1}})
    cut = again.swarm_slice(OPEN, 0)
    assert cut is not None and (cut["last_seen"], cut["running"]) == (5.0, 1)
    again.close()


@pytest.mark.parametrize("host", ["this one", "the name it had on another network"])
def test_a_ledger_that_an_earlier_server_runs_a_swarm_on_is_left_as_it_is(tmp_path, monkeypatch, host):
    """It reads the old table: split under it, its nodes would be renewed no more and would end the job. Nothing at all
    is changed in the ledger, and no connection to it is left open."""
    _before(tmp_path)
    server = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        con = sqlite3.connect(tmp_path / "ledger.sqlite3", isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("update swarm set owner_pid = ?, owner_start = ?, owner_host = ?", (
            server.pid, proc_start(server.pid), Owner.here().host if host == "this one" else host))
        made = "select type, name, sql from sqlite_master order by type, name"
        was, schema = _all(con), [tuple(r) for r in con.execute(made)]
        connect, theirs = sqlite3.connect, []
        with monkeypatch.context() as m:
            m.setattr(sqlite3, "connect", lambda *a, **kw: theirs.append(connect(*a, **kw)) or theirs[-1])
            with pytest.raises(LedgerError, match=f"process {server.pid}.*runs swarm {OPEN}.*end the swarm.*or restart"):
                Ledger.open(tmp_path)
        assert _all(con) == was and [tuple(r) for r in con.execute(made)] == schema
        assert len(theirs) == 1
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            theirs[0].execute("select 1")
    finally:
        server.kill()
        server.wait()
    led = Ledger.open(tmp_path)   # that session is gone: the swarm is this server's to take over
    assert len(led.swarm_slices(OPEN)) == 6
    led.close()


def test_an_earlier_server_left_open_can_start_and_take_over_no_swarm_on_a_split_ledger(tmp_path):
    """It would have the job submitted, or renew no node, and only then find its table gone. Its writes to `swarm` fail
    first, with words that say what to do; what it runs beside swarms goes on. This version's go on as ever."""
    _before(tmp_path)
    earlier = sqlite3.connect(tmp_path / "ledger.sqlite3", isolation_level=None)   # as 0.2.0 has it open
    led = Ledger.open(tmp_path)
    for sql in ("update swarm set owner_pid = 1, heartbeat = 5 where id = ?",
                "update swarm set job_id = 'submitting' where id = ?",
                "insert into swarm (id, created_at, coordinator, identity, terms, digest, state, requested_at) values "
                "(? || 'x', 1, 'c', 'i', '{}', 'd', 'requested', 1)"):
        with pytest.raises(sqlite3.OperationalError, match=r"newer_hpc_bridge\w+start_this_session_again"):
            earlier.execute(sql, (WAITING,))
    earlier.execute("update job set reason = 'read' where id = 'job-000000000001'")
    earlier.close()
    assert led.take_swarm(OPEN, Owner.here(), now=2e9, stale_s=1.0)      # its owner is gone
    led.update_swarm(OPEN, heartbeat=2e9)
    led.update_swarm(WAITING, job_id="submitting")                       # a word of the submit's, and no job's id
    assert [led.swarm_of_job(j) for j in ("submitting", "", "job-ffffffffffff")] == [None] * 3
    led.update_swarm(WAITING, job_id=None)
    again = Ledger.open(tmp_path)
    assert (again.swarm(OPEN) or {})["heartbeat"] == 2e9 and (again.swarm(WAITING) or {})["job_id"] is None
    again.close()
    led.close()


@needs_bash
async def test_a_worker_given_its_node_by_0_2_0_works_on_there(tmp_path, monkeypatch):
    """Its shell was never handed over by name: the first command after the split runs in it as it was. The next
    holder's hand-over names the slice, and clears it."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    h = (await _assign(w, sid, "w1")).handle

    async def no_hand_over(app: Any, handle: Any) -> None:
        """0.2.0 had none."""

    with monkeypatch.context() as m:
        m.setattr(swarm_nodes, "_take", no_hand_over)
        assert (await _on(w, W1, h, "export KEPT=yes")).phase == "complete"
    out = await _on(w, W1, h, "echo $KEPT")
    assert (out.phase, out.stdout.strip()) == ("complete", "yes"), out
    assert [a for a in _acts(w) if a[0] == "reset"] == []
    assert (await _as(w.app, W1, "cancel", id=h)).status == "down"
    h2 = (await _assign(w, sid, "w2")).handle
    out = await _on(w, W2, h2, "echo [$KEPT]")
    assert (out.phase, out.stdout.strip()) == ("complete", "[]"), out


# ---- a swarm of several jobs, in the fake world ----------------------------------------------------------------------

def _acts(w) -> list[tuple[str, dict]]:
    return [(action, args) for _node, action, args in w.exchange.calls]


def _row(sid: str) -> dict[str, Any]:
    row = _ledger().swarm(sid)
    assert row is not None
    return row


def _native(job_id: str) -> str:
    return str((_ledger().job(job_id) or {})["native_id"])


async def _swarm(tmp_path, monkeypatch, *, jobs: int = 2, slices: int = 1, start: bool = True) -> tuple[Any, str]:
    """An open swarm whose terms let it have `jobs` jobs of two nodes each at once, for four agents; its first job's
    nodes cut into `slices`, started where `start` says so."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    terms_for, ensure_job = swarm.terms_for, swarm_sched.ensure_job

    def terms(*a: Any, **kw: Any) -> Any:
        t = terms_for(*a, **kw)
        return t.model_copy(update={"agents": 4, "jobs": jobs, "cap": t.cap * jobs, "worst_case": t.worst_case * jobs})

    monkeypatch.setattr(swarm, "terms_for", terms)
    monkeypatch.setattr(swarm_sched, "ensure_job", lambda *a: ensure_job(*a, slices_per_node=slices))
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    if start:
        w.exchange.start(w, hosts=("n0", "n1"))
        await swarm_nodes.tick(w.app)
    return w, sid


async def _add(w, sid: str, *, start: bool = True, slices: int = 1) -> str:
    """One more job of the swarm: its id."""
    got = await swarm_sched.add_job(w.app, _row(sid), slices_per_node=slices)
    assert got.job is not None and got.reason is None, got
    if start:
        w.exchange.start(w, hosts=("m0", "m1"), native=_native(got.job.job_id).split(".")[0])
        await swarm_nodes.tick(w.app)
    return got.job.job_id


async def _given(w, sid: str, *who: str) -> dict[str, str]:
    """A handle for each agent, used once there (which binds it)."""
    got = {}
    for a in who:
        out = await _assign(w, sid, a)
        assert out.phase == "assigned", out
        got[a] = out.handle
        ran = await _on(w, a, out.handle, "hostname")
        assert ran.phase == "complete", ran
    return got


def _qdels(w) -> list[str]:
    return [a for c in w.sched.calls("qdel") for a in c if a and not a.startswith("-") and a != "qdel"]


@needs_bash
async def test_a_second_job_is_a_row_of_its_own_in_the_swarms_one_envelope(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)
    led = _ledger()
    rows = led.swarm_jobs(sid)
    assert [j["id"] for j in rows] == [j1, j2] and {j["envelope_id"] for j in rows} == {_row(sid)["envelope_id"]}
    assert {j["source"] for j in rows} == {"swarm"} and len({j["native_id"] for j in rows}) == 2
    assert {str((led.swarm_of_job(j) or {})["id"]) for j in (j1, j2)} == {sid}
    assert _row(sid)["job_id"] == j1                                     # the first stays the swarm's own column
    env = led.envelope(_row(sid)["envelope_id"])
    terms = json.loads(_row(sid)["terms"])
    held = sum(float(j["charged"] or 0) + float(j["committed"] or 0) for j in rows)
    assert env is not None and held == pytest.approx(terms["worst_case"]) and held <= env["cap"]
    more = await swarm_sched.add_job(w.app, _row(sid))                   # never more at once than the user confirmed
    assert more.job is None and "2 job(s) at once" in (more.notice or ""), more
    assert len(_ledger().swarm_jobs(sid)) == 2 and len(w.sched.calls("qsub")) == 2


@needs_bash
async def test_each_node_is_adopted_for_its_own_job(tmp_path, monkeypatch):
    """Both jobs have a node 0 and a node 1, and one mailbox: what a node program says counts for the job it names."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)                                              # the later job runs first

    def up(job: str) -> dict[int, str]:
        return {n["node_idx"]: n["host"] for n in _ledger().swarm_nodes(sid) if n["job_id"] == job and
                n["state"] == "up"}

    assert (up(j1), up(j2)) == ({}, {0: "m0", 1: "m1"})
    said = next(n for n in w.exchange.nodes.values() if n.host == "m0").started()
    w.exchange.post(_row(sid)["mailbox"], {**said, "job": j1})           # its message, with the other job's name
    await swarm_nodes.tick(w.app)
    assert up(j1) == {}
    w.exchange.start(w, hosts=("n0", "n1"))
    await swarm_nodes.tick(w.app)
    assert (up(j1), up(j2)) == ({0: "n0", 1: "n1"}, {0: "m0", 1: "m1"})
    whose = {n.id: n.job_id for n in w.exchange.nodes.values()}
    assert all(whose[n["counterpart"]] == n["job_id"] for n in _ledger().swarm_nodes(sid))


@needs_bash
@pytest.mark.parametrize("mode", ["abort", "drain"])
async def test_the_coordinator_ends_one_job_and_the_others_work_goes_on(tmp_path, monkeypatch, mode):
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3, W4)                          # slices 0 and 1 are job 1's, 2 and 3 job 2's
    at = {h["handle"]: h["job_id"] for h in _ledger().swarm_handles(sid, live=True)}
    assert [at[held[a]] for a in (W1, W2, W3, W4)] == [j1, j1, j2, j2]
    await _on(w, W1, held[W1], "export MINE=still")
    no = await _as(w.app, W3, "cancel", id=j2, mode=mode)                # a worker ends no job
    assert no.status == "refused" and _qdels(w) == [], no
    out = await _as(w.app, COORD, "cancel", id=j2, mode=mode)
    assert out.status in ("down", "draining") and out.id == j2 and "stays open" in (out.notice or ""), out
    for _ in range(4):
        w.clock.advance(cp.GRACE_S)
        w.exchange.tick()
        await swarm_nodes.tick(w.app)
    out = await _as(w.app, COORD, "cancel", id=j2, mode=mode)
    assert out.status == "down", out
    assert _native(j1) not in _qdels(w) and _row(sid)["state"] == "open"
    led = _ledger()
    assert [j["id"] for j in led.swarm_jobs(sid, left=True)] == [j1]
    assert {h["handle"] for h in led.swarm_handles(sid, live=True)} == {held[W1], held[W2]}
    assert (led.envelope(_row(sid)["envelope_id"]) or {})["state"] == "open"
    for a in (W3, W4):
        gone = await _on(w, a, held[a], "hostname")
        assert (gone.phase, gone.reason) == ("refused", "node_released"), gone
    ran = await _on(w, W1, held[W1], "echo $MINE")
    assert (ran.phase, ran.stdout.strip()) == ("complete", "still"), ran
    assert (await _on(w, W2, held[W2], "hostname")).phase == "complete"
    j3 = await _add(w, sid)                                              # its place is taken by another
    assert [j["id"] for j in _ledger().swarm_jobs(sid, left=True)] == [j1, j3]


@needs_bash
async def test_a_job_that_ends_by_itself_ends_its_own_nodes_and_the_last_ends_the_swarm(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3)
    w.sched.set(_native(j1).split(".")[0], state="COMPLETED", end_time=w.clock.t)   # the first job, not the last
    await swarm_nodes.tick(w.app)
    led = _ledger()
    assert _row(sid)["state"] == "open" and [j["id"] for j in led.swarm_jobs(sid, left=True)] == [j2]
    assert {n["job_id"] for n in led.swarm_nodes(sid) if n["state"] != "ended"} == {j2}
    assert (await _on(w, W3, held[W3], "hostname")).phase == "complete"
    assert (await _on(w, W1, held[W1], "hostname")).reason == "node_released"
    assert (led.envelope(_row(sid)["envelope_id"]) or {})["state"] == "open"
    w.sched.set(_native(j2).split(".")[0], state="COMPLETED", end_time=w.clock.t)
    await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "closed" and _ledger().swarm_handles(sid, live=True) == []
    assert (_ledger().envelope(_row(sid)["envelope_id"]) or {})["state"] == "closed"


@needs_bash
async def test_a_cancelled_job_that_no_qdel_reaches_is_ended_by_its_own_nodes(tmp_path, monkeypatch):
    """Its leases are renewed no more, though its swarm goes on: its dead-man switch ends it."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _add(w, sid)
    await _given(w, sid, W1, W2, W3)
    real = swarm_sched._login_run

    async def out_of_reach(app: Any, cmd: str, *a: Any, **kw: Any) -> Any:
        if "qdel" in cmd:
            raise TimeoutError("the login node is out of reach")
        return await real(app, cmd, *a, **kw)

    monkeypatch.setattr(swarm_sched, "_login_run", out_of_reach)
    await _as(w.app, COORD, "cancel", id=j2, mode="abort")
    dead_man_s = json.loads(_row(sid)["terms"])["dead_man_minutes"] * 60
    for _ in range(int(dead_man_s // 60) + 3):
        w.clock.advance(60)
        await _as(w.app, COORD, "status", id=sid)
        await swarm_nodes.tick(w.app)
        w.exchange.tick()
    ended = {n.host: n.stopped or n.winding is not None for n in w.exchange.nodes.values()}
    assert ended == {"n0": False, "n1": False, "m0": True, "m1": True}, ended
    assert _row(sid)["state"] == "open"


@needs_bash
async def test_a_job_that_ended_says_nothing_of_whether_the_others_are_heard(tmp_path, monkeypatch):
    """The second job runs, and none of its nodes is confirmed: this process's listener may be dead, whatever the first
    job's nodes said before they ended. Its client is rebuilt, once."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid, start=False)
    w.sched.set(_native(j1).split(".")[0], state="COMPLETED", end_time=w.clock.t)
    await swarm_nodes.tick(w.app)
    w.exchange.start(w, hosts=("m0", "m1"), native=_native(j2).split(".")[0], skip=(0, 1))
    await swarm_nodes.tick(w.app)
    assert w.exchange.reconnects == 0
    w.clock.advance(swarm_nodes.CONFIRM_GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    assert w.exchange.reconnects == 1
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    assert w.exchange.reconnects == 1


@needs_bash
async def test_a_job_that_has_just_started_is_not_as_old_as_one_that_ended(tmp_path, monkeypatch):
    """The first job ended with none of its nodes ever heard: how long ago it started is nothing to the second's."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid, start=False)
    w.exchange.start(w, hosts=("n0", "n1"), skip=(0, 1), native=_native(j1).split(".")[0])
    await swarm_nodes.tick(w.app)
    w.sched.set(_native(j1).split(".")[0], state="COMPLETED", end_time=w.clock.t)
    await swarm_nodes.tick(w.app)
    w.clock.advance(swarm_nodes.CONFIRM_GRACE_S + 1)
    w.exchange.start(w, hosts=("m0", "m1"), native=_native(j2).split(".")[0], skip=(0, 1))
    for _ in range(2):
        await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "open" and w.exchange.reconnects == 0


@needs_bash
async def test_status_never_says_unheard_for_the_nodes_of_a_job_that_is_being_ended(tmp_path, monkeypatch):
    """They are renewed no more on purpose; the other job's have not come up yet."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    await _add(w, sid, start=False)
    _no_login(monkeypatch)
    await _as(w.app, COORD, "cancel", id=j1, mode="abort")
    for _ in range(json.loads(_row(sid)["terms"])["dead_man_minutes"] + 2):
        w.clock.advance(60)
        await _as(w.app, COORD, "status", id=sid)
        await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert "heard none of its counterparts" not in (st.notice or ""), st.notice


@needs_bash
async def test_a_job_the_scheduler_refused_is_none_of_the_swarms(tmp_path, monkeypatch):
    """What it bills, how sure that is, the listing, and a node of 0.2.0, which names no job: as if it had never been
    asked for."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    j1 = _row(sid)["job_id"]
    w.sched.knob(refuse=True)
    got = await swarm_sched.add_job(w.app, _row(sid))
    assert got.job is None and "qsub refused it" in got.notice and "its other jobs go on" in got.notice, got
    [refused] = [j["id"] for j in _ledger().jobs() if j["state"] == "refused"]
    assert [j["id"] for j in _ledger().swarm_jobs(sid)] == [j1] and (_ledger().swarm_of_job(refused) or {})["id"] == sid
    w.exchange.start(w, hosts=("n0", "n1"))
    for n in w.exchange.nodes.values():
        status = n.status
        monkeypatch.setattr(n, "status", lambda status=status: {k: v for k, v in status().items() if k != "job"})
    await swarm_nodes.tick(w.app)
    assert {n["state"] for n in _ledger().swarm_nodes(sid)} == {"up"}
    w.clock.advance(1800)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.billed_basis != "worst_case" and st.swarm.billed_node_hours == pytest.approx(1.0, rel=0.05), st
    assert "jobs" not in (st.notice or "").split("node-hours billed")[1], st.notice
    [entry] = [e for e in (await _as(w.app, COORD, "status")).entries if e.id == sid]
    assert f"job {j1}," in (entry.command or "") and refused not in (entry.command or ""), entry


@needs_bash
async def test_a_jobs_script_is_for_the_scheduler_the_user_confirmed(tmp_path, monkeypatch):
    """Whatever the server takes its facility's to be as it is written."""
    w, sid = await _swarm(tmp_path, monkeypatch, start=False)
    said = {"job_id": "job-0123456789ab", "envelope_id": "env-1", "mailbox": str(uuid.uuid4()), "deadline_at": 2e9}
    text = swarm_sched.job_script(w.app, _row(sid), **said)
    assert "$PBS_NODEFILE" in text and "--scheduler pbs" in text
    monkeypatch.setattr(sched_jobs, "scheduler_of", lambda _app: "slurm")
    assert swarm_sched.job_script(w.app, _row(sid), **said) == text


def _no_login(monkeypatch) -> None:
    async def out_of_reach(app: Any, cmd: str, *a: Any, **kw: Any) -> Any:
        raise TimeoutError("the login node is out of reach")

    monkeypatch.setattr(swarm_sched, "_login_run", out_of_reach)


@needs_bash
async def test_what_a_cancelled_jobs_nodes_said_last_never_keeps_its_swarm_open(tmp_path, monkeypatch):
    """Its nodes are asked no more, so a command counted there is counted for ever: once everybody has left, the swarm
    ends all the same."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3)
    assert (await _on(w, W3, held[W3], "sleep 1", session_id="long", wait_s=0)).phase == "running"
    _no_login(monkeypatch)
    await _as(w.app, COORD, "cancel", id=j2, mode="abort")
    for _ in range(int(swarm_nodes.COORDINATOR_LAPSE_S // 60) + 3):
        w.clock.advance(60)
        await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "closing", _ledger().swarm_slices(sid)


@needs_bash
async def test_a_job_whose_qdel_fails_keeps_no_other_job_from_its_drain(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3)
    assert (await _on(w, W3, held[W3], "sleep 300", session_id="long", wait_s=0)).phase == "running"
    _no_login(monkeypatch)
    await _as(w.app, COORD, "cancel", id=j1, mode="abort")
    out = await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert out.status == "draining", out
    assert [(_ledger().job(j) or {})["stop"] for j in (j1, j2)] == ["qdel_due", "draining"]
    assert [args["sig"] for action, args in _acts(w) if action == "signal"] == ["TERM"] * 2   # job 2's two nodes


@needs_bash
async def test_a_job_whose_qdel_raises_keeps_no_other_job_from_its_end(tmp_path, monkeypatch):
    """An abort of the swarm: the first job's qdel gets no answer, the second's goes, and the answer says both. Where
    none could be sent, the caller is told why."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)
    real, out = swarm_sched._login_run, {_native(j1)}

    async def login(app: Any, cmd: str, *a: Any, **kw: Any) -> Any:
        if any(n in cmd for n in out):
            raise ConnectionError("the login node is out of reach")
        return await real(app, cmd, *a, **kw)

    monkeypatch.setattr(swarm_sched, "_login_run", login)
    said = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert said.status == "draining" and f"`qdel {_native(j1)}` could not be sent yet" in (said.notice or ""), said
    assert f"`qdel {_native(j2)}` sent" in (said.notice or "") and _qdels(w) == [_native(j2)], said
    assert (_ledger().job(j1) or {})["stop"] == "qdel_due"
    with pytest.raises(ConnectionError):
        await swarm_sched.end_job(w.app, sid, "again")                   # one job is left, and it is the one
    out.clear()
    await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "closed"


@needs_bash
async def test_a_job_cancelled_again_is_stopped_once(tmp_path, monkeypatch):
    """An agent asks again until it is down: one stop on record, or two where an abort overtakes a drain."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3)
    await _on(w, W3, held[W3], "sleep 300", session_id="long", wait_s=0)
    w.sched.knob(cancel_lag=4)
    for mode in ("drain", "drain", "abort", "abort", "abort"):
        await _as(w.app, COORD, "cancel", id=j2, mode=mode)
    asked = [json.loads(r[0])["drain"] for r in _ledger()._con.execute(
        "select data from event where kind = 'swarm.job_stop' order by rowid")]
    assert asked == [True, False]


@needs_bash
async def test_the_last_jobs_cancel_is_the_swarms(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    j1 = _row(sid)["job_id"]
    out = await _as(w.app, COORD, "cancel", id=j1, mode="abort")
    assert out.id == j1 and f"what is left of swarm {sid}" in (out.notice or ""), out
    await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "closed"


@needs_bash
async def test_whatever_reads_a_swarms_job_reads_both(tmp_path, monkeypatch):
    """status, a stop's question, the spend, the telemetry page, the services and a wait."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    _on_telemetry(w)
    j1 = _row(sid)["job_id"]
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3)
    for _ in range(3):   # half an hour, its coordinator there
        w.clock.advance(600)
        w.exchange.tick()
        await _as(w.app, COORD, "status", id=sid)
        await swarm_nodes.tick(w.app)
    for n in w.exchange.nodes.values():
        _post(w, n, BUSY)
        _advertise(w, n, f"on-{n.host}")
    await telemetry.read_once(w.app)
    await swarm_nodes.tick(w.app)

    st = await _as(w.app, COORD, "status", id=sid)
    assert [n.host for n in st.swarm.nodes] == ["n0", "n1", "m0", "m1"] and [n.node for n in st.swarm.nodes] == [0, 1, 2, 3]
    assert st.swarm.billed_node_hours == pytest.approx(4 * 0.5, rel=0.05), st.swarm   # four nodes, half an hour
    assert j2 in (st.notice or "") and j1 in (st.notice or ""), st.notice
    ask = await _as(w.app, COORD, "stop_endpoint")
    assert ask.status == "needs_confirmation" and [s.swarm_id for s in ask.swarms] == [sid], ask
    for j in (j1, j2):
        assert _native(j) in ask.model_dump_json(), ask
    spent = await _as(w.app, COORD, "status")
    active = {e.id: e for e in spent.entries if e.active}
    assert {sid, j1, j2} <= set(active) and active[sid].tasks == 4, spent
    assert j1 in (active[sid].command or "") and j2 in (active[sid].command or ""), active[sid]
    assert spent.session_spend == pytest.approx(2.0, rel=0.05), spent    # both jobs', once each
    page = await _asked(w, COORD, id=sid)
    assert {(n["holder"], n["host"], n.get("worker")) for n in page["nodes"]} == {
        (j1, "n0", W1), (j1, "n1", W2), (j2, "m0", W3), (j2, "m1", None)}, page
    assert {(h["id"], h["swarm"], h["billed"]) for h in page["holders"]} == {(j1, sid, 1.0), (j2, sid, 1.0)}, page
    alone = await _asked(w, COORD, id=j2)                                # a later job, by its own id
    assert {n["host"] for n in alone["nodes"]} == {"m0", "m1"}, alone
    all_said = json.dumps(await _services(w, COORD, id=sid))
    assert all(f"on-{h}" in all_said for h in ("n0", "n1", "m0", "m1")), all_said
    third = json.dumps(await _services(w, W3, id=held[W3]))              # W3's node is the second job's first
    assert "on-m0" in third and not any(f"on-{h}" in third for h in ("n0", "n1", "m1")), third
    mine = await _asked(w, W3, id=sid)
    assert [(n["host"], n["node"]) for n in mine["nodes"]] == [("m0", 2)], mine   # its number as status says it
    assert {n["host"]: n["node"] for n in page["nodes"]} == {"n0": 0, "n1": 1, "m0": 2, "m1": 3}, page

    end = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")      # and a stop ends both, each by its id
    for _ in range(3):
        await swarm_nodes.tick(w.app)
        end = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")
    assert {_native(j1), _native(j2)} <= set(_qdels(w)) and _row(sid)["state"] == "closed", end


@needs_bash
async def test_a_wait_for_a_swarm_sees_a_later_jobs_nodes_come_up(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _add(w, sid, start=False)
    wait = asyncio.create_task(_as(w.app, COORD, "wait_for", ids=[sid], timeout_s=20))
    await asyncio.sleep(0.2)
    assert not wait.done()
    w.exchange.start(w, hosts=("m0", "m1"), native=_native(j2).split(".")[0])
    await swarm_nodes.tick(w.app)
    out = await asyncio.wait_for(wait, 20)
    assert out.woke == [sid], out


@needs_bash
async def test_a_job_added_whose_submit_had_no_answer_is_settled_by_its_name(tmp_path, monkeypatch):
    """Its hold stays while it is undecided, the swarm's first job works on, and a look finds the job it is."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _lost_submit(w, sid, monkeypatch)
    assert (_ledger().job(j2) or {})["state"] == "submit_unknown" and _ledger().swarm_nodes(sid)[-1]["job_id"] != j2
    w.clock.advance(120)
    await swarm_nodes.tick(w.app)
    await swarm_nodes.tick(w.app)
    now = _ledger().job(j2) or {}
    assert now["native_id"] and now["state"] in ("queued", "running"), now
    assert len(w.sched.calls("qsub")) == 2 and _row(sid)["state"] == "open"
    assert [n["node_idx"] for n in _ledger().swarm_nodes(sid) if n["job_id"] == j2] == [0, 1]


async def _lost_submit(w, sid: str, monkeypatch) -> str:
    """A second job whose submit was never answered: its id."""
    real = node_job.submit

    async def lost(app: Any, job: Any) -> Any:
        got = await real(app, job)
        _ledger().update_job(job.job_id, native_id=None, state="submit_unknown")
        return replace(got, fate="unknown", native=None)

    with monkeypatch.context() as m:
        m.setattr(node_job, "submit", lost)
        got = await swarm_sched.add_job(w.app, _row(sid))
    assert got.job is not None, got
    return got.job.job_id


@needs_bash
async def test_a_swarm_that_closes_as_a_job_is_added_gets_none(tmp_path, monkeypatch):
    """`hpc-bridge close`, another process, between the last check and the reservation: the envelope is open until the
    first job is gone, and the job would be ended by nobody."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    w.sched.knob(cancel_lag=2)                                           # the first job is listed for a while yet
    real = swarm_sched._node_job

    def closed_first(*a: Any, **kw: Any) -> Any:
        assert confirm.close(sid, say=lambda _: None, run_login=lambda c: w.login.submit(c).result().stdout)
        return real(*a, **kw)

    monkeypatch.setattr(swarm_sched, "_node_job", closed_first)
    got = await swarm_sched.add_job(w.app, _row(sid))
    assert got.job is None and "is closing: it admits nothing more" in (got.notice or ""), got
    assert "go on" not in (got.notice or "") and len(w.sched.calls("qsub")) == 1, got
    for _ in range(4):
        await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "closed"


@needs_bash
async def test_a_close_names_a_job_whose_submit_had_no_answer(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _lost_submit(w, sid, monkeypatch)
    said: list[str] = []
    ok = confirm.close(sid, say=said.append, run_login=lambda c: w.login.submit(c).result().stdout)
    assert not ok and f"hpcb-{j2}" in said[0] and _native(_row(sid)["job_id"]) in said[0], said
    w.clock.advance(120)
    for _ in range(3):
        await swarm_nodes.tick(w.app)
    assert _native(j2) in _qdels(w) and _row(sid)["state"] == "closed"


@needs_bash
@pytest.mark.parametrize("left", ["one whose submit had no answer", "none"])
async def test_a_close_with_no_job_to_end_by_its_id_says_what_is_left(tmp_path, monkeypatch, left):
    """The first job has ended by itself. It is never said to be still on its way in."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _lost_submit(w, sid, monkeypatch)
    led = _ledger()
    led.finish_swarm_job(sid, _row(sid)["job_id"], reason="its job ended", budget_reason="its job ended", now=w.clock.t)
    led.update_job(_row(sid)["job_id"], state="done", ended_at=w.clock.t)
    if left == "none":
        led.update_job(j2, state="refused")                              # as a look settles a submit that never ran
    assert _row(sid)["state"] == "open"
    said: list[str] = []
    ok = confirm.close(sid, say=said.append, run_login=lambda c: w.login.submit(c).result().stdout)
    assert "still being submitted" not in said[0], said
    if left == "none":
        assert ok and "none of its jobs is left" in said[0], said
        assert (led.envelope(_row(sid)["envelope_id"]) or {})["state"] == "closed"
    else:
        assert not ok and f"hpcb-{j2}" in said[0] and _row(sid)["state"] == "closing", said
        w.clock.advance(120)
        for _ in range(3):
            await swarm_nodes.tick(w.app)
        assert _native(j2) in _qdels(w)
    assert _row(sid)["state"] == "closed"


@needs_bash
async def test_an_abort_as_a_drain_tells_the_commands_is_not_undone_by_it(tmp_path, monkeypatch):
    """The drain's TERM is on its way when the abort's qdel fails: the qdel stays owed, and the next look sends it."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _add(w, sid)
    held = await _given(w, sid, W1, W2, W3)
    for a in held:
        await _on(w, a, held[a], "sleep 300", session_id="long", wait_s=0)
    term, login, out = swarm_sched._term_all, swarm_sched._login_run, []

    async def no_qdel(app: Any, cmd: str, *a: Any, **kw: Any) -> Any:
        if "qdel" in cmd and out:
            raise TimeoutError("the login node is out of reach")
        return await login(app, cmd, *a, **kw)

    async def aborted_meanwhile(app: Any, row: Any, j: Any) -> None:
        await term(app, row, j)
        if not out:
            out.append(j["id"])
            await _as(w.app, COORD, "cancel", id=sid, mode="abort")
            out.append("sent")

    monkeypatch.setattr(swarm_sched, "_login_run", no_qdel)
    monkeypatch.setattr(swarm_sched, "_term_all", aborted_meanwhile)
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert len(out) == 2 and [(_ledger().job(j) or {})["stop"] for j in (_row(sid)["job_id"], j2)] == ["qdel_due"] * 2
    monkeypatch.setattr(swarm_sched, "_login_run", login)
    w.clock.advance(1)                                                   # well within the grace
    for _ in range(2):
        await swarm_nodes.tick(w.app)
    assert _row(sid)["state"] == "closed"


@needs_bash
@pytest.mark.parametrize("mode", ["abort", "drain"])
async def test_a_job_cancelled_before_its_id_was_known_gives_out_no_node(tmp_path, monkeypatch, mode):
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _given(w, sid, W1, W2)                                         # the first job's nodes are held
    j2 = await _lost_submit(w, sid, monkeypatch)
    await _as(w.app, COORD, "cancel", id=j2, mode=mode)
    w.clock.advance(120)
    await swarm_nodes._look_at_job(w.app, _row(sid), _ledger().job(j2) or {}, w.clock.t)
    assert _native(j2) and not [s for s in _ledger().swarm_slices(sid) if s["job_id"] == j2]   # it is being ended
    out = await _assign(w, sid, "w3")
    assert (out.phase, out.reason) == ("refused", "swarm_full"), out
    for _ in range(3):
        w.clock.advance(cp.GRACE_S)
        w.exchange.tick()
        await swarm_nodes.tick(w.app)
    assert _native(j2) in _qdels(w) and _row(sid)["state"] == "open"
    assert [s["state"] for s in _ledger().swarm_slices(sid)] == ["assigned"] * 2   # the first job's, held as before


@needs_bash
@pytest.mark.parametrize("qdel", ["taken", "failed"])
@pytest.mark.parametrize("what", ["the job", "the swarm"])
async def test_a_job_ended_while_its_submit_was_in_flight_is_said_to_be(tmp_path, monkeypatch, what, qdel):
    """Its answer says so, no node of it is given out, and its qdel goes once: the submit's own, or, where the scheduler
    did not take that one, the next look's."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    w.sched.knob(cancel_lag=3)                                           # both are listed for a while yet
    submit, scancel = sched_jobs._submit_script, sched_channel._scancel

    async def meanwhile(app: Any, job_id: str, *a: Any) -> Any:
        got = await submit(app, job_id, *a)
        await _as(w.app, COORD, "cancel", id=job_id if what == "the job" else sid, mode="abort")
        return got

    async def failed(_app: Any, natives: list[str], **_kw: Any) -> Any:
        return sched_channel.Cancelled(failed=dict.fromkeys(natives, "the server is busy"), text="HPCB_CANCEL_END")

    monkeypatch.setattr(sched_jobs, "_submit_script", meanwhile)
    monkeypatch.setattr(sched_channel, "_scancel", scancel if qdel == "taken" else failed)
    got = await swarm_sched.add_job(w.app, _row(sid))
    j2 = _ledger().swarm_jobs(sid)[-1]
    assert got.reason == ("cancelled" if what == "the job" else "closed") and got.job.job_id == j2["id"], got
    assert _native(j2["id"]) in got.notice and ("on its next look" in got.notice) == (qdel == "failed"), got.notice
    assert j2["stop"] == ("qdel_sent" if qdel == "taken" else "qdel_due") and j2["stop_at"] and j2["stop_step_at"] is (
        None if qdel == "failed" else j2["stop_step_at"])
    for _ in range(5):
        await swarm_nodes.tick(w.app)
        assert [n for n in _ledger().swarm_nodes(sid) if n["job_id"] == j2["id"]] == []
    assert _qdels(w).count(_native(j2["id"])) == 1
    assert _ledger().swarm_jobs(sid, left=True) == ([] if what == "the swarm" else [_ledger().job(_row(sid)["job_id"])])
    assert _row(sid)["state"] == ("open" if what == "the job" else "closed")


@needs_bash
async def test_a_job_cancelled_whose_submit_had_no_answer_is_said_to_be(tmp_path, monkeypatch):
    """Nobody knows its id, so nothing says that it was ended: its end stays owed, and a look that finds it sends it."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    real = node_job.submit

    async def lost(app: Any, job: Any) -> Any:
        got = await real(app, job)
        _ledger().update_job(job.job_id, native_id=None, state="submit_unknown")
        await _as(w.app, COORD, "cancel", id=job.job_id, mode="abort")
        return replace(got, fate="unknown", native=None, cancelled=sched_channel.Cancelled(text="HPCB_CANCEL_END"))

    with monkeypatch.context() as m:
        m.setattr(node_job, "submit", lost)
        got = await swarm_sched.add_job(w.app, _row(sid))
    assert got.reason == "cancelled" and f"hpcb-{got.job.job_id}" in got.notice and "ends it" in got.notice, got.notice
    assert (_ledger().job(got.job.job_id) or {})["stop"] == "qdel_due"
    w.clock.advance(120)
    for _ in range(3):
        await swarm_nodes.tick(w.app)
    assert _qdels(w) == [_native(got.job.job_id)] and _row(sid)["state"] == "open"


@needs_bash
async def test_a_job_cancelled_while_it_is_submitted_leaves_no_node_behind(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    real = sched_jobs.submit_reserved

    async def cancelled(app: Any, job_id: str, *a: Any, **kw: Any) -> Any:
        got = await real(app, job_id, *a, **kw)
        await _as(w.app, COORD, "cancel", id=job_id, mode="abort")
        await swarm_nodes.tick(w.app)
        return got

    monkeypatch.setattr(sched_jobs, "submit_reserved", cancelled)
    await swarm_sched.add_job(w.app, _row(sid))
    j2 = _ledger().swarm_jobs(sid)[-1]["id"]
    await swarm_nodes.tick(w.app)
    assert [j["id"] for j in _ledger().swarm_jobs(sid, left=True)] == [_row(sid)["job_id"]], _ledger().job(j2)
    assert _row(sid)["state"] == "open"


@needs_bash
async def test_a_swarm_whose_later_job_is_never_found_closes_once_nothing_of_it_can_run(tmp_path, monkeypatch):
    """The endpoint is gone for good, so neither job is read again: past the deadline and the walltime both are over,
    unconfirmed, and the swarm is closed, its words naming both."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    j2 = await _lost_submit(w, sid, monkeypatch)

    def gone(command: Any) -> Any:
        raise ConnectionError("the endpoint is gone")

    monkeypatch.setattr(w.login, "submit", gone)
    for _ in range(4):
        w.clock.advance(24 * 3600)
        await swarm_nodes.tick(w.app)
    row = _row(sid)
    assert row["state"] == "closed" and _ledger().swarm_jobs(sid, left=True) == [], row
    assert (_ledger().envelope(row["envelope_id"]) or {})["state"] == "closed"
    assert f"hpcb-{j2}" in row["close_reason"], row


# ---- slices ----------------------------------------------------------------------------------------------------------

@needs_bash
async def test_four_workers_share_two_nodes_and_one_given_back_leaves_the_others_alone(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    led = _ledger()
    assert [(s["node_idx"], s["slice_idx"], s["slice_id"]) for s in led.swarm_slices(sid)] == [
        (0, 0, 0), (0, 1, 1), (1, 0, 2), (1, 1, 3)]
    assert [n["slices"] for n in led.swarm_nodes(sid)] == [2, 2]
    held = await _given(w, sid, W1, W2, W3, W4)
    full = await _assign(w, sid, "conv-worker-0005")
    assert (full.phase, full.reason) == ("refused", "swarm_full"), full
    assert len({(await _on(w, a, held[a], "echo $TMPDIR")).stdout.strip() for a in held}) == 4
    for a in (W1, W2):
        await _on(w, a, held[a], f"export WHO={a}; echo {a} > $TMPDIR/mine")
    slow = await _on(w, W2, held[W2], "sleep 30 & echo $! ", session_id="other")
    assert slow.phase == "complete", slow

    del w.exchange.calls[:]
    out = await _as(w.app, W1, "cancel", id=held[W1], mode="abort")
    assert out.status == "down", out
    first = _ledger().swarm_slice(sid, 0)
    assert first is not None and (first["state"], first["handle"]) == ("free", None)
    resets = [args for action, args in _acts(w) if action == "reset"]
    assert resets and {a["slice"] for a in resets} == {0} and {a["fence"] for a in resets} == {held[W1]}, resets
    # its neighbour on the node: its shell, its files and its program as they were
    ran = await _on(w, W2, held[W2], "echo $WHO $(cat $TMPDIR/mine)")
    assert ran.stdout.split() == [W2, W2], ran
    alive = await _on(w, W2, held[W2], f"kill -0 {slow.stdout.strip()} && echo alive", session_id="other")
    assert "alive" in alive.stdout, alive
    # the next holder finds nothing of the last, and the last can do nothing there
    fifth = "conv-worker-0005"
    now = await _given(w, sid, fifth)
    took = [args for action, args in _acts(w) if action == "reset" and args.get("next_fence")]
    assert took[-1]["slice"] == 0 and took[-1]["next_fence"] == now[fifth], took
    ran = await _on(w, fifth, now[fifth], "echo [$WHO] $(ls $TMPDIR | wc -l)")
    assert ran.stdout.split() == ["[]", "0"], ran
    assert (await _on(w, W1, held[W1], "hostname")).reason == "node_released"
    for action, args in _acts(w):
        if action in ("run", "signal", "reset"):
            assert "slice" in args and args.get("fence"), (action, args)


@needs_bash
async def test_a_slice_whose_last_holder_is_not_cleared_runs_nothing_for_the_next(tmp_path, monkeypatch):
    """`not_cleared`: the slice is cleared once more and the command sent again; still not cleared, its agent is told
    that nothing ran, and its next try runs."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    h = (await _assign(w, sid, "w1")).handle
    node = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    act, tries = node.act, []

    def slow(action: str, args: dict) -> dict:
        if action == "run" and len(tries) < 3:
            tries.append(args)
            return {"refused": "not_cleared", "slice": args["slice"]}
        return act(action, args)

    monkeypatch.setattr(node, "act", slow)
    out = await _on(w, W1, h, "echo ran")
    assert (out.phase, out.reason, len(tries)) == ("refused", "node_not_ready", 3), out
    assert "Nothing was run" in (out.notice or ""), out
    assert (await _on(w, W1, h, "echo ran")).stdout.strip() == "ran"


@needs_bash
async def test_a_hand_over_whose_answer_was_lost_is_made_good_by_the_next_call(tmp_path, monkeypatch):
    """The counterpart has the new holder's name and the ledger not yet: `stale_fence` is answered, the name is read
    there, and the command runs, once."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    h = (await _assign(w, sid, "w1")).handle
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    w.exchange.lose_answer.add(n0.id)
    out = await _on(w, W1, h, "echo one >> $TMPDIR/log")
    assert out.phase == "no_answer" and "was not sent. Send it again" in (out.notice or ""), out
    out = await _on(w, W1, h, "echo two >> $TMPDIR/log; cat $TMPDIR/log")
    assert (out.phase, out.stdout.split()) == ("complete", ["two"]), out
    cut = _ledger().swarm_slice(sid, 0)
    assert cut is not None and cut["fence"] == h


@needs_bash
@pytest.mark.parametrize("mode", ["abort", "drain"])
async def test_a_slice_whose_reset_is_refused_is_given_to_nobody_until_one_clears_it(tmp_path, monkeypatch, mode):
    """A node that could not do it (its disk is full, say) says so in an answer. That is no word that nothing runs."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1, W2)
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    on = await _on(w, W1, held[W1], "trap '' TERM; echo up; while :; do sleep 0.1; done", wait_s=1)
    assert on.phase == "running", on
    act, full = n0.act, [True]
    monkeypatch.setattr(n0, "act", lambda action, args: {"refused": "OSError: No space left on device"} if (
        action == "reset" and full) else act(action, args))
    out = await _as(w.app, W1, "cancel", id=held[W1], mode=mode)
    assert out.status == "draining", out
    for _ in range(3):
        w.clock.advance(cp.GRACE_S)
        await swarm_nodes.tick(w.app)
        first = _ledger().swarm_slice(sid, 0) or {}
        assert (first["state"], n0.work()[0] > 0) == ("draining", True), first
        assert (await _assign(w, sid, "w3")).reason == "swarm_full"
    full.clear()
    await swarm_nodes.tick(w.app)
    assert (_ledger().swarm_slice(sid, 0) or {})["state"] == "free" and n0.work() == (0, 0)


@needs_bash
async def test_a_holders_name_that_could_not_be_read_back_is_not_taken_for_none(tmp_path, monkeypatch):
    """A call that names nobody is let in whoever holds the slice: none is sent, and the ledger keeps the name it has."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1)
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    n0.slices[0].fence = "hnd-another"
    act = n0.act
    monkeypatch.setattr(n0, "act", lambda action, args: {"refused": "OSError: Too many open files"} if (
        action == "status") else act(action, args))
    del w.exchange.calls[:]
    with pytest.raises(RuntimeError, match="Too many open files"):
        await swarm_nodes._to_holder(w.app, _ledger().swarm_slice(sid, 0) or {}, "reset", lambda: True)
    assert [args.get("fence") for action, args in _acts(w) if action == "reset"] == [held[W1]]
    assert (_ledger().swarm_slice(sid, 0) or {})["fence"] == held[W1]


@needs_bash
async def test_the_accounting_takes_a_row_as_it_finds_it(tmp_path, monkeypatch):
    """A draining slice has no holder to count for, and a node's cut that was never written is a whole node's."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    led, sent = w.app.ledger, []
    led.update_swarm_nodes(sid, {(_row(sid)["job_id"], 0): {"slices": 0}}, {0: {"state": "draining", "running": 1}})
    was = led.swarm_slice(sid, 0)
    led._con.set_trace_callback(sent.append)
    try:
        led.accrue_swarm(sid, float(was["acct_at"]) + 60)
    finally:
        led._con.set_trace_callback(None)
    assert led.swarm_slice(sid, 0)["busy_s"] == pytest.approx(float(was["busy_s"] or 0) + 60)
    assert [q for q in sent if q.startswith("update swarm_handle")] == []


@needs_bash
async def test_the_accounting_of_every_slice_is_one_write_and_a_renewal_one_more(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, slices=2)
    await _add(w, sid, slices=2)
    await _given(w, sid, W1, W2, W3)
    led, began = w.app.ledger, []
    led._con.set_trace_callback(lambda q: began.append(q) if q.lower().startswith("begin") else None)
    try:
        w.clock.advance(60)
        led.accrue_swarm(sid, w.clock.t)
        assert len(began) == 1, began
        del began[:]
        w.clock.advance(60)
        await swarm_nodes._renew(w.app, _row(sid), w.clock.t)
        assert len(began) <= 1, began                                    # eight slices on four nodes
    finally:
        led._con.set_trace_callback(None)
    rows = led.swarm_slices(sid)
    assert len(rows) == 8
    kinds = ("busy_s", "held_s", "free_s", "starting_s", "lost_s")
    by_node: dict[tuple[str, int], float] = {}
    for s in rows:   # the slices of a node share its seconds: together, the node's own
        by_node[s["job_id"], s["node_idx"]] = by_node.get((s["job_id"], s["node_idx"]), 0.0) + sum(
            float(s[k] or 0) for k in kinds)
    for (job, _i), secs in by_node.items():
        began_at = float((led.job(job) or {})["started_at"])
        assert secs == pytest.approx(max(s["acct_at"] for s in rows if s["job_id"] == job) - began_at, abs=1.0)


@needs_bash
async def test_a_slices_holder_is_shown_its_own_numbers_and_services_its_coordinator_all(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    _on_telemetry(w)
    held = await _given(w, sid, W1, W2)
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    w.clock.advance(60)
    _post(w, n0, {**BUSY, "custom_slices": [{"slice": 0, "custom": {"loss": 0.5}, "custom_age_s": 1.0},
                                            {"slice": 1, "custom": {"loss": 0.25}, "custom_age_s": 1.0}]})
    w.exchange.post(n0.mailbox, {
        **{k: v for k, v in n0.sample_event({}).items() if k != "period_s"}, "kind": "services", "fabric_host": "10.0.0.1",
        "services": [{"name": f"s{i}", "port": 8000 + i, "protocol": "http", "ready": True, "listening": True,
                      "loopback_only": False, "meta": {}, "slice": i} for i in (0, 1)]})
    await telemetry.read_once(w.app)
    whole = json.dumps(await _asked(w, COORD, id=sid))
    assert "slice0.loss" in whole and "slice1.loss" in whole, whole
    for who, i in ((W1, 0), (W2, 1)):
        mine = json.dumps(await _asked(w, who, id=sid))
        assert '"loss": ' + str((0.5, 0.25)[i]) in mine and "slice" not in mine.replace('"slice"', ""), mine
        assert str((0.25, 0.5)[i]) not in mine, mine
        assert [s["name"] for s in (await _services(w, who, id=held[who]))["services"]] == [f"s{i}"]
        # what one serves the swarm's others use: a worker may see its whole swarm's
        assert [s["name"] for s in (await _services(w, who, id=sid))["services"]] == ["s0", "s1"]


@needs_bash
async def test_two_first_commands_at_once_after_a_slow_clearing_both_run(tmp_path, monkeypatch):
    """What the last holder left is still there at the hand-over, so both commands are refused `not_cleared`: the slice
    is cleared once, and not again under the one that started first."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    h = (await _assign(w, sid, "w1")).handle
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    settled, asked, resets = n0.settled_work, [], []

    def slow_to_go(slice_idx=None, again=lambda: None):
        asked.append(slice_idx)
        return (1, 0) if len(asked) == 1 else settled(slice_idx, again)

    async def net(counterpart, action, args, *, timeout=10.0):
        if action == "reset":
            resets.append(args)
            if len(resets) == 3:   # (a second clearing would come late, over what runs by then)
                await asyncio.sleep(0.3)
        got = await asyncio.to_thread(w.exchange.nodes[counterpart].act, action, dict(args))
        await asyncio.sleep(0.05)
        return got

    monkeypatch.setattr(n0, "settled_work", slow_to_go)
    monkeypatch.setattr(w.exchange, "call", net)
    a, b = await asyncio.gather(*(_on(w, W1, h, f"sleep 0.6; echo {s}", session_id=s, wait_s=5) for s in ("a", "b")))
    assert (a.phase, a.stdout.strip(), b.phase, b.stdout.strip()) == ("complete", "a", "complete", "b"), (a, b)
    assert len(resets) == 2, resets                                      # the hand-over, and one clearing


@needs_bash
async def test_a_command_that_waits_for_a_clearing_never_starts_once_its_node_is_given_back(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    h = (await _assign(w, sid, "w1")).handle
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    settled, asked, clearing = n0.settled_work, [], asyncio.Event()

    def slow_to_go(slice_idx=None, again=lambda: None):
        asked.append(slice_idx)
        return (1, 0) if len(asked) == 1 else settled(slice_idx, again)

    async def net(counterpart, action, args, *, timeout=10.0):
        got = await asyncio.to_thread(w.exchange.nodes[counterpart].act, action, dict(args))
        if action == "reset" and "next_fence" not in args and not clearing.is_set():
            clearing.set()
            await asyncio.sleep(0.5)                                     # its answer takes its time
        return got

    monkeypatch.setattr(n0, "settled_work", slow_to_go)
    monkeypatch.setattr(w.exchange, "call", net)
    both = [asyncio.ensure_future(_on(w, W1, h, "sleep 5", session_id=s, wait_s=0)) for s in ("a", "b")]
    await clearing.wait()
    assert (await _as(w.app, COORD, "cancel", id=h, mode="abort")).status == "down"
    assert [out.reason for out in await asyncio.gather(*both)] == ["node_released"] * 2
    assert n0.commands == {}


@needs_bash
async def test_a_slice_given_back_unused_is_told_nothing(tmp_path, monkeypatch):
    """The first holder of a slice has no name there until its first command: a reset that names nobody would be let
    in whenever it came, over the next holder's work too."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    h = (await _assign(w, sid, "w1")).handle
    del w.exchange.calls[:]
    out = await _as(w.app, W1, "cancel", id=h)
    assert out.status == "down" and "can be given again" in (out.notice or ""), out
    assert [a for a, _ in _acts(w) if a in ("reset", "signal", "run")] == []
    now = await _given(w, sid, W2)
    assert (await _on(w, W2, now[W2], "echo mine")).stdout.strip() == "mine"


@needs_bash
@pytest.mark.parametrize("slices", [1, 2])
async def test_a_command_is_read_by_the_holder_that_sent_it_alone(tmp_path, monkeypatch, slices):
    """The numbers of a node's commands go on from holder to holder, and from slice to slice."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=slices)
    first = (await _assign(w, sid, "w1")).handle
    ran = await _on(w, W1, first, "sleep 0.3; echo PRIVATE", wait_s=0)
    number = ran.task_id.partition(".")[2]
    assert (await _as(w.app, W1, "poll_task", task_id=ran.task_id, wait=5)).stdout.strip() == "PRIVATE"
    beside = await _given(w, sid, W2) if slices > 1 else {}
    await _as(w.app, W1, "cancel", id=first)
    after = (await _assign(w, sid, "w3")).handle
    assert after and _ledger().swarm_handle(after)["idx"] == 0
    await _on(w, W3, after, "true")
    for who, h in {**beside, W3: after}.items():
        out = await _as(w.app, who, "poll_task", task_id=f"{h}.{number}")
        assert (out.phase, out.reason) == ("refused", "unknown_node") and "PRIVATE" not in out.model_dump_json(), out


@needs_bash
async def test_a_command_whose_answer_was_lost_is_read_by_the_number_its_session_gives(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    h = (await _assign(w, sid, "w1")).handle
    await _on(w, W1, h, "true")
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")
    w.exchange.lose_answer.add(n0.id)
    assert (await _on(w, W1, h, "sleep 1; echo late")).phase == "no_answer"
    busy = await _on(w, W1, h, "echo other")
    assert busy.reason == "busy_session", busy
    task = (busy.notice or "").split('poll_task("')[1].split('"')[0]
    assert (await _as(w.app, W1, "poll_task", task_id=task, wait=10)).stdout.strip() == "late"


@needs_bash
async def test_the_last_holders_services_are_never_the_next_ones(tmp_path, monkeypatch):
    """A list that the node said before the next holder's first command is of the last holder's programs."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, slices=2)
    _on_telemetry(w)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    n0 = next(n for n in w.exchange.nodes.values() if n.host == "n0")

    async def says(*names: str) -> None:
        w.clock.advance(20)
        w.exchange.post(n0.mailbox, {
            **{k: v for k, v in n0.sample_event({}).items() if k != "period_s"}, "kind": "services",
            "fabric_host": "10.0.0.1", "services": [
                {"name": n, "port": 8000 + i, "protocol": "http", "ready": True, "listening": True,
                 "loopback_only": False, "meta": {}, "slice": i} for i, n in enumerate(names) if n]})
        await telemetry.read_once(w.app)
        w.clock.advance(5)

    async def seen(who: str, h: str) -> list[list[str]]:
        page = await _asked(w, who, id=h)
        return [[s["name"] for s in (await _services(w, who, id=h)).get("services") or []],
                [s["name"] for x in page.get("holders") or [] for s in x.get("services") or []]]

    held = await _given(w, sid, W1, W2)
    for who in (W1, W2):
        await _on(w, who, held[who], "true")
    w.clock.advance(20)
    _post(w, n0, BUSY)
    await says("of-w1", "of-w2")
    assert await seen(W1, held[W1]) == [["of-w1"], ["of-w1"]]            # its own slice's, on the page too
    assert await seen(W2, held[W2]) == [["of-w2"], ["of-w2"]]
    await _as(w.app, W1, "cancel", id=held[W1], mode="abort")
    now = (await _assign(w, sid, "w3")).handle
    assert await seen(W3, now) == [[], []]
    await _on(w, W3, now, "true")
    assert await seen(W3, now) == [[], []]
    _post(w, n0, BUSY)
    await says("of-w3", "of-w2")
    assert await seen(W3, now) == [["of-w3"], ["of-w3"]]


# ---- stops beside work, in every order -------------------------------------------------------------------------------

@needs_bash
@pytest.mark.slow
@pytest.mark.parametrize("seed", range(6))
async def test_whatever_the_order_no_other_job_is_ended_and_nothing_is_left_held(tmp_path, monkeypatch, seed):
    """Jobs added, cancelled, ended by themselves and by the scheduler, beside workers that take slices, run and give
    them back, some of it at once. After each step: only a job asked to end got a qdel, a live handle is on a job that
    is left, the envelope is open while the swarm is. At the end: closed, no handle, no hold."""
    pick = random.Random(seed)
    w, sid = await _swarm(tmp_path, monkeypatch, slices=2)
    workers, held = [W1, W2, W3, W4], {}
    ended: set[str] = set()

    async def give(a: str) -> None:
        out = await _assign(w, sid, a)
        if out.phase == "assigned":
            held[a] = out.handle

    async def run(a: str) -> None:
        if a in held:
            out = await _on(w, a, held[a], "hostname")
            assert out.phase in ("complete", "refused", "failed", "cold_start"), out

    async def back(a: str) -> None:
        if a in held:
            await _as(w.app, a, "cancel", id=held.pop(a), mode=pick.choice(["abort", "drain"]))

    async def add(_a: str) -> None:
        if _row(sid)["state"] == "open" and len(_ledger().swarm_jobs(sid, left=True)) < 2:
            got = await swarm_sched.add_job(w.app, _row(sid), slices_per_node=2)
            if got.job is not None and got.reason is None:
                k = len(ended) + len(_ledger().swarm_jobs(sid))
                w.exchange.start(w, hosts=(f"x{k}a", f"x{k}b"), native=_native(got.job.job_id).split(".")[0])

    def others() -> list[dict[str, Any]]:
        left = _ledger().swarm_jobs(sid, left=True)
        return left[: max(0, len(left) - 1)] if pick.random() < 0.5 else left[1:]

    async def stop(_a: str) -> None:
        for j in others():
            ended.add(j["id"])
            await _as(w.app, COORD, "cancel", id=j["id"], mode=pick.choice(["abort", "drain"]))

    async def dies(_a: str) -> None:
        for j in others():
            ended.add(j["id"])
            w.sched.set(_native(j["id"]).split(".")[0], state="COMPLETED", end_time=w.clock.t)

    async def tick(_a: str) -> None:
        w.clock.advance(pick.choice([1, 30, cp.GRACE_S]))
        w.exchange.tick()
        await swarm_nodes.tick(w.app)

    steps = [give, give, run, run, back, add, stop, dies, tick, tick]
    for _ in range(18):
        these = [pick.choice(steps)(pick.choice(workers)) for _ in range(pick.choice([1, 1, 2]))]
        await asyncio.gather(*these)
        led = _ledger()
        natives = {_native(j) for j in ended}
        assert set(_qdels(w)) <= natives, (seed, _qdels(w), natives)
        if _row(sid)["state"] == "open":
            left = {j["id"] for j in led.swarm_jobs(sid, left=True)}
            assert left and {h["job_id"] for h in led.swarm_handles(sid, live=True)} <= left, seed
            assert (led.envelope(_row(sid)["envelope_id"]) or {})["state"] == "open", seed
        led.close()
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    for _ in range(3):
        await swarm_nodes.tick(w.app)
    led = _ledger()
    assert _row(sid)["state"] == "closed" and led.swarm_handles(sid, live=True) == [], seed
    assert led.swarm_jobs(sid, left=True) == [] and {n["state"] for n in led.swarm_nodes(sid)} <= {"ended"}, seed
    assert (led.envelope(_row(sid)["envelope_id"]) or {})["state"] == "closed", seed
    assert all(float(j["committed"] or 0) >= 0 for j in led.swarm_jobs(sid)), seed
