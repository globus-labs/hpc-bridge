"""The ledger review of 2026-12-20 (RV4): F1 and F3, test-first.

- F1: a process the OS handed a dead lease holder's pid (a restarted container replays its pids, under the same
  hostname) is ANOTHER owner. It takes the lease over as any new server does (the holder gone), and the row then
  carries its own start. Before: the refresh branch matched host and pid only and kept the dead process's start, so a
  third server read the live holder as gone and took its lease; `heartbeat` and `reserve` matched host and pid only
  too.
- A holder proved gone under this host's own name is taken over at once, its batch and its swarm alike; one that may
  still run, or whose pid proves nothing here, never is before its heartbeat is stale.
- F3: `reserve` reads its holders' liveness BEFORE its write transaction (`holder_alive` may run `ps`, 0.04-0.4 s each
  on macOS; inside BEGIN IMMEDIATE it held every other server's write past its busy timeout), and a write that waits
  out the busy timeout is a `LedgerBusy`, a `LedgerError` the callers' handlers know — never a bare
  `sqlite3.OperationalError`. The stop path's own steps (pause every batch, retire the config) do not swallow it:
  admission must have stopped before anything is released.

Synthetic data only: every state dir is a fresh tmp dir, hosts, pids, starts and ids are made up, and pids are judged
alive or dead through the ledger's seams (`pid_alive`, `proc_start`), never the OS.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import ledger as L
from hpc_bridge.ledger import Ledger, Owner

EID = "fake-eid-0001"
UEC = "uec-rv4"
T0 = 1_000_000.0

A = Owner("host-1", 4242, "linux:100")    # the holder that died
B = Owner("host-1", 4242, "linux:200")    # handed A's pid: the same host and pid, another process
C = Owner("host-1", 5151, "linux:300")    # a third server on the same ledger


def _ledger(tmp_path: Path, *, alive: dict[int, str] | None = None) -> Ledger:
    """A ledger whose live pids and their starts are `alive` (pid → start): 4242 is B's now, 5151 is C's."""
    live = {4242: B.started, 5151: C.started} if alive is None else alive
    led = Ledger.open(tmp_path / "state")
    led.pid_alive = lambda pid: pid in live
    led.proc_start = lambda pid: live.get(pid)
    return led


def _add(led: Ledger, bid: str, owner: Owner, *, n: int = 4, capacity: int = 4, now: float = T0,
         walltime: float = 600.0) -> str:
    led.add_batch(bid, command="echo {x}", rows=[{"x": i} for i in range(n)], task_walltime_s=walltime,
                  capacity=capacity, results_dir="/scratch/synthetic/" + bid, idempotent=True, endpoint_id=EID,
                  uec_hash=UEC, session_id="sess-" + bid, owner=owner, now=now)
    return bid


def _swarm(led: Ledger, sid: str, owner: Owner) -> str:
    led.ask_swarm(sid, facility="fac-x", endpoint_id=EID, root_id=None, coordinator="agent-1", identity="ident-1",
                  terms={"deadline_hours": 2}, digest="d1", owner=owner, now=T0)
    led.update_swarm(sid, heartbeat=T0)
    return sid


def _events(led: Ledger, kind: str) -> list[dict]:
    return [json.loads(r[0]) for r in led._con.execute("select data from event where kind = ?", (kind,))]


# ---- F1: a pid handed on is another owner --------------------------------------------------------------------------

def test_f1_a_process_handed_the_holders_pid_takes_the_lease_over_and_records_its_own_start(tmp_path):
    led = _ledger(tmp_path)
    bid = _add(led, "batch-rv4f1-0001", A)
    # A is provably gone (its pid runs another start): B takes the lease over at once, recorded as a takeover
    lease = led.take_lease(bid, B, now=T0 + 10)
    assert lease.ok
    assert led.batch(bid)["owner_start"] == B.started, "the row kept the dead process's start"
    assert _events(led, "batch.lease") == [{"from": str(A), "to": str(B)}]
    # B is alive and holds the lease: C never takes it over, however old B's heartbeat
    assert led.holder_alive(led.holder(bid).holder)
    assert not led.take_lease(bid, C, now=T0 + 10 * L.LEASE_STALE_S).ok
    assert len(led.reserve(bid, B, 1, uec_hash=UEC, now=T0 + 40)) == 1


def test_f1_heartbeat_and_reserve_match_the_holders_start(tmp_path):
    """B never took A's lease: its heartbeat refreshes nothing (nobody would ever see A's lease stale) and its reserve
    admits nothing."""
    led = _ledger(tmp_path)
    bid = _add(led, "batch-rv4f1-0002", A)
    assert not led.heartbeat(bid, B), "another process's heartbeat refreshed A's lease"
    with pytest.raises(L.NotLeaseHolder):
        led.reserve(bid, B, 1, uec_hash=UEC, now=T0 + 1)
    # the holder itself still heartbeats and admits; a holder recorded with no start is judged by host and pid
    assert led.heartbeat(bid, A)
    assert len(led.reserve(bid, A, 1, uec_hash=UEC, now=T0 + 1)) == 1
    nostart = _add(led, "batch-rv4f1-0003", Owner("host-1", 4242))
    assert led.heartbeat(nostart, B)
    assert led.take_lease(nostart, B, now=T0 + 1).ok
    assert led.batch(nostart)["owner_start"] == B.started


def test_f1_a_swarm_is_taken_over_not_refreshed_by_a_process_handed_its_owners_pid(tmp_path):
    led = _ledger(tmp_path)
    sid = _swarm(led, "swm-rv4f1000001", A)
    assert led.take_swarm(sid, B, now=T0 + 10, stale_s=60.0)
    assert led.swarm(sid)["owner_start"] == B.started
    assert _events(led, "swarm.takeover") == [{"pid": 4242}]


# ---- a holder proved gone is taken over at once; any other keeps the wait ------------------------------------------

STALE = L.LEASE_STALE_S   # the period both are asked with here
DEAD = Owner("host-1", 6161, "linux:400")          # its pid is no process now
HANDED_ON = Owner("host-1", 5151, "linux:250")     # its pid is C's process now


@pytest.mark.parametrize("held", [DEAD, HANDED_ON, A], ids=["dead", "pid-handed-on", "callers-own-pid"])
def test_a_holder_proved_gone_on_this_host_is_taken_over_at_once(tmp_path, held):
    """A restarted server had waited 30 s for its batches and 180 s for its swarms, though the process before it was
    known to be gone. `lease_open` says what `take_lease` then does."""
    led = _ledger(tmp_path)
    bid, sid = _add(led, "batch-gone-0001", held), _swarm(led, "swm-gone00000001", held)
    assert led.lease_open(bid, B, now=T0 + 1)
    assert led.take_lease(bid, B, now=T0 + 1).ok
    assert led.take_swarm(sid, B, now=T0 + 1, stale_s=STALE)
    assert led.holder(bid).holder.same_as(B.host, B.pid, B.started)
    # and of two servers that start at once the second finds the first alive
    assert not led.take_lease(bid, C, now=T0 + 1).ok and not led.take_swarm(sid, C, now=T0 + 1, stale_s=STALE)


@pytest.mark.parametrize(("held", "taken_when_stale"), [
    (C, False),                                            # it runs: never
    (Owner("host-1", 5151), False),                        # its pid runs, and no start is on record to tell it by
    (Owner("host-2", DEAD.pid, DEAD.started), True),       # no such process here — but it ran under another name
    (Owner("host-1.pidns-4026532345", DEAD.pid, DEAD.started), True),   # a container on this host's network
    (Owner("host-1", 0), True),                            # no pid on record
], ids=["live", "live-no-start", "another-host", "another-pid-namespace", "no-pid"])
def test_a_holder_not_proved_gone_keeps_its_whole_period(tmp_path, held, taken_when_stale):
    led = _ledger(tmp_path)
    bid, sid = _add(led, "batch-wait-0001", held), _swarm(led, "swm-wait00000001", held)
    for at in (T0 + 1, T0 + STALE):
        assert not led.lease_open(bid, B, now=at)
        got = led.take_lease(bid, B, now=at)
        assert (got.ok, got.holder, got.heartbeat) == (False, held, T0)
        assert not led.take_swarm(sid, B, now=at, stale_s=STALE)
    at = T0 + STALE + 1
    assert led.lease_open(bid, B, now=at) is taken_when_stale
    assert led.take_lease(bid, B, now=at).ok is taken_when_stale
    assert led.take_swarm(sid, B, now=at, stale_s=STALE) is taken_when_stale


def test_a_dead_servers_swarm_with_its_submit_on_the_way_keeps_its_whole_period(tmp_path):
    """The qsub a server sent last may reach the scheduler after the server died: whoever takes the swarm over looks for
    the job by its name and closes the swarm when none is listed (`swarm_sched.settle_claim`)."""
    led = _ledger(tmp_path)
    sid = _swarm(led, "swm-submit000001", DEAD)
    led.update_swarm(sid, job_id="submitting")
    assert not led.take_swarm(sid, B, now=T0 + STALE, stale_s=STALE)
    assert led.take_swarm(sid, B, now=T0 + STALE + 1, stale_s=STALE)


def test_a_look_at_a_live_holder_takes_no_write_lock(tmp_path):
    """Every server looks at every live holder on each tick, and the look may run `ps`: under the write lock it held up
    every other server's write (F3)."""
    led = _ledger(tmp_path)
    bid, sid = _add(led, "batch-look-0001", C), _swarm(led, "swm-look00000001", C)
    said: list[str] = []
    led._con.set_trace_callback(said.append)
    assert not led.take_lease(bid, B, now=T0 + 1).ok and not led.take_swarm(sid, B, now=T0 + 1, stale_s=STALE)
    led._con.set_trace_callback(None)
    assert said and not [s for s in said if s.startswith("begin")], said


def test_f1_the_swarm_code_judges_its_owner_by_the_same_rule():
    """`swarm_sched._owner_is_me` (whose mailbox a server reads, whose stalled submit it settles) agrees with
    `take_swarm`: a process handed the owner's pid does not own the swarm until it takes it over."""
    from hpc_bridge import swarm_sched

    def row(o: Owner) -> dict:
        return {"owner_host": o.host, "owner_pid": o.pid, "owner_start": o.started}

    app = SimpleNamespace(batch_owner=B)
    assert not swarm_sched._owner_is_me(app, row(A))
    assert swarm_sched._owner_is_me(app, row(B))
    assert swarm_sched._owner_is_me(app, row(Owner("host-1", 4242)))      # no start on record: host and pid
    assert not swarm_sched._owner_is_me(app, row(C))


# ---- F3: liveness read outside the write lock; a lock wait past the timeout is a LedgerError -----------------------

def test_f3_reserve_reads_its_holders_liveness_before_its_write_transaction(tmp_path):
    """Every holder `reserve` judges — the lease holders of the batches admitting on the block, the servers that sent
    rows still out on it, and a batch's own rows sent by another server — is read before BEGIN IMMEDIATE (`ps` on
    macOS), and the admission is the one the window allows."""
    me, p1, p2, sender = (Owner("host-1", pid, f"linux:{pid}") for pid in (1001, 2002, 3003, 4004))
    live = {o.pid: o.started for o in (me, p1, p2, sender)}
    led = _ledger(tmp_path, alive=live)
    led.learn_workers(EID, UEC, "job-1", 9)                     # a window of 8
    mine = _add(led, "batch-rv4f3-mine", me, n=8, capacity=8)
    for bid, o in (("batch-rv4f3-p1", p1), ("batch-rv4f3-p2", p2)):
        _add(led, bid, o, n=8, capacity=8)
        assert len(led.reserve(bid, o, 2, uec_hash=UEC, now=T0, block_job="job-1")) == 2
    # one row of mine is out, sent by another (live) server; one of p1's was presumed lost on the block in front
    assert len(led.reserve(mine, me, 1, uec_hash=UEC, now=T0, block_job="job-1")) == 1
    led._con.execute("update task set sent_pid = ?, sent_start = ? where batch_id = ? and state = 'in_flight'",
                     (sender.pid, sender.started, mine))
    led.settle("batch-rv4f3-p1", 0, 1, "presumed_lost", sent_job="job-1")
    calls: list[tuple[int, bool]] = []

    def start(pid: int) -> str | None:
        calls.append((pid, led._con.in_transaction))
        return live.get(pid)

    led.proc_start = start
    later = T0 + 600 + L.HOLD_MARGIN_S + 1                       # past every row's walltime: liveness decides
    got = led.reserve(mine, me, 8, uec_hash=UEC, now=later, block_job="job-1")
    assert {pid for pid, _ in calls} >= {p1.pid, p2.pid, sender.pid}, calls
    assert [c for c in calls if c[1]] == [], f"proc_start ran inside the write transaction: {calls}"
    # p1: 1 in flight + 1 presumed lost on job-1, p2: 2, mine: 1 → 5 of 8 held; 3 more admitted
    assert len(got) == 3


def test_f3_a_holder_that_appears_after_the_liveness_read_is_still_judged(tmp_path, monkeypatch):
    """The read before the transaction is a cache, never the only word: a holder it did not see (a batch another
    server added in between) is judged inside, as before."""
    me, p1 = Owner("host-1", 1001, "linux:1001"), Owner("host-1", 2002, "linux:2002")
    led = _ledger(tmp_path, alive={me.pid: me.started})          # p1 reads as gone
    led.learn_workers(EID, UEC, "job-1", 3)                     # a window of 2
    mine = _add(led, "batch-rv4f3-mine2", me, n=4, capacity=4)
    _add(led, "batch-rv4f3-late", p1, n=4, capacity=1)          # a capacity of 1 shrinks the window, while p1 runs
    monkeypatch.setattr(Ledger, "_liveness", lambda self, *a, **k: {})
    assert len(led.reserve(mine, me, 4, uec_hash=UEC, now=T0)) == 2    # p1 judged inside: gone, so not a peer
    led.pid_alive = lambda pid: pid in (me.pid, p1.pid)
    led.proc_start = lambda pid: {me.pid: me.started, p1.pid: p1.started}.get(pid)
    led.settle(mine, 0, 1, "done", rc=0)
    led.settle(mine, 1, 1, "done", rc=0)
    assert len(led.reserve(mine, me, 4, uec_hash=UEC, now=T0 + 1)) == 1   # p1 alive: its capacity of 1 governs


@pytest.fixture
def busy(tmp_path, monkeypatch):
    """A ledger whose write lock another connection holds (another server mid-transaction), with a short busy
    timeout."""
    monkeypatch.setattr(L, "BUSY_TIMEOUT_MS", 100)
    led = _ledger(tmp_path)
    bid = _add(led, "batch-rv4f3-busy", A)
    other = sqlite3.connect(str(led.path), timeout=1, isolation_level=None)
    other.execute("begin immediate")
    yield SimpleNamespace(led=led, bid=bid, other=other)
    if other.in_transaction:
        other.execute("rollback")
    other.close()


def test_f3_a_lock_wait_past_the_busy_timeout_is_a_ledger_error(busy):
    led = busy.led
    with pytest.raises(L.LedgerBusy) as deferred:                   # a deferred transaction: its write waits
        led.retire(EID, UEC, why="a stop")
    with pytest.raises(L.LedgerBusy):                               # BEGIN IMMEDIATE waits
        led.take_lease(busy.bid, A, now=T0 + 1)
    assert isinstance(deferred.value, L.LedgerError)
    assert "call it again" in str(deferred.value)
    assert isinstance(deferred.value.__cause__, sqlite3.OperationalError)
    assert not led._con.in_transaction                              # rolled back: nothing half-written
    busy.other.execute("rollback")
    led.retire(EID, UEC, why="a stop")                              # once the lock is free, it works
    assert led.retired(EID, UEC) == "a stop"


def test_f3_other_operational_errors_are_left_as_they_are(tmp_path):
    led = _ledger(tmp_path)
    with pytest.raises(sqlite3.OperationalError) as e, led._tx() as c:
        c.execute("select * from no_such_table")
    assert not isinstance(e.value, L.LedgerError)
    assert not led._con.in_transaction


def test_f3_the_stop_path_never_swallows_a_busy_ledger(monkeypatch):
    """A stop pauses every batch, then retires the config, BEFORE anything is released: a busy ledger there fails the
    call (nothing released; call it again), never a skipped step that lets a batch admit onto a released block."""
    from hpc_bridge import ledger_session, live_work, work_queue

    class Busy:
        def batch(self, bid):
            return {"state": "admitting"}

        def retire(self, *a, **k):
            raise L.LedgerBusy("synthetic: the ledger is busy")

    app = SimpleNamespace(batches={"batch-rv4f3-stop": object()}, state=SimpleNamespace(endpoint_id=EID))
    monkeypatch.setattr(ledger_session, "ledger_of", lambda _app: Busy())
    monkeypatch.setattr(live_work, "uec_hash", lambda _rt: UEC)

    def pause(_app, _bid, _reason):
        raise L.LedgerBusy("synthetic: the ledger is busy")

    monkeypatch.setattr(work_queue, "pause", pause)
    with pytest.raises(L.LedgerBusy):
        work_queue.pause_all(app, "stop_endpoint was called")
    with pytest.raises(L.LedgerBusy):
        live_work.retire_all(app, object(), "stop_endpoint released this block")
