"""PR #416 (RV4 F1, F3), review round 1, test-first.

- R1: a stop's or a teardown's close of admission (`governance.close_admission`) never swallows a busy ledger
  (`LedgerBusy`): the stop is not `down`, saying nothing, while its envelope still admits, and the teardown says its
  admission was not closed.
- P1: a swarm submit's interactive-task record that met a busy ledger is written again on the next look: the claim
  names its task id only once the record is written (`swarm_sched._record_task_id`).
- P2: a holder recorded with the caller's own host and pid but a start `same_as` cannot match (an earlier build's start
  form; a second `Owner` reading in one process, with no start) is no other live process — one pid is one process at a
  time — so the caller takes it over (heartbeat stale), never locked out while it lives.
- The `LedgerBusy` text names any hpc-bridge process (the CLI and the dashboard write too), not only a server.

A busy ledger here is a REAL SQLITE_BUSY: a second connection holds BEGIN IMMEDIATE while the ledger's busy wait is
cut to 50 ms, at exactly the one write named. Synthetic data only; fresh state dirs; nothing live.
"""
from __future__ import annotations

import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

from hpc_bridge import ledger as L
from hpc_bridge.ledger import ENVELOPE_ADMITTING, Ledger, Owner
from tests.test_batch_phase2a import _BASH, _confirmed, _submit, world

_FIXTURES = (world,)
T = 90
T0 = 1_000_000.0


def _busy_on(monkeypatch, method: str, when=lambda kw: True) -> list[str]:
    """`Ledger.<method>` meets a write lock another connection holds (its busy wait cut to 50 ms), the lock released
    after it. Returns the errors it raised."""
    real = getattr(Ledger, method)
    hits: list[str] = []

    def wrapped(self, *a, **kw):
        if not when(kw):
            return real(self, *a, **kw)
        other = sqlite3.connect(str(self.path), timeout=0.05, isolation_level=None)
        other.execute("begin immediate")
        self._con.execute("pragma busy_timeout = 50")
        try:
            return real(self, *a, **kw)
        except Exception as exc:
            hits.append(type(exc).__name__)
            raise
        finally:
            other.execute("rollback")
            other.close()
            self._con.execute(f"pragma busy_timeout = {L.BUSY_TIMEOUT_MS}")

    monkeypatch.setattr(Ledger, method, wrapped)
    return hits


def _at_the_stop(kw) -> bool:
    return str(kw.get("close_reason") or "").startswith("stop_endpoint")


# ---- R1: the close of admission never swallows a busy ledger ------------------------------------------------------

@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r1_a_stop_on_a_busy_ledger_is_not_down_while_its_envelope_still_admits(world, monkeypatch):
    from hpc_bridge import ledger_session, server

    async def body():
        first = await _confirmed(world.app, command="sleep 30", envelope={"cap": 20})
        world.sched.set(first.job.native_id, state="COMPLETED", elapsed=30)   # nothing of ours bills at the stop
        env = first.envelope.envelope_id
        hits = _busy_on(monkeypatch, "update_envelope", when=_at_the_stop)
        st = await server._stop_endpoint(world.app)
        monkeypatch.undo()
        e = ledger_session.ledger_of(world.app).envelope(env)
        assert hits and set(hits) == {"LedgerBusy"}, hits   # the stop closes admission first, and again after
        assert e["state"] in ENVELOPE_ADMITTING            # the close did not land...
        assert st.status != "down"                         # ...so the stop is not done, and says why
        assert "could not be read" in (st.notice or "") and "call it again" in (st.notice or ""), st.notice
        await server._stop_endpoint(world.app)             # the stop made again closes admission
        assert ledger_session.ledger_of(world.app).envelope(env)["state"] not in ENVELOPE_ADMITTING
        again = await _submit(world.app, command="sleep 61")
        assert again.phase != "queued", (again.phase, again.reason)   # proposed afresh, never under the old yes

    await asyncio.wait_for(body(), T)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r1_a_teardown_on_a_busy_ledger_says_its_admission_was_not_closed(world, monkeypatch):
    from hpc_bridge import ledger_session, server

    async def body():
        first = await _confirmed(world.app, command="sleep 30", envelope={"cap": 20})
        env = first.envelope.envelope_id
        hits = _busy_on(monkeypatch, "update_envelope", when=_at_the_stop)
        got = server._teardown_admission(world.app)
        monkeypatch.undo()
        assert hits == ["LedgerBusy"]
        assert ledger_session.ledger_of(world.app).envelope(env)["state"] in ENVELOPE_ADMITTING
        assert got[0] is True and got[1] is not None and got[1].startswith("LedgerBusy"), got

    await asyncio.wait_for(body(), T)


# ---- P1: a swarm submit's task record is written again after a busy ledger ----------------------------------------

def test_p1_a_swarm_submits_task_record_that_met_a_busy_ledger_is_written_on_the_next_look(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched

    led = Ledger.open(tmp_path / "state")
    owner = Owner("host-1", 4242, "linux:200")
    sid = "swm-rv416r1p1x1"
    led.ask_swarm(sid, facility="fac-x", endpoint_id="fake-eid", root_id=None, coordinator="agent-1",
                  identity="ident-1", terms={"deadline_hours": 2}, digest="d1", owner=owner, now=T0)
    led.update_swarm(sid, submit_task="handle-0001")
    gid = "0b0b0b0b-1111-4222-8333-444444444444"
    app = SimpleNamespace(ledger=led, tasks={"handle-0001": SimpleNamespace(future=SimpleNamespace(task_id=gid))},
                          state=SimpleNamespace(endpoint_id="fake-eid"), scratch_root="/scratch/synthetic")
    hits = _busy_on(monkeypatch, "record_itask")
    with pytest.raises(L.LedgerBusy):
        swarm_sched._record_task_id(app, led.swarm(sid))
    monkeypatch.undo()
    assert hits == ["LedgerBusy"]
    assert (led.swarm(sid)["submit_task"], led.itask(gid)) == ("handle-0001", None)   # neither written: both owed
    swarm_sched._record_task_id(app, led.swarm(sid))                                     # the next look
    assert led.swarm(sid)["submit_task"] == gid
    assert led.itask(gid) is not None


# ---- P2: a record with the caller's own host and pid never locks the caller out -----------------------------------

def _led(tmp_path, live: dict[int, str | None]) -> Ledger:
    led = Ledger.open(tmp_path / "state")
    led.pid_alive = lambda pid: pid in live
    led.proc_start = lambda pid: live.get(pid)
    return led


def _add(led: Ledger, bid: str, owner: Owner) -> str:
    led.add_batch(bid, command="echo {x}", rows=[{"x": i} for i in range(2)], task_walltime_s=600.0, capacity=2,
                  results_dir="/scratch/synthetic/" + bid, idempotent=True, endpoint_id="fake-eid", uec_hash="uec",
                  session_id="sess", owner=owner, now=T0)
    return bid


STALE = T0 + L.LEASE_STALE_S + 1


def test_p2_a_holder_recorded_in_an_earlier_start_form_is_taken_over_by_the_process_now_on_its_pid(tmp_path):
    """A holder recorded with an earlier build's `ps:` local-time start; its pid now runs B (`psutc:`). B takes the
    lease over once the heartbeat is stale and records its own start; a third server then never takes it from B."""
    a = Owner("host-1", 4242, "ps:Mon Dec 21 01:02:03 2026")
    b = Owner("host-1", 4242, "psutc:Mon Dec 21 07:02:09 2026")
    c = Owner("host-1", 5151, "psutc:Mon Dec 21 07:03:00 2026")
    led = _led(tmp_path, {4242: b.started, 5151: c.started})
    bid = _add(led, "batch-rv416r1p2a1", a)
    assert not led.take_lease(bid, b, now=T0 + 1).ok                 # a fresh heartbeat: as any takeover, it waits
    assert led.take_lease(bid, b, now=STALE).ok
    assert led.batch(bid)["owner_start"] == b.started
    assert not led.take_lease(bid, c, now=T0 + 100 * L.LEASE_STALE_S).ok   # B is alive: never taken from it


def test_p2_a_second_reading_of_this_process_with_no_start_takes_its_own_batch_back(tmp_path):
    """One process, two Owner readings: one where `ps` answered, one where it did not (no start). The second is not
    the record's `same_as` (no heartbeat, no admission), but it is no other live process: it takes the batch over once
    the heartbeat is stale, and admits."""
    me = Owner("host-1", 4242, "psutc:Mon Dec 21 07:02:09 2026")
    me_none = Owner("host-1", 4242, None)
    led = _led(tmp_path, {4242: me.started})
    bid = _add(led, "batch-rv416r1p2b1", me)
    assert not led.heartbeat(bid, me_none)
    assert led.take_lease(bid, me_none, now=STALE).ok
    assert led.batch(bid)["owner_start"] is None
    assert len(led.reserve(bid, me_none, 1, uec_hash="uec", now=STALE)) == 1


def test_p2_a_swarm_recorded_in_an_earlier_start_form_is_taken_over_by_the_process_now_on_its_pid(tmp_path):
    a = Owner("host-1", 4242, "ps:Mon Dec 21 01:02:03 2026")
    b = Owner("host-1", 4242, "psutc:Mon Dec 21 07:02:09 2026")
    led = _led(tmp_path, {4242: b.started})
    sid = "swm-rv416r1p2s1"
    led.ask_swarm(sid, facility="fac-x", endpoint_id="fake-eid", root_id=None, coordinator="agent-1",
                  identity="ident-1", terms={"deadline_hours": 2}, digest="d1", owner=a, now=T0)
    led.update_swarm(sid, heartbeat=T0)
    assert not led.take_swarm(sid, b, now=T0 + 10, stale_s=60.0)
    assert led.take_swarm(sid, b, now=T0 + 61, stale_s=60.0)
    assert led.swarm(sid)["owner_start"] == b.started


# ---- the LedgerBusy text ------------------------------------------------------------------------------------------

def test_the_busy_text_names_any_hpc_bridge_process(tmp_path, monkeypatch):
    led = Ledger.open(tmp_path / "state")
    _busy_on(monkeypatch, "retire")
    with pytest.raises(L.LedgerBusy) as e:
        led.retire("fake-eid", "uec", why="a stop")
    text = str(e.value)
    assert "another hpc-bridge process" in text and "server" not in text, text
    assert "Nothing of this step was written; call it again." in text
