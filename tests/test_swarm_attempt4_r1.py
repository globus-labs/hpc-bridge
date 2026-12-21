"""Swarm phase 3: the review of bec3b05..fa4d816 (a focused review's probes, made tests; each written failing first,
against fa4d816).

1. An ended job read late is billed to its end, never to the read: PBS's `obittime` (read under TZ=UTC0, like stime),
   the bill max(PBS's used walltime, obittime - stime); with no obittime, start->read capped at start + walltime.
2. `_finished` is idempotent: a cancel that finished the job while a tick read it is never overwritten by that tick's
   stale row.
3. `reconnect()` then a renew round's gathered calls build ONE client, never one each (the others left open); a look
   with k unheard swarms rebuilds once; a replaced client's close is bounded, and its aiohttp session closed even when
   Academy's close raises.
4. A Slurm start is recorded only once the job runs (squeue's %S is an EXPECTED start while it is pending); an ended
   job hpc-bridge could not read (Slurm's squeue lists it no more; PBS's qstat -x no longer does) ended no later than
   its start + walltime. (Since the code review's slice 7 its bill is the meter's, Jobs mode's rule: an end not read
   keeps its last reading and holds the rest of its worst case — status says "not known yet", never 0.)
5. An install only queued past its ceiling (counted from its submit) is still `running`, as `_poll_task` says; it has
   failed only past the ceiling plus the grace for a lost task (`warmth._overdue`).
6. A job reads CANCELLED for our stop only if it ended after that stop (obittime >= stop_at); its own earlier failure
   (an OOM kill, 137) keeps its own reading.
7. The swarm's login session is recorded (`session_root`) when its install's session is made, so a swarm whose
   submit fails before its qsub still has it reset.
8. No answer on a closing swarm says nothing more runs there — no poll it would refuse.
9. The listen guard catches a READ timeout (a stall), never a connect timeout (the opening's: Academy's own); the
   install waits for another's lock at most its login task's ceiling (`flock -w`, as envs).
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import time
import types

import pytest

from tests.fake_sched import FakeSched
from tests.swarm_world import BASH, pbs_world, swarm_job
from tests.test_server import _PendingFuture
from tests.test_swarm_attempt3_r1 import _job_of
from tests.test_swarm_laydown import INSTALL
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _assign, _clocked, _node_env, _open, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


# ---- 1. a late read bills to the job's end -----------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_job_read_long_after_its_end_bills_to_its_end_not_to_the_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, walltime="01:00:00")
    sid = out.swarm.swarm_id
    started = float(_ledger().swarm(sid)["started_at"])
    w.sched.set(str(swarm_job(w)["id"]), state="CANCELLED", end_time=started + 3600)   # PBS ended it at 1 h
    w.clock.t = started + 20 * 3600                                                     # read the next morning
    await swarm_nodes.tick(w.app)
    j = _job_of(sid)
    assert j["charged"] / j["rate"] == pytest.approx(1.0, abs=0.01), j                  # 1 h a node, never 20
    assert float(j["ended_at"]) == pytest.approx(started + 3600, abs=1.0), j            # when it ended


def test_with_no_obittime_a_late_read_is_capped_at_its_walltime():
    # (since the code review's slice 7 the swarm's job is billed by Jobs mode's meter reading: the rule lives there)
    from tests.test_swarm_attempt3_r1 import T0, _pbs_reading, _utc

    r = _pbs_reading({"job_state": "F", "Exit_status": 271, "stime": _utc(T0),        # read the next morning
                      "resources_used": {"walltime": "00:30:00"}, "Resource_List": {"walltime": "01:00:00"}},
                     timestamp=int(T0 + 20 * 3600))
    assert r.charged == pytest.approx(4.0 * 1.0, abs=1e-6), r                          # its walltime, never 20 h


# ---- 2. _finished is idempotent ----------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_cancel_during_a_ticks_read_is_never_overwritten_by_its_stale_row(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    led = _ledger()
    real_read, gate = swarm_sched._read_job, asyncio.Event()

    async def read_job(*a, **k):      # the tick's qstat is in flight while the cancel lands
        await gate.wait()
        return await real_read(*a, **k)

    for mod in (swarm_sched, swarm_nodes):   # swarm_sched's, imported by swarm_nodes (the tick reads it there)
        monkeypatch.setattr(mod, "_read_job", read_job)
    stale = led.swarm(sid)
    after_cancel: list = []

    async def cancel():
        await asyncio.sleep(0.05)
        assert (await _as(w.app, COORD, "cancel", id=sid, mode="abort")).status == "down"
        after_cancel.append(dict(led.job(stale["job_id"])))
        gate.set()

    await asyncio.gather(swarm_nodes._tick_one(w.app, stale, w.clock.t), cancel())
    j = led.job(stale["job_id"])
    keys = ("state", "sched_state", "exit_code", "charged", "ended_at")
    assert {k: j[k] for k in keys} == {k: after_cancel[0][k] for k in keys}, (j, after_cancel[0])
    assert j["state"] == "cancelled"


# ---- 3. one client, rebuilt once, closed with a bound ------------------------------------------------------------------

class _Session:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _Client:
    def __init__(self, i: int, close_raises: bool = False) -> None:
        self.i, self.closed, self.close_raises = i, False, close_raises
        self._transport = types.SimpleNamespace(_session=_Session())

    async def close(self) -> None:
        if self.close_raises:      # Academy's close: terminating the mailbox when the exchange cannot be reached
            raise ConnectionError("the exchange cannot be reached")
        self.closed = True
        await self._transport._session.close()


def _stub_factory(monkeypatch, *, close_raises: bool = False) -> list:
    import academy.exchange.cloud.client as cc

    made: list = []

    class Factory:
        def __init__(self, url, additional_headers=None, client_timeout=None) -> None:
            pass

        async def create_user_client(self, start_listener=True):
            await asyncio.sleep(0.05)                        # a round trip (POST /mailbox)
            made.append(_Client(len(made), close_raises))
            return made[-1]

    monkeypatch.setattr(cc, "HttpExchangeFactory", Factory)
    return made


async def test_a_reconnect_then_a_renew_round_builds_one_client(monkeypatch):
    from hpc_bridge.exchange import AcademyExchange

    made = _stub_factory(monkeypatch)
    ex = AcademyExchange("http://127.0.0.1:1", None)
    first = await ex._user()
    await ex.reconnect(1000.0)
    got = await asyncio.gather(*(ex._user() for _ in range(4)))     # a renew round's calls, gathered
    assert len(made) == 2 and all(c is made[1] for c in got), [c.i for c in got]
    assert first.closed and first._transport._session.closed


async def test_k_unheard_swarms_in_one_look_rebuild_once(monkeypatch):
    from hpc_bridge.exchange import AcademyExchange

    made = _stub_factory(monkeypatch)
    ex = AcademyExchange("http://127.0.0.1:1", None)
    await ex._user()
    for _ in range(3):                                  # three swarms, one look (`at`: the loop's time of that look)
        await ex.reconnect(1000.0)
        await ex._user()
    assert len(made) == 2, len(made)


async def test_a_replaced_clients_close_is_bounded_and_its_session_closed_when_close_raises(monkeypatch):
    from hpc_bridge.exchange import AcademyExchange

    _stub_factory(monkeypatch, close_raises=True)
    ex = AcademyExchange("http://127.0.0.1:1", None)
    first = await ex._user()
    await asyncio.wait_for(ex.reconnect(1000.0), 5)
    assert first._transport._session.closed                    # never left open, though close() raised


# ---- 4. a Slurm start only once it runs; an unread end billed from its times -------------------------------------------

def test_squeues_expected_start_for_a_pending_job_is_not_a_start(tmp_path):
    from hpc_bridge import swarm_sched

    sched = FakeSched(tmp_path / "sched", scheduler="slurm", user="u")
    soon = time.time() + 1800
    jid = sched.add_job(state="PENDING", expected_start=soon)            # a backfill estimate

    def listing() -> swarm_sched.Listed:
        p = subprocess.run([BASH, "-c", swarm_sched._listing_cmd("slurm", [jid])], capture_output=True, text=True,
                           env={**os.environ, **sched.env()}, timeout=60)
        return swarm_sched._parse_listing("slurm", p.stdout)[jid]

    assert listing().start is None
    started = time.time() - 300
    sched.set(jid, state="RUNNING", start_time=started)
    assert listing().start == pytest.approx(started, abs=1.0)


@pytest.mark.slow
async def test_an_unread_end_holds_its_whole_worst_case_and_reads_not_known(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    out = await _open(w, g, walltime="01:00:00")
    sid, nodes = out.swarm.swarm_id, out.terms.nodes_per_job
    led = _ledger()
    t0 = w.clock.t
    listings = iter([swarm_sched.Listed("PENDING", t0 + 1800, listed=True),     # an expected start, never a start
                     swarm_sched.Listed("RUNNING", t0 + 300, listed=True),      # it really started at 5 min
                     swarm_sched.Listed("GONE")])                               # then listed no more: nothing read

    async def read_job(*a, **k):
        return next(listings)

    for mod in (swarm_sched, swarm_nodes):   # swarm_sched's, imported by swarm_nodes (the tick reads it there)
        monkeypatch.setattr(mod, "_read_job", read_job)
    await swarm_nodes._tick_one(w.app, led.swarm(sid), w.clock.t)
    assert not led.swarm(sid).get("started_at")
    w.clock.t = t0 + 600
    await swarm_nodes._tick_one(w.app, led.swarm(sid), w.clock.t)
    assert led.swarm(sid)["started_at"] == pytest.approx(t0 + 300)
    w.clock.t = t0 + 20 * 3600                                                 # seen gone the next morning
    await swarm_nodes._tick_one(w.app, led.swarm(sid), w.clock.t)
    j = _job_of(sid)
    assert float(j["ended_at"]) == pytest.approx(t0 + 300 + 3600), j          # it cannot have run past its walltime
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.billed_node_hours is None and "not known" in (st.notice or ""), st   # never 0, never a guess
    assert st.envelope is not None, st                                         # its whole worst case stays held
    assert st.envelope.spent + st.envelope.committed == pytest.approx(nodes * 1.05, abs=0.01), st.envelope   # + 3 min


# ---- 5. a queued install is still running; past the grace for a lost task it has failed --------------------------------

def _first_install_held(w, monkeypatch) -> list:
    real, held = w.login.submit, []

    def submit(command):
        fut = real(command)
        if INSTALL in w.login.commands[-1] and not held:
            held.append((_PendingFuture(), fut))
            return held[-1][0]
        return fut

    monkeypatch.setattr(w.login, "submit", submit)
    return held


async def _confirmed(w, g) -> str:
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    return sid


@pytest.mark.slow
async def test_an_install_queued_past_its_ceiling_is_still_being_set_up(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g)
    held = _first_install_held(w, monkeypatch)
    assert (await _as(w.app, COORD, "open_swarm", swarm_id=sid)).job is None
    for h in w.app.tasks.values():                     # queued behind another login task past its ceiling
        h.submitted_at -= h.ceiling_s + 1
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open" and out.job is None, out
    pending, ran = held[0]
    pending.finish(ran.result())                       # then it runs: READY
    done = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert done.phase == "open" and done.job is not None, done


async def test_an_install_past_its_ceiling_and_the_lost_task_grace_has_failed(tmp_path, monkeypatch):
    from hpc_bridge import warmth

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g)
    _first_install_held(w, monkeypatch)
    assert (await _as(w.app, COORD, "open_swarm", swarm_id=sid)).job is None
    for h in w.app.tasks.values():
        h.submitted_at -= h.ceiling_s + warmth._LOST_TASK_GRACE_S + 1
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out      # (B8: the swarm stays open)
    assert "lost" in (out.notice or ""), out.notice


# ---- 6. CANCELLED only if it ended after the stop ----------------------------------------------------------------------

async def _ended(w, g, monkeypatch, *, exit_status: int, ended: float, stop_at: float):
    from hpc_bridge import swarm_sched

    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    led = _ledger()
    led.update_swarm(sid, state="closing", stop="qdel_sent", stop_at=stop_at, close_reason="drained by its "
                     "coordinator (cancel)")
    row = led.swarm(sid)
    swarm_sched._finished(led, row, led.job(row["job_id"]),
                          swarm_sched.Listed("GONE", None, exit_status, 400.0, None, listed=True, end=ended))
    return led.job(row["job_id"])


@pytest.mark.slow
async def test_a_jobs_own_kill_before_the_stop_keeps_its_own_reading(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    j = await _ended(w, g, monkeypatch, exit_status=137, ended=w.clock.t - 30, stop_at=w.clock.t)   # OOM, then cancel
    assert j["sched_state"] == "FAILED" and j["exit_code"] == 137, j


@pytest.mark.slow
async def test_a_job_ended_after_the_stop_reads_cancelled(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    j = await _ended(w, g, monkeypatch, exit_status=143, ended=w.clock.t + 30, stop_at=w.clock.t)
    assert j["sched_state"] == "CANCELLED" and j["exit_code"] == 143, j


@pytest.mark.slow
async def test_an_abort_records_its_stops_time_so_its_143_reads_cancelled(tmp_path, monkeypatch):
    # (written failing against 5994db3: an abort set no stop_at, so its job's 143 kept its own reading, FAILED)
    from hpc_bridge import swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    real_parse = swarm_sched._parse_listing

    def parse(sched, out):            # the job ends as bash reports a TERMed lead: exit 143 (PBS's own qdel says 271)
        got = real_parse(sched, out)
        return None if got is None else {k: (v._replace(exit=143) if v.exit is not None else v) for k, v in got.items()}

    monkeypatch.setattr(swarm_sched, "_parse_listing", parse)
    w.clock.advance(60)
    assert (await _as(w.app, COORD, "cancel", id=sid, mode="abort")).status == "down"
    row = _ledger().swarm(sid)
    assert row["stop_at"] == pytest.approx(w.clock.t), row                    # when the abort's stop was made
    j = _job_of(sid)
    assert j["sched_state"] == "CANCELLED" and j["exit_code"] == 143, j


# ---- 7. the install's session is recorded, so it is reset -------------------------------------------------------------

async def test_a_failed_installs_login_session_is_reset(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    (w.home / ".pypi_needs_proxy").write_text("")                              # the venv build fails
    sid = await _confirmed(w, g)
    # (B8, 2026-12-20: a failure before the qsub leaves the swarm open — `not_submitted` — and its session waits for
    # the swarm's close, which a cancel makes here)
    assert (await _as(w.app, COORD, "open_swarm", swarm_id=sid)).reason == "not_submitted"
    name = swarm_sched._submit_session(sid)
    made = [p for p in tmp_path.rglob(name) if p.is_dir()]
    assert made, "the install made no session"
    assert _ledger().swarm(sid).get("session_root")
    assert (await _as(w.app, COORD, "cancel", id=sid)).status == "down"
    await swarm_sched.reset_sessions(w.app)
    assert not [p for p in made if p.exists()], made


# ---- 8. no answer on a closing swarm ----------------------------------------------------------------------------------

@pytest.mark.slow
async def test_no_answer_on_a_closing_swarm_says_nothing_more_runs_there(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    led = _ledger()
    node = next(n for n in led.swarm_nodes(sid) if n["idx"] == led.swarm_handle(h)["idx"])
    led.close_swarm(sid, reason="drained by its coordinator (cancel)", drain_at=w.clock.t)
    got = swarm_nodes._no_answer(led, led.swarm(sid), node, h, 30.0, TimeoutError(), ticket="3")
    notice = got.notice or ""
    assert "nothing more runs there" in notice and "poll_task" not in notice and "sent again" not in notice, notice
    assert (await _as(w.app, W1, "poll_task", task_id=f"{h}.3")).reason == "swarm_closed"


# ---- 9. the guard catches a stall, never a connect timeout; the install's lock is bounded ------------------------------

async def test_the_guard_lets_a_connect_timeout_through(monkeypatch):
    import aiohttp
    from academy.exchange.cloud.client import HttpExchangeTransport

    from hpc_bridge import counterpart

    async def opening_times_out(self, timeout=None):
        raise aiohttp.ConnectionTimeoutError("Connection timeout to host")      # the opening's, Academy's own
        yield                                                                   # (an async generator)

    monkeypatch.setattr(HttpExchangeTransport, "listen", opening_times_out)
    counterpart.guard_listen()
    me = types.SimpleNamespace(mailbox_id="m", _retry_time_ms=10)
    with pytest.raises(aiohttp.ConnectionTimeoutError):
        await asyncio.wait_for(HttpExchangeTransport.listen(me).__anext__(), 2)  # type: ignore[arg-type]


@pytest.mark.slow
async def test_the_install_waits_for_another_installs_lock_at_most_its_ceiling(tmp_path, monkeypatch):
    from hpc_bridge.config import _task_ceiling_s
    from hpc_bridge.shapes import shape_config
    from tests.test_swarm_phase3 import _open as open_

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await open_(w, g)
    cap = int(_task_ceiling_s(shape_config("login")))
    assert (w.home / "flock.calls").read_text().split("\n")[0] == f"flock -w {cap} 9"
