"""Catch up on connect (the maintainer's case, 2026-12-17): four Crux jobs, three of them adopted (submitted outside
hpc-bridge, then adopted into an envelope), last read RUNNING on 2026-12-11 with 6–8 h walltimes. That session ended and
nobody read Crux since, so the ledger's last word was still RUNNING: the dashboard and the spend meter counted them, and
a stop listed them. Job state is only pulled, and a session reads only its own envelope.

When a session binds a facility (connect_facility), hpc-bridge now reads, once and in the background, every open job
this ledger holds there — every envelope's, adopted jobs, other sessions' — through the meter's own tick, so every rule
of a reading holds: a failed read is unread and drops nothing, a job that may rerun keeps its worst case. It never
blocks the bind, a cancel or a stop; a facility endpoint (no free login channel) is never caught up; it is rate-limited
per facility, and an envelope another server read within minutes is not read again.

The first test is red on #393's head (fe510d6f): nothing reads the earlier session's envelope at the bind, and its jobs
still read RUNNING, held. The numbers are the case's, in small: one node a job, 6 h and 8 h walltimes, read six days ago.
"""
from __future__ import annotations

import asyncio
import os
import shutil
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    commands,
    connect,
    governance,
    ledger_session,
    sched_channel,
    sched_jobs,
    server,
    stewards,
    swarm_nodes,
)
from hpc_bridge.core import Core
from hpc_bridge.ledger import JOB_LIVE
from hpc_bridge.models import ConnectFacilityResult, PartitionShape
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import _app, _confirmed

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")

H = 3600.0
DAY = 86400.0
# Crux's general queues in small: whole nodes, no charge weights — a job is counted in node-hours (its nodes)
WORKQ = PartitionShape(name="workq", kind="whole_node", cores=32)
MAIN = PartitionShape(name="main", kind="whole_node", cores=4, billing={"cpu": 1.0})
FACILITY = "fakehpc"
ENDED = ("done", "failed", "cancelled")


# ---- the world: a facility, an earlier session's ledger on it, and a later session that binds it ------------------

def _pbs_world(tmp):
    sched = FakeSched(tmp / "sched", scheduler="pbs", user="u", cores_per_node=32)
    return SimpleNamespace(tmp=tmp, sched=sched, app=_app(tmp, sched, scheduler="pbs", partitions=[WORKQ]),
                           scheduler="pbs", partitions=[WORKQ])


@pytest.fixture
def pbs(tmp_path):
    return _pbs_world(tmp_path)


@pytest.fixture
def slurm(tmp_path):
    sched = FakeSched(tmp_path / "sched", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched, partitions=[MAIN]),
                           scheduler="slurm", partitions=[MAIN])


def _later_session(w, *, mep: bool = False):
    """A later server on the same state dir (the next chat): its own session, the earlier server's process gone, its
    loops on (as a server's are) — bound to the same facility, its login shape not yet up."""
    from hpc_bridge.ledger import Ledger, Owner

    app = _app(w.tmp, w.sched, scheduler=w.scheduler, partitions=w.partitions, mep=mep)
    app.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    app.ledger = Ledger.open()
    app.ledger.pid_alive = lambda pid: pid != os.getpid()
    app.batch_autoloop = True
    return app


@pytest.fixture
def binds(monkeypatch):
    """connect_facility's flow (connect._connect_facility) replaced by a bring-up: the login shape comes up (one
    command on it, as the canary's), and the answer is the one in `answers` — the guard and the bind's own steps in
    server._connect_facility run for real. The swarms' loop and the stewards' reads are not this file's."""
    said = SimpleNamespace(answers=[])

    async def flow(app, facility, *_a, **_kw):
        if sched_channel.facility_caps(app).has_login_channel:
            await server._login_runner(app)("true")
        res = ConnectFacilityResult(phase="needs_account", facility=facility,
                                    notice="login node is up; hpc-bridge reads no allocation listing here.")
        said.answers.append(res)
        return res

    async def nothing(*_a, **_kw):
        return None

    monkeypatch.setattr(connect, "_connect_facility", flow)
    monkeypatch.setattr(swarm_nodes, "ensure_loop", lambda app: None)
    monkeypatch.setattr(stewards, "close_ended", nothing)
    monkeypatch.setattr(stewards, "ensure_rotation", lambda app: None)
    monkeypatch.setattr(governance, "_CATCH_UP_POLL_S", 0.01, raising=False)
    return said


async def _caught_up(app):
    """The bound facility's catch-up, once it has ended (None: none was started)."""
    c = getattr(app, "catch_ups", {}).get(sched_channel.facility_key(app))
    if c is not None and c.task is not None:
        await asyncio.wait_for(asyncio.shield(c.task), 30)
    return c


def _reads(w) -> int:
    """The meter's reads the scheduler has answered: PBS's `qselect -x` (its history too), Slurm's sacct."""
    if w.scheduler == "pbs":
        return len([c for c in w.sched.calls("qselect") if "-x" in c])
    return len(w.sched.calls("sacct"))


def _days_ago(app, env: str, days: float) -> None:
    """The envelope and its jobs as `days` ago: opened, read and last seen running then (its deadline long past)."""
    led = governance._ledger(app)
    d = days * DAY
    e = led.envelope(env)
    led.update_envelope(env, created_at=e["created_at"] - d, deadline=e["deadline"] - d,
                        metered_at=e["metered_at"] - d if e.get("metered_at") else None)
    for j in led.jobs(envelope_id=env):
        led.update_job(j["id"], **{k: j[k] - d for k in ("created_at", "metered_at", "live_seen_at", "listed_at",
                                                         "deadline") if j.get(k)})


def _hold(app, env: str) -> float:
    led = governance._ledger(app)
    return sum(governance.job_hold(j) for j in led.jobs(envelope_id=env))


def _forget(sched, native: str) -> None:
    """The scheduler knows the job no more: past PBS's job_history_duration, `qstat -x` answers Unknown Job Id."""
    st = sched.load()
    del st["jobs"][native.split(".")[0]]
    sched._save(st)


async def _crux(w) -> SimpleNamespace:
    """The maintainer's envelope, made by an earlier session: its first job (hpc-bridge's, read done), then three jobs
    the user submitted by hand, adopted and read RUNNING (1 node × 6 h, 1 × 8 h, 2 × 8 h), and a fourth adopted while
    still queued that no reading ever listed — then all of it six days old."""
    app, sched = w.app, w.sched
    first = await _confirmed(app, command="echo hi", partition="workq", walltime="00:10:00", envelope={"cap": 100})
    env = first.envelope.envelope_id
    sched.set(first.job.native_id.split(".")[0], state="COMPLETED", start_time=time.time() - 120,
              end_time=time.time() - 60)
    assert (await sched_jobs.status(app, first.job.job_id)).phase == "done"
    t0 = time.time() - H
    hand = [sched.add_job(name=f"mine-{i}", state="RUNNING", start_time=t0, timelimit_min=wall * 60, nodes=nodes)
            for i, (nodes, wall) in enumerate(((1, 6), (1, 8), (2, 8)))]
    hand.append(sched.add_job(name="mine-3", state="PENDING", timelimit_min=6 * 60, nodes=1))
    adopted = []
    for nid in hand:
        out = await sched_jobs.submit_job(app, adopt=f"{nid}.pbsserver", confirm_spend=True)
        assert out.phase == "queued" and out.job is not None, out
        adopted.append(out.job.job_id)
    led = governance._ledger(app)
    rows = [led.job(j) for j in adopted]
    assert [r["state"] for r in rows] == ["running", "running", "running", "queued"], rows
    assert all(r["meter_source"] == "qstat" for r in rows[:3]) and rows[3]["meter_source"] in (None, "none"), rows
    _days_ago(app, env, 6)
    # what PBS's history says of them now: each ran out its course six days ago (F), the queued one too
    start = t0 - 6 * DAY
    for nid, (state, ran_h) in zip(hand[:3], (("COMPLETED", 5), ("FAILED", 2), ("CANCELLED", 3)), strict=True):
        sched.set(nid, state=state, start_time=start, end_time=start + ran_h * H)
    sched.set(hand[3], state="COMPLETED", start_time=start + H, end_time=start + 5 * H)
    app.ledger.close()
    return SimpleNamespace(env=env, adopted=adopted, hand=hand, first=first.job.job_id)


# ==== the case: an earlier session's envelope, read again at the next bind ==========================================

async def test_a_bind_reads_an_earlier_sessions_adopted_jobs_and_drops_every_hold_they_no_longer_need(pbs, binds):
    """Three adopted jobs last read RUNNING six days ago and one adopted while queued that nothing ever read; PBS's
    history has all four ended (F). A later session binds the facility: once its catch-up has run, each reads ended as
    PBS says — what it ran charged, nothing more held —, the envelope (its deadline long past) closes, and a stop has
    none of them to ask about. The bind's answer is the flow's, and no read went out before it came back."""
    crux = await _crux(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    # held at their worst: each walltime and the 3 min a facility may bill past it
    assert _hold(app, crux.env) == pytest.approx(1 * 6.05 + 1 * 8.05 + 2 * 8.05 + 1 * 6.05, abs=0.1)
    before = _reads(pbs)

    res = await server._connect_facility(app, FACILITY)
    assert res is binds.answers[-1] and res.phase == "needs_account", res    # the bind's answer, as the flow gave it
    assert _reads(pbs) == before                                            # …and nothing was read before it
    await _caught_up(app)

    rows = [led.job(j) for j in crux.adopted]
    assert [r["state"] for r in rows] == ["done", "failed", "cancelled", "done"], [(r["state"], r["sched_state"])
                                                                                   for r in rows]
    assert _reads(pbs) == before + 1, "one scheduler read for the whole facility"
    assert all(r["committed"] == pytest.approx(0.0) for r in rows), rows
    assert [round(r["charged"], 2) for r in rows] == [5.0, 2.0, 6.0, 4.0], rows   # ran × nodes, as PBS counts it
    e = led.envelope(crux.env)
    assert e["state"] == "closed" and e["committed"] == pytest.approx(0.0), e
    assert _hold(app, crux.env) == pytest.approx(5 + 2 + 6 + 4 + 1 / 60, abs=0.01)   # (the first job's minute)
    assert await sched_jobs.billing_jobs(app, fresh=False) == []                   # a stop asks about none of them
    st = await sched_jobs.status(app, crux.adopted[1])                             # status: the new truth, nothing more
    assert st.phase == "failed" and st.job.state == "FAILED", (st.phase, st.job)


async def test_on_slurm_an_earlier_sessions_jobs_read_running_days_ago_read_as_sacct_ended_them(slurm, binds):
    """The same on Slurm: an earlier session's two jobs (6 h, 8 h), read RUNNING six days ago; sacct has one COMPLETED
    after 5 h and one FAILED after 2 h. The bind's catch-up reads them so, holding nothing more."""
    w = slurm
    a = await _confirmed(w.app, command="sleep 3600", walltime="06:00:00", envelope={"cap": 100})
    b = await _confirmed(w.app, command="sleep 3600", walltime="08:00:00")
    env = a.envelope.envelope_id
    t0 = time.time() - H
    for out in (a, b):
        w.sched.set(out.job.native_id, state="RUNNING", elapsed=int(H), start_time=t0)
        assert (await sched_jobs.status(w.app, out.job.job_id)).phase == "running"
    _days_ago(w.app, env, 6)
    start = t0 - 6 * DAY
    w.sched.set(a.job.native_id, state="COMPLETED", elapsed=int(5 * H), start_time=start, end_time=start + 5 * H)
    w.sched.set(b.job.native_id, state="FAILED", exit="1:0", elapsed=int(2 * H), start_time=start,
                end_time=start + 2 * H)
    w.app.ledger.close()
    app = _later_session(w)
    led = governance._ledger(app)
    before = _reads(w)

    await server._connect_facility(app, FACILITY)
    await _caught_up(app)

    ra, rb = led.job(a.job.job_id), led.job(b.job.job_id)
    assert (ra["state"], rb["state"]) == ("done", "failed"), (ra["state"], rb["state"])
    assert _reads(w) == before + 1
    assert ra["committed"] == pytest.approx(0.0) and rb["committed"] == pytest.approx(0.0), (ra, rb)
    assert led.envelope(env)["state"] == "closed"
    assert await sched_jobs.billing_jobs(app, fresh=False) == []


# ==== every rule of a reading holds ===================================================================================

async def test_a_failed_read_is_unread_and_drops_nothing(pbs, binds):
    """The bind's catch-up whose scheduler read fails (qselect cannot reach the server): unread. No job's state moves,
    no hold drops — each adopted job still held at what it was — and a stop still asks about all four."""
    crux = await _crux(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    held = {j: governance.job_hold(led.job(j)) for j in crux.adopted}
    pbs.sched.knob(qselect_fail=True)

    await server._connect_facility(app, FACILITY)
    c = await _caught_up(app)

    assert c is not None and c.outcome.startswith("not read"), c
    rows = [led.job(j) for j in crux.adopted]
    assert [r["state"] for r in rows] == ["running", "running", "running", "queued"], rows
    assert {j: governance.job_hold(led.job(j)) for j in crux.adopted} == pytest.approx(held)
    assert sorted(j["id"] for j in await sched_jobs.billing_jobs(app, fresh=False)) == sorted(crux.adopted)


async def _past_history(w) -> tuple[str, str]:
    """Two jobs of an earlier session, 8 h each, read RUNNING six days ago — one 0.1.35 submitted (no `-r n`: it may
    rerun), one submitted no-requeue — and gone from PBS's history since (past its job_history_duration, `qstat -x`
    knows them no more)."""
    a = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="08:00:00", envelope={"cap": 100})
    b = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="08:00:00")
    for out in (a, b):
        w.sched.set(out.job.native_id.split(".")[0], state="RUNNING", start_time=time.time() - H)
        assert (await sched_jobs.status(w.app, out.job.job_id)).phase == "running"
    led = governance._ledger(w.app)
    led.update_job(a.job.job_id, no_requeue=0)                     # as 0.1.35 submitted it
    assert led.job(b.job.job_id)["no_requeue"] == 1
    _days_ago(w.app, a.envelope.envelope_id, 6)
    for out in (a, b):
        _forget(w.sched, out.job.native_id)
    w.app.ledger.close()
    return a.job.job_id, b.job.job_id


async def test_past_pbs_history_and_its_walltime_a_job_reads_ended_whatever_its_requeue_its_hold_kept(pbs, binds):
    """The catch-up's read works and its live listing lists neither job (the maintainer's decision 1, 2026-12-17: a
    rerun job would be listed queued or running). Past its walltime bound, each reads ended (unconfirmed) — the one
    that may rerun too, which #393 had kept live for ever — its 8 node-hours held, off the billing lists."""
    rerun, plain = await _past_history(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    before = _reads(pbs)
    await server._connect_facility(app, FACILITY)
    c = await _caught_up(app)
    assert _reads(pbs) == before + 1 and c.outcome.startswith("read"), c
    for job in (rerun, plain):
        row = led.job(job)
        assert (row["state"], row["meter_source"]) == ("ended", governance.RAN_OUT), row
        assert governance.job_hold(row) == pytest.approx(8.05), row                         # kept, never lowered
    assert await sched_jobs.billing_jobs(app, fresh=False) == []


async def test_past_pbs_history_with_the_listing_failed_a_job_that_may_rerun_keeps_its_worst_case(pbs, binds):
    """The same, the read failing (qselect cannot reach the server): unread, so #393's rule stands — the job that may
    rerun stays live, past its walltime, unconfirmed, its 8 node-hours held; the no-requeue one reads ended on the
    bound alone, its hold kept."""
    rerun, plain = await _past_history(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    pbs.sched.knob(qselect_fail=True)
    await server._connect_facility(app, FACILITY)
    c = await _caught_up(app)
    assert c.outcome.startswith("not read"), c
    r, p = led.job(rerun), led.job(plain)
    assert r["state"] == "running" and governance.is_past(r) and governance.job_hold(r) == pytest.approx(8.05), r
    assert p["state"] == "ended" and governance.job_hold(p) == pytest.approx(8.05), p
    assert [j["id"] for j in await sched_jobs.billing_jobs(app, fresh=False)] == [rerun]


# ==== where it does not run ===========================================================================================

async def test_a_facility_endpoint_is_never_caught_up(tmp_path, binds):
    """A facility endpoint (MEP) has no free login channel — every read would ride a billed block, which a catch-up
    never spends. A bind there starts none and reads nothing, open jobs or not."""
    w = _pbs_world(tmp_path)
    app = _later_session(w, mep=True)
    led = governance._ledger(app)
    env = led.add_envelope("env-0a0a0a0a0a0a", facility=sched_channel.facility_key(app), account=None, unit="node-hours",
                           cap=50.0, deadline=time.time() + DAY, approved_by="an-earlier-session",
                           owner=ledger_session.owner_of(app), endpoint_id=app.state.endpoint_id)
    led.reserve_job(env, "job-0b0b0b0b0b0b", session="an-earlier-session", worst_case=6.0, partition="workq",
                    source="adopt", native_id="4242", state="running", walltime_s=6 * H, rate=1.0,
                    scheduler="pbs", ignore_owner=True)
    led.update_envelope(env, metered_at=time.time() - 6 * DAY)

    res = await server._connect_facility(app, FACILITY)

    assert res.phase == "needs_account"
    assert await _caught_up(app) is None and getattr(app, "catch_ups", {}) == {}
    assert w.sched.calls() == []
    assert led.job("job-0b0b0b0b0b0b")["state"] == "running"


# ==== it never blocks a cancel or a stop ==============================================================================

def _hold_cancel(monkeypatch):
    """The cancel's scancel/qdel waits for `go` before it is sent: the cancel stays in flight."""
    real, sent, go = sched_channel._login, asyncio.Event(), asyncio.Event()

    async def login(app, cmd):
        if sched_channel.CANCEL_BEGIN in cmd and not sent.is_set():
            sent.set()
            await go.wait()
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    return sent, go


async def _still_open(w) -> tuple[str, list[str]]:
    """An earlier session's envelope with two 48 h jobs still RUNNING, read a day ago (the scheduler still runs them)."""
    a = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="48:00:00",
                         envelope={"cap": 400, "deadline_hours": 72})
    b = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="48:00:00")
    for out in (a, b):
        w.sched.set(out.job.native_id.split(".")[0], state="RUNNING", start_time=time.time() - H)
        await sched_jobs.status(w.app, out.job.job_id)
    _days_ago(w.app, a.envelope.envelope_id, 1)
    w.app.ledger.close()
    return a.envelope.envelope_id, [a.job.job_id, b.job.job_id]


async def test_the_catch_up_never_sends_while_a_cancel_is_in_flight(pbs, binds, monkeypatch):
    """A cancel in flight (its qdel not yet answered) keeps the catch-up from sending, the login shape idle or not; the
    cancel runs to its end first, and the catch-up then finds the envelope the cancel's own reading just read, and
    reads nothing again."""
    _env, (a, _b) = await _still_open(pbs)
    app = _later_session(pbs)
    idle = commands.LoginWorker.idle
    monkeypatch.setattr(commands.LoginWorker, "idle", lambda self, ap: False)     # an agent's command on the login worker, for now
    await server._connect_facility(app, FACILITY)
    c = app.catch_ups[sched_channel.facility_key(app)]
    sent, go = _hold_cancel(monkeypatch)
    cancel = asyncio.ensure_future(sched_jobs.cancel(app, a, "abort"))
    await asyncio.wait_for(sent.wait(), 30)
    monkeypatch.setattr(commands.LoginWorker, "idle", idle)                 # the worker idle: only the cancel is in the way
    reads = _reads(pbs)
    await asyncio.sleep(0.3)                                       # the catch-up polls ~30 times meanwhile
    assert c.read_at is None and not c.task.done() and _reads(pbs) == reads, c
    go.set()
    out = await asyncio.wait_for(cancel, 30)
    assert out.status in ("cancelled", "down", "draining"), out
    reads = _reads(pbs)                                            # (the cancel's own reads, after its qdel)
    await _caught_up(app)
    assert c.read_at is None and c.outcome.startswith("nothing to read"), c
    assert _reads(pbs) == reads


@pytest.mark.slow
async def test_a_catch_up_read_in_flight_never_holds_a_cancel_or_a_stop(pbs, binds, monkeypatch):
    """The catch-up's read out (held here before it is answered): a cancel and a stop's question each run to their end
    meanwhile — it holds no lock and is no call in flight — and a second bind starts no second catch-up."""
    _env, (a, b) = await _still_open(pbs)
    app = _later_session(pbs)
    real, held, go = sched_channel._login, asyncio.Event(), asyncio.Event()

    async def login(ap, cmd):
        c = app.catch_ups.get(sched_channel.facility_key(app))
        if c is not None and asyncio.current_task() is c.task:
            held.set()
            await go.wait()
        return await real(ap, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    await server._connect_facility(app, FACILITY)
    c = app.catch_ups[sched_channel.facility_key(app)]
    await asyncio.wait_for(held.wait(), 30)
    out = await asyncio.wait_for(sched_jobs.cancel(app, a, "abort"), 30)
    assert out.status in ("cancelled", "down", "draining"), out
    q = await asyncio.wait_for(server._stop_endpoint(app), 60)
    assert q.status == "needs_confirmation" and [j.job_id for j in q.jobs] == [b], q
    await server._connect_facility(app, FACILITY)
    assert app.catch_ups[sched_channel.facility_key(app)] is c and not c.task.done()    # one at a time
    ended = governance._ledger(app).job(a)["state"]
    assert ended not in governance.JOB_LIVE, ended
    go.set()
    await _caught_up(app)
    assert c.read_at is not None, c
    assert governance._ledger(app).job(a)["state"] == ended                          # the cancel's end stands


# ==== an older snapshot never reopens what ended meanwhile (review round 1 of #398) ==================================
# The tick took its job rows BEFORE its read went out, and wrote them back after: a job a cancel ended while the read
# was out — this server's own, or another server's on the same ledger, which the catch-up cannot see — came back
# `running`, and where the scheduler keeps no history no later reading ever lists it again to correct that.

def _hold_catch_up(monkeypatch, app, *, after: bool = False):
    """The catch-up's read waits for `go`: before it is sent (`after` False), or once it has come back, before the
    tick sees it (`after`: the scheduler answered while the job still ran; what its ledger row says by then is newer)."""
    real, held, go = sched_channel._login, asyncio.Event(), asyncio.Event()

    async def login(ap, cmd):
        c = app.catch_ups.get(sched_channel.facility_key(app))
        if c is None or asyncio.current_task() is not c.task:
            return await real(ap, cmd)
        out = await real(ap, cmd) if after else None
        held.set()
        await go.wait()
        return out if after else await real(ap, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    return real, held, go


async def test_a_job_cancelled_while_the_read_is_out_is_never_reopened_by_the_older_snapshot(pbs, binds, monkeypatch):
    """The reviewer's case: the catch-up's tick has its rows (the job `running`); a cancel ends the job; PBS keeps no
    history, so the read does not list it. The job had come back `running`, `missing`, its 48 node-hours held — and
    every later reading, finding it missing too, kept it so. It stays as the cancel left it, then and after."""
    _env, (a, _b) = await _still_open(pbs)
    app = _later_session(pbs)
    real, held, go = _hold_catch_up(monkeypatch, app)
    await server._connect_facility(app, FACILITY)
    await asyncio.wait_for(held.wait(), 30)
    out = await asyncio.wait_for(sched_jobs.cancel(app, a, "abort"), 30)
    assert out.status in ("cancelled", "down", "draining"), out
    led = governance._ledger(app)
    before = led.job(a)
    assert before["state"] not in governance.JOB_LIVE, before
    _forget(pbs.sched, before["native_id"])            # no job history: `qstat -x` lists it no more
    go.set()
    await _caught_up(app)
    row = led.job(a)
    assert (row["state"], row["meter_source"]) == (before["state"], before["meter_source"]), row
    monkeypatch.setattr(sched_channel, "_login", real)
    await sched_jobs.status(app, a)                        # the next reading
    row = led.job(a)
    assert row["state"] not in governance.JOB_LIVE, row
    assert a not in [j["id"] for j in await sched_jobs.billing_jobs(app, fresh=False)]


async def test_a_reading_that_came_back_before_another_servers_cancel_never_reopens_it(pbs, binds, monkeypatch):
    """The scheduler answered the catch-up's read while the job still ran (it lists it RUNNING); before the tick wrote
    it, another server on the same ledger cancelled the job and recorded its end. That reading is older than the end:
    it never reopens the job — then, with no history, nothing would ever have closed it again."""
    _env, (a, _b) = await _still_open(pbs)
    app = _later_session(pbs)
    real, held, go = _hold_catch_up(monkeypatch, app, after=True)
    await server._connect_facility(app, FACILITY)
    await asyncio.wait_for(held.wait(), 30)              # read, RUNNING; not yet written
    other = _later_session(pbs)                          # another server, the same ledger
    other.batch_autoloop = False
    out = await asyncio.wait_for(sched_jobs.cancel(other, a, "abort"), 30)
    assert out.status in ("cancelled", "down", "draining"), out
    led = governance._ledger(app)
    before = led.job(a)
    assert before["state"] not in governance.JOB_LIVE, before
    go.set()
    await _caught_up(app)
    assert led.job(a)["state"] == before["state"], led.job(a)
    _forget(pbs.sched, before["native_id"])
    monkeypatch.setattr(sched_channel, "_login", real)
    await sched_jobs.status(app, a)
    assert led.job(a)["state"] not in governance.JOB_LIVE, led.job(a)


async def test_a_later_reading_that_lists_an_ended_job_running_still_revives_it(pbs, binds, monkeypatch):
    """The other side of the rule (#393): a job the walltime bound ended BEFORE the read went out, that the read lists
    RUNNING (requeued, say), is running again — the scheduler's later word wins."""
    _env, (a, _b) = await _still_open(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    led.update_job(a, state="ended", sched_state="ENDED", meter_source=governance.RAN_OUT, ended_at=time.time() - 60,
                   reason=governance.RAN_OUT_REASON)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    row = led.job(a)
    assert row["state"] == "running" and row["ended_at"] is None, row


# ==== bounded: one per facility, once in a while ======================================================================

@pytest.mark.slow
async def test_a_facility_is_caught_up_at_most_once_in_a_while_by_any_server(pbs, binds):
    """Two binds in a row read once. Another server on the same ledger binding the facility minutes later reads
    nothing (the envelopes were just read). Past CATCH_UP_EVERY_S, with the envelope not read since, a bind reads again."""
    env, _jobs = await _still_open(pbs)
    app = _later_session(pbs)
    before = _reads(pbs)
    await server._connect_facility(app, FACILITY)
    c = await _caught_up(app)
    assert _reads(pbs) == before + 1 and c.read_at is not None, c
    await server._connect_facility(app, FACILITY)
    assert app.catch_ups[sched_channel.facility_key(app)] is c and await _caught_up(app) is c
    assert _reads(pbs) == before + 1

    other = _later_session(pbs)                         # a third server, the same ledger
    await server._connect_facility(other, FACILITY)
    assert await _caught_up(other) is None and _reads(pbs) == before + 1

    c.read_at -= governance.CATCH_UP_EVERY_S               # later: nothing has read the envelope since
    led = governance._ledger(app)
    led.update_envelope(env, metered_at=led.envelope(env)["metered_at"] - governance.CATCH_UP_EVERY_S)
    await server._connect_facility(app, FACILITY)
    again = await _caught_up(app)
    assert again is not c and _reads(pbs) == before + 2, again


async def test_over_the_cap_the_stalest_envelopes_are_read_and_the_rest_named_unread(pbs, binds, monkeypatch):
    """More stale envelopes than CATCH_UP_MAX_ENVELOPES: the stalest are read, in one read; the rest are named
    (`skipped`, journaled) and keep their last view — never read as anything."""
    monkeypatch.setattr(governance, "CATCH_UP_MAX_ENVELOPES", 1)
    newer, _ = await _still_open(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    old = led.add_envelope("env-0c0c0c0c0c0c", facility=FACILITY, account=None, unit="node-hours", cap=50.0,
                           deadline=time.time() + DAY, approved_by="another-session", owner=ledger_session.owner_of(app),
                           endpoint_id=app.state.endpoint_id)
    native = pbs.sched.add_job(name="mine", state="RUNNING", start_time=time.time() - H, timelimit_min=600)
    led.reserve_job(old, "job-0d0d0d0d0d0d", session="another-session", worst_case=10.0, partition="workq",
                    source="adopt", native_id=native, state="running", walltime_s=10 * H, rate=1.0, scheduler="pbs",
                    ignore_owner=True)
    led.update_envelope(old, metered_at=time.time() - 2 * DAY)       # the stalest
    seen = led.envelope(newer)["metered_at"]

    await server._connect_facility(app, FACILITY)
    c = await _caught_up(app)

    assert c.envelopes == [old] and c.skipped == [newer], c
    assert led.envelope(newer)["metered_at"] == pytest.approx(seen)      # not read: its last view stands
    assert led.envelope(old)["metered_at"] > time.time() - 60
    assert led.job("job-0d0d0d0d0d0d")["meter_source"] == "qstat"


# ==== the maintainer's decision 1 (2026-12-17): unlisted by a live listing that answered, past its bound → ended =====
# A requeued or rerun job is in the live listing (queued or running); an adopted one is the scheduler's like any other.
# So an OK reading whose live listing answered and does not list a job last seen running, past its walltime bound, says
# it bills nothing now: ended (unconfirmed), whatever its requeue setting, adopted or not — its hold kept at its worst.

async def _adopted_running(w, *, read_ago_s: float) -> tuple[str, str, dict]:
    """An earlier session's envelope holding one job the user submitted by hand (1 node, 6 h), adopted and read RUNNING
    `read_ago_s` ago — then gone from PBS's history (`qstat -x` knows it no more)."""
    app, sched = w.app, w.sched
    first = await _confirmed(app, command="echo hi", partition="workq", walltime="00:10:00", envelope={"cap": 100})
    env = first.envelope.envelope_id
    sched.set(first.job.native_id.split(".")[0], state="COMPLETED", start_time=time.time() - 120,
              end_time=time.time() - 60)
    await sched_jobs.status(app, first.job.job_id)
    nid = sched.add_job(name="mine", state="RUNNING", start_time=time.time() - H, timelimit_min=6 * 60, nodes=1)
    out = await sched_jobs.submit_job(app, adopt=f"{nid}.pbsserver", confirm_spend=True)
    job = out.job.job_id
    await sched_jobs.status(app, job)
    assert governance._ledger(app).job(job)["meter_source"] == "qstat"
    _days_ago(app, env, read_ago_s / DAY)
    record = sched.job(nid)
    _forget(sched, nid)
    app.ledger.close()
    return env, job, record


async def test_decision_1_an_adopted_job_past_history_and_its_bound_reads_ended_its_hold_kept(pbs, binds):
    _env, job, _nid = await _adopted_running(pbs, read_ago_s=6 * DAY)
    app = _later_session(pbs)
    led = governance._ledger(app)
    await server._connect_facility(app, FACILITY)
    c = await _caught_up(app)
    row = led.job(job)
    assert c.outcome.startswith("read"), c
    assert (row["state"], row["meter_source"]) == ("ended", governance.RAN_OUT), row
    assert "neither queued nor running" in (row["reason"] or ""), row["reason"]
    assert governance.job_hold(row) == pytest.approx(6.05), row                # its worst case, kept
    assert await sched_jobs.billing_jobs(app, fresh=False) == []                # off the billing lists
    st = await sched_jobs.status(app, job)
    assert st.phase == "ended" and "has ended (unconfirmed)" in (st.notice or ""), st


async def test_decision_1_with_the_live_listing_failed_nothing_changes(pbs, binds):
    _env, job, _nid = await _adopted_running(pbs, read_ago_s=6 * DAY)
    app = _later_session(pbs)
    led = governance._ledger(app)
    pbs.sched.knob(qselect_fail=True)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    row = led.job(job)
    assert row["state"] == "running" and governance.job_hold(row) == pytest.approx(6.05), row
    assert [j["id"] for j in await sched_jobs.billing_jobs(app, fresh=False)] == [job]


async def test_decision_1_within_its_bound_nothing_changes(pbs, binds):
    _env, job, _nid = await _adopted_running(pbs, read_ago_s=H)          # read an hour ago; a 6 h limit
    app = _later_session(pbs)
    led = governance._ledger(app)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    assert led.job(job)["state"] == "running", led.job(job)


async def test_decision_1_a_later_sighting_revives_it(pbs, binds):
    _env, job, record = await _adopted_running(pbs, read_ago_s=6 * DAY)
    app = _later_session(pbs)
    led = governance._ledger(app)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    assert led.job(job)["state"] == "ended"
    st = pbs.sched.load()                                     # the scheduler lists it again, running (rerun)
    st["jobs"][record["id"]] = {**record, "state": "RUNNING", "start_time": time.time() - 60, "end_time": None}
    pbs.sched._save(st)
    s = await sched_jobs.status(app, job)
    row = led.job(job)
    assert s.phase == "running" and row["state"] == "running" and row["ended_at"] is None, (s.phase, row)


async def test_decision_1_on_slurm_unlisted_by_sacct_and_an_answering_squeue_reads_ended(slurm, binds, monkeypatch):
    """On Slurm the live listing is squeue: a job sacct and an answering squeue both list no more, past its bound,
    reads ended; with squeue timed out it is unread and stays as it was."""
    from tests.test_issues_368_367 import _squeue_timed_out

    w = slurm
    a = await _confirmed(w.app, command="sleep 3600", walltime="06:00:00", envelope={"cap": 100})
    w.sched.set(a.job.native_id, state="RUNNING", elapsed=int(H), start_time=time.time() - H)
    await sched_jobs.status(w.app, a.job.job_id)
    led = governance._ledger(w.app)
    led.update_job(a.job.job_id, no_requeue=0)                     # it may rerun: #393 had never ended it
    _days_ago(w.app, a.envelope.envelope_id, 6)
    w.sched.knob(hide_sacct=[a.job.native_id], hide_squeue=[a.job.native_id])
    w.app.ledger.close()

    app = _later_session(w)
    real = sched_channel._login
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(real))
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    led = governance._ledger(app)
    assert led.job(a.job.job_id)["state"] == "running", led.job(a.job.job_id)     # squeue unread: unchanged
    monkeypatch.setattr(sched_channel, "_login", real)                    # squeue answers, and lists it not
    st = await sched_jobs.status(app, a.job.job_id)
    row = led.job(a.job.job_id)
    assert (row["state"], row["meter_source"]) == ("ended", governance.RAN_OUT), (st.phase, row)
    assert governance.job_hold(row) == pytest.approx(row["worst_case"]), row


# ---- …and one nothing ever saw running, or with no time limit of its own (a Crux stop, 2026-12-26) -----------------
# An adopted job the ledger held as UNKNOWN / `missing`, with no walltime or start known, had no bound at all: 16 days
# on, and read by a listing and an accounting that both answered and knew it no more, it was still live, and a stop
# would not release the session's own billing block until it was told jobs="keep".

async def _adopted_never_seen(w, *, days: float, limit: bool = False, state: str = "running",
                              deadline_in_s: float = 5 * DAY, source: str = "adopt", **row) -> tuple[str, str]:
    """An envelope holding a job adopted (or submitted: `source`) `days` ago that no reading ever listed: no start, and no
    time limit of its own (its `walltime_s` is then its envelope's horizon) unless `limit`. The scheduler knows no such job."""
    led = governance._ledger(w.app)
    env = led.add_envelope("env-0f0f0f0f0f0f", facility=sched_channel.facility_key(w.app), account=None,
                           unit="node-hours", cap=100.0, deadline=time.time() + deadline_in_s,
                           approved_by=w.app.session_token, owner=ledger_session.owner_of(w.app),
                           endpoint_id=w.app.state.endpoint_id)
    job = "job-0f0f0f0f0f0f"
    led.reserve_job(env, job, session=w.app.session_token, worst_case=12.0, partition="workq", source=source,
                    native_id="777001.pbsserver", state=state, walltime_s=12 * H, rate=1.0, scheduler="pbs",
                    unheld=int(limit), ignore_owner=True)
    led.update_job(job, created_at=time.time() - days * DAY, **row)
    return env, job


@pytest.mark.parametrize("state", ["running", "queued", "held"])
@pytest.mark.parametrize("limit", [False, True])
async def test_an_old_adopted_job_never_seen_running_and_listed_no_more_reads_ended_its_hold_kept(pbs, state, limit):
    env, job = await _adopted_never_seen(pbs, days=16, limit=limit, state=state)
    led = governance._ledger(pbs.app)
    st = await sched_jobs.status(pbs.app, job)
    row = led.job(job)
    assert (row["state"], row["meter_source"], row["exit_code"]) == ("ended", governance.RAN_OUT, None), row
    assert row["reason"] == governance.GONE_REASON, row["reason"]
    assert governance.job_hold(row) == pytest.approx(12.0) and led.envelope(env)["committed"] == pytest.approx(12.0)
    # what is said of it is what is known: the scheduler lists it no more — never that it was read running, nor that a
    # time limit nobody knows ran out
    assert st.phase == "ended" and "has ended (unconfirmed)" in st.notice and "lists it" in st.notice, st.notice
    assert "as running" not in st.notice and "time limit" not in st.notice, st.notice
    whole = (await sched_jobs.status(pbs.app, env)).notice or ""
    assert "time limit" not in whole and f"{job} (777001.pbsserver) has ended" in whole, whole


OURS = [{"state": "queued"}, {"state": "held"}, {"state": "queued", "tasks": 4, "array_spec": "0-3"},
        {"state": "running", "tasks": 4, "array_spec": "0-3", "sched_state": "RUNNING"}]


@pytest.mark.parametrize("row", OURS, ids=["queued", "held", "a queued array", "an array"])
async def test_a_job_submitted_here_that_waited_and_is_listed_no_more_reads_ended_its_hold_kept(pbs, row):
    """Deleted by hand while it waited, on a server with no job history: no walltime bound counts for a job never read
    running, nor for an array, so it stayed live and every later stop asked about it. A day after it was last listed it
    is over, or once its envelope's deadline has passed; its worst case is still counted."""
    row = dict(row)
    state = row.pop("state")
    for days, deadline_in_s, ends in ((1 / 24, 5 * DAY, False), (16, 5 * DAY, True), (1 / 24, -10 * 60, True)):
        env, job = await _adopted_never_seen(pbs, days=16, state=state, deadline_in_s=deadline_in_s, source="submit_job",
                                             listed_at=time.time() - days * DAY, **row)
        led = governance._ledger(pbs.app)
        await sched_jobs.status(pbs.app, job)
        got = led.job(job)
        assert (got["state"] == "ended", got["state"] in JOB_LIVE) == (ends, not ends), (days, deadline_in_s, got)
        assert not ends or (got["meter_source"], got["reason"]) == (governance.RAN_OUT, governance.GONE_REASON), got
        assert governance.job_hold(got) == pytest.approx(12.0) and led.envelope(env)["committed"] == pytest.approx(12.0)
        assert [j["id"] for j in await sched_jobs.billing_jobs(pbs.app)] == ([] if ends else [job])
        for table, ident in (("job", job), ("envelope", env)):
            led._con.execute(f"delete from {table} where id = ?", (ident,))


def test_a_job_with_no_time_to_count_from_has_no_such_end():
    j = {"source": "adopt", "state": "queued", "native_id": "1", "created_at": None}
    assert governance.unlisted_stale_at(j, None) is None and governance.unlisted_stale_at(j, 5.0) is None
    assert governance.unlisted_stale_at({**j, "listed_at": 7.0}, None) == 7.0 + governance.UNLISTED_STALE_S
    assert governance.unlisted_stale_at({**j, "listed_at": 7.0, "source": "campaign_block"}, None) is None


@pytest.mark.parametrize("limit", [False, True])
async def test_a_fresh_adopted_job_listed_no_more_is_not_ended_yet(pbs, limit):
    """An hour after its adoption, in an open envelope: one reading that lists it nowhere is not enough."""
    _env, job = await _adopted_never_seen(pbs, days=1 / 24, limit=limit)
    st = await sched_jobs.status(pbs.app, job)
    row = governance._ledger(pbs.app).job(job)
    assert row["state"] == "running" and row["meter_source"] == "missing" and st.phase == "running", (st.phase, row)
    assert [j["id"] for j in await sched_jobs.billing_jobs(pbs.app)] == [job]


async def test_a_fresh_adopted_job_listed_no_more_is_ended_once_its_envelopes_deadline_has_passed(pbs):
    _env, job = await _adopted_never_seen(pbs, days=1 / 24, deadline_in_s=-10 * 60)
    await sched_jobs.status(pbs.app, job)
    row = governance._ledger(pbs.app).job(job)
    assert row["state"] == "ended" and governance.job_hold(row) == pytest.approx(12.0), row


@pytest.mark.parametrize("wrong", [{"qselect_fail": True}, {"listed": True}])
async def test_an_old_adopted_job_is_kept_while_the_listing_fails_or_still_lists_it(pbs, wrong):
    """Only its absence from a listing that answered ends it: not a failed read, and not its age."""
    _env, job = await _adopted_never_seen(pbs, days=16)
    led = governance._ledger(pbs.app)
    if wrong.pop("listed", False):
        nid = pbs.sched.add_job(name="mine", state="PENDING", timelimit_min=600)
        led.update_job(job, native_id=f"{nid}.pbsserver", state="queued")
    pbs.sched.knob(**wrong)
    await sched_jobs.status(pbs.app, job)
    assert led.job(job)["state"] in JOB_LIVE, led.job(job)


@pytest.mark.parametrize("source", ["adopt", "submit_job"])
async def test_an_old_adopted_job_squeue_alone_lists_is_kept_from_when_it_was_last_listed(slurm, source):
    """A job queued behind a dependency may be in squeue's listing and not in sacct's, which alone moves `metered_at`.
    One listing that lacked it, seconds after one that had it, ended it two days after its adoption, and a stop then
    said `down` beside a job that could still start. Its day counts from its last listing, after a revival too."""
    nid = slurm.sched.add_job(name="mine", state="PENDING", reason="Dependency", timelimit_min=600)
    _env, job = await _adopted_never_seen(slurm, days=2, limit=True, state="queued", source=source)
    led = governance._ledger(slurm.app)
    led.update_job(job, native_id=nid)
    slurm.sched.knob(hide_sacct=[nid])
    for _ in range(2):   # (the second time as a job that came back)
        assert (await sched_jobs.status(slurm.app, job)).phase == "queued" and led.job(job)["metered_at"] is None
        slurm.sched.knob(hide_sacct=[nid], hide_squeue=[nid])
        await sched_jobs.status(slurm.app, job)
        assert led.job(job)["state"] in JOB_LIVE, led.job(job)
        assert [j["id"] for j in await sched_jobs.billing_jobs(slurm.app)] == [job]
        led.update_job(job, listed_at=time.time() - 25 * H)
        await sched_jobs.status(slurm.app, job)
        assert led.job(job)["state"] == "ended", led.job(job)
        slurm.sched.knob(hide_sacct=[nid], hide_squeue=[])


@pytest.mark.parametrize("source, state", [("adopt", "running"), ("submit_job", "queued")])
async def test_an_old_adopted_job_ended_so_is_live_again_once_the_scheduler_lists_it(pbs, source, state):
    _env, job = await _adopted_never_seen(pbs, days=16, source=source, state=state)
    led = governance._ledger(pbs.app)
    await sched_jobs.status(pbs.app, job)
    assert led.job(job)["state"] == "ended"
    nid = pbs.sched.add_job(name="mine", state="RUNNING", start_time=time.time() - H, timelimit_min=600)
    led.update_job(job, native_id=f"{nid}.pbsserver")
    st = await sched_jobs.status(pbs.app, job)
    assert st.phase == "running" and led.job(job)["ended_at"] is None, (st.phase, led.job(job))


# ==== the maintainer's decision 2 (2026-12-17): an abort at the deadline cancels only what the reading lists live ====

def _abort_note(words: str | None, env: str) -> str:
    """The once-only note of a tick's abort at the envelope's deadline, as a status of the envelope opens with it."""
    words = words or ""
    at = words.find(f"Envelope {env}'s deadline passed; it was set to abort")
    end = words.find(f" {env}: ", at)
    return words[at:end if end > at else len(words)] if at >= 0 else ""


async def _abort_envelope(w) -> tuple[str, str, str, str, str]:
    """An earlier session's envelope set to abort at its deadline, with two 48 h jobs read RUNNING just now: one the
    scheduler still runs, one it lists no more (gone from its history) — its deadline then passed."""
    a = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="48:00:00",
                         envelope={"cap": 400, "deadline_hours": 72, "at_deadline": "abort"})
    b = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="48:00:00")
    env = a.envelope.envelope_id
    for out in (a, b):
        w.sched.set(out.job.native_id.split(".")[0], state="RUNNING", start_time=time.time() - H)
        await sched_jobs.status(w.app, out.job.job_id)
    led = governance._ledger(w.app)
    led.update_envelope(env, deadline=time.time() - 60, metered_at=time.time() - 600)
    _forget(w.sched, b.job.native_id)
    w.app.ledger.close()
    return env, a.job.job_id, a.job.native_id, b.job.job_id, b.job.native_id


async def test_decision_2_a_background_abort_cancels_only_the_job_the_reading_lists_live_and_says_it_once(pbs,
                                                                                                          binds):
    env, ja, na, jb, nb = await _abort_envelope(pbs)
    app = _later_session(pbs)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    sent = pbs.sched.calls("qdel")
    assert any(na in " ".join(c) for c in sent), sent
    assert not any(nb in " ".join(c) for c in sent), sent            # never by number, a job it lists no more
    st = await sched_jobs.status(app, env)
    note = _abort_note(st.notice, env)
    assert f"sent the cancel of {ja} ({na}), which the scheduler lists no more" in note, note
    assert jb not in note and "cancelled" not in note, note           # what was seen, never the exit code's word
    again = await sched_jobs.status(app, env)
    assert "set to abort" not in (again.notice or ""), again.notice   # said once
    other = app.for_client(Core(app).new_client())                    # …and once to another client of the server
    assert "set to abort" in ((await sched_jobs.status(other, ja)).notice or "")
    assert "set to abort" not in ((await sched_jobs.status(other, env)).notice or "")


async def test_decision_2_with_the_live_listing_unread_nothing_is_cancelled_and_the_abort_waits(pbs, binds):
    env, ja, na, _jb, _nb = await _abort_envelope(pbs)
    app = _later_session(pbs)
    led = governance._ledger(app)
    pbs.sched.knob(qselect_fail=True)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    assert pbs.sched.calls("qdel") == []
    assert led.envelope(env)["state"] == "open"                       # not moved on: the next reading aborts
    pbs.sched.knob(qselect_fail=False)
    st = await sched_jobs.status(app, env)
    assert any(na in " ".join(c) for c in pbs.sched.calls("qdel"))
    assert f"sent the cancel of {ja} ({na})" in _abort_note(st.notice, env), st.notice


# ==== review round 2 of #398 ===========================================================================================

async def test_r2_c1_a_job_that_finished_on_its_own_is_never_said_cancelled_by_hpc_bridge(pbs, binds, monkeypatch):
    """C1: the abort's note said "hpc-bridge cancelled job-…" from the qdel's exit status alone; a job listed RUNNING
    that completed on its own before the qdel reached it was said cancelled, while its status then read done. The note
    says what was seen after the cancel (its own listing, as the cancel tool reads it): sent, and listed no more —
    ended, by the cancel or on its own, not known; the job reads ended at once, done once the accounting says so."""
    env, ja, na, _jb, _nb = await _abort_envelope(pbs)
    app = _later_session(pbs)
    real = sched_channel._scancel

    async def finishes_first(ap, natives, **kw):   # it completes on its own after the read, before the qdel
        pbs.sched.set(na.split(".")[0], state="COMPLETED", end_time=time.time() - 1)
        return await real(ap, natives, **kw)

    monkeypatch.setattr(sched_channel, "_scancel", finishes_first)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    monkeypatch.setattr(sched_channel, "_scancel", real)
    led = governance._ledger(app)
    assert led.job(ja)["state"] == "ended" and led.job(ja)["meter_source"] == "unlisted", led.job(ja)
    st = await sched_jobs.status(app, env)
    note = _abort_note(st.notice, env)
    assert f"sent the cancel of {ja} ({na}), which the scheduler lists no more" in note, note
    assert "not known" in note and "cancelled" not in note, note
    job = await sched_jobs.status(app, ja)
    assert job.phase == "done", job                                  # the scheduler: it completed by itself


async def test_r2_c1_on_slurm_a_job_squeue_lists_completing_is_never_sent_the_abort(slurm, binds):
    """C1: a Slurm job that finished on its own and is still on its way out (squeue lists it COMPLETING) is in the live
    listing, but not queued or running: the abort leaves it alone, and the note never names it."""
    w = slurm
    a = await _confirmed(w.app, command="sleep 3600", walltime="48:00:00",
                         envelope={"cap": 400, "deadline_hours": 72, "at_deadline": "abort"})
    b = await _confirmed(w.app, command="sleep 3600", walltime="48:00:00")
    for out in (a, b):
        w.sched.set(out.job.native_id, state="RUNNING", elapsed=int(H), start_time=time.time() - H)
        await sched_jobs.status(w.app, out.job.job_id)
    w.sched.set(b.job.native_id, state="COMPLETING")
    led = governance._ledger(w.app)
    led.update_envelope(a.envelope.envelope_id, deadline=time.time() - 60, metered_at=time.time() - 600)
    w.app.ledger.close()
    app = _later_session(w)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    sent = [" ".join(c) for c in w.sched.calls("scancel")]
    assert any(a.job.native_id in c for c in sent) and not any(b.job.native_id in c for c in sent), sent
    note = _abort_note((await sched_jobs.status(app, a.envelope.envelope_id)).notice, a.envelope.envelope_id)
    assert a.job.job_id in note and b.job.job_id not in note, note


async def test_r2_c1_on_slurm_with_squeue_timed_out_and_sacct_ok_the_abort_waits(slurm, binds, monkeypatch):
    """The live listing is squeue: with it timed out (sacct answering), nothing is cancelled and the envelope waits —
    said once by its status — for a reading whose squeue answers, which aborts it."""
    from tests.test_issues_368_367 import _squeue_timed_out

    w = slurm
    a = await _confirmed(w.app, command="sleep 3600", walltime="48:00:00",
                         envelope={"cap": 400, "deadline_hours": 72, "at_deadline": "abort"})
    w.sched.set(a.job.native_id, state="RUNNING", elapsed=int(H), start_time=time.time() - H)
    await sched_jobs.status(w.app, a.job.job_id)
    env = a.envelope.envelope_id
    governance._ledger(w.app).update_envelope(env, deadline=time.time() - 60, metered_at=time.time() - 600)
    w.app.ledger.close()
    app = _later_session(w)
    real = sched_channel._login
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(real))
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    assert w.sched.calls("scancel") == []
    led = governance._ledger(app)
    assert led.envelope(env)["state"] == "open", led.envelope(env)
    first = await sched_jobs.status(app, env)
    assert "its abort waits for a reading" in (first.notice or ""), first.notice
    second = await sched_jobs.status(app, env)
    assert "its abort waits for a reading" not in (second.notice or ""), second.notice    # said once
    other = app.for_client(Core(app).new_client())                                        # …to each client
    assert "its abort waits for a reading" in ((await sched_jobs.status(other, env)).notice or "")
    monkeypatch.setattr(sched_channel, "_login", real)
    st = await sched_jobs.status(app, env)
    assert any(a.job.native_id in " ".join(c) for c in w.sched.calls("scancel"))
    assert f"sent the cancel of {a.job.job_id}" in _abort_note(st.notice, env), st.notice


async def test_r2_c2_a_job_that_ended_once_and_ran_again_is_never_reopened_by_an_older_reading(pbs, binds, monkeypatch):
    """C2: `ended_at` was stamped only when empty, so a job that ended once (failed) and was read running again
    (rerun) kept its OLD end time; another server's cancel then recorded its end with it, and a reading that went out
    before that cancel wrote the job back `running`. Every live → ended stamps the time anew; a revive clears it."""
    w = pbs
    a = await _confirmed(w.app, command="sleep 3600", partition="workq", walltime="48:00:00",
                         envelope={"cap": 400, "deadline_hours": 72})
    nid, jid = a.job.native_id.split(".")[0], a.job.job_id
    led = governance._ledger(w.app)
    w.sched.set(nid, state="RUNNING", start_time=time.time() - 2 * H)
    await sched_jobs.status(w.app, jid)
    w.sched.set(nid, state="FAILED", end_time=time.time() - H)
    await sched_jobs.status(w.app, jid)
    assert led.job(jid)["state"] == "failed" and led.job(jid)["ended_at"]
    w.sched.set(nid, state="RUNNING", start_time=time.time() - 60, end_time=None)     # rerun
    await sched_jobs.status(w.app, jid)
    assert led.job(jid)["state"] == "running" and led.job(jid)["ended_at"] is None, led.job(jid)
    _days_ago(w.app, a.envelope.envelope_id, 1)
    w.app.ledger.close()

    app = _later_session(w)
    _real, held, go = _hold_catch_up(monkeypatch, app, after=True)
    await server._connect_facility(app, FACILITY)
    await asyncio.wait_for(held.wait(), 30)              # read RUNNING; not yet written
    other = _later_session(w)
    other.batch_autoloop = False
    await asyncio.wait_for(sched_jobs.cancel(other, jid, "abort"), 30)
    led = governance._ledger(app)
    before = led.job(jid)
    assert before["state"] not in governance.JOB_LIVE, before
    go.set()
    await _caught_up(app)
    assert led.job(jid)["state"] == before["state"], (before["state"], led.job(jid)["state"])


async def test_r2_c3_a_rebind_while_the_deadline_cancel_is_out_keeps_its_note_and_moves_the_envelope(pbs, binds,
                                                                                                     monkeypatch):
    """C3: the tick returned at `_rebound` right after its qdel — before the note was recorded and the envelope moved
    on — so a cancel that went (the catch-up's tick is no call the re-bind guard counts) was never said. The note and
    the envelope's move are written first."""
    env, ja, na, _jb, _nb = await _abort_envelope(pbs)
    app = _later_session(pbs)
    real = sched_channel._scancel
    eid = app.state.endpoint_id

    async def rebound_meanwhile(ap, natives, **kw):
        said = await real(ap, natives, **kw)            # the qdel went, and ran
        ap.state.endpoint_id = "eid-rebuilt-0000"       # the session's endpoint changed while it was out
        return said

    monkeypatch.setattr(sched_channel, "_scancel", rebound_meanwhile)
    await server._connect_facility(app, FACILITY)
    await _caught_up(app)
    monkeypatch.setattr(sched_channel, "_scancel", real)
    assert any(na in " ".join(c) for c in pbs.sched.calls("qdel"))
    assert governance._ledger(app).envelope(env)["state"] in ("draining", "closed")
    app.state.endpoint_id = eid
    st = await sched_jobs.status(app, env)
    assert f"sent the cancel of {ja} ({na})" in _abort_note(st.notice, env), st.notice


def test_r2_decision_1_still_leaves_an_array_a_job_last_read_queued_and_an_adopted_job_with_no_limit():
    """Unlisted by a live listing that answered, the bound still needs a job last seen running, of one task, with a
    time limit of its own: an array's tasks, a queued job's start, an unlimited adopted job's end are not known."""
    old = time.time() - 30 * DAY
    running = {"id": "job-0e0e0e0e0e0e", "state": "running", "source": "submit_job", "native_id": "4343",
               "meter_source": "missing", "sched_state": "RUNNING", "metered_at": old, "live_seen_at": old,
               "walltime_s": H, "tasks": 1}
    assert governance.ran_out_at(running, unlisted=True) is not None
    assert governance.ran_out_at({**running, "tasks": 4, "array_spec": "1-4"}, unlisted=True) is None
    assert governance.ran_out_at({**running, "sched_state": "PENDING", "state": "queued"}, unlisted=True) is None
    adopted = {**running, "source": "adopt"}
    assert governance.ran_out_at({**adopted, "unheld": 1}, unlisted=True) is not None
    assert governance.ran_out_at({**adopted, "unheld": 0, "walltime_s": 30 * DAY + H}, unlisted=True) is None
    assert governance.ran_out_at({**adopted, "unheld": 1}, unlisted=False) is None          # only the listing ends it


def test_an_envelope_holding_a_metered_block_reservation_is_caught_up_an_unlinked_one_is_not(tmp_path):
    """Step 2 of the one spend system (vault `Planned/One spend system.md` §6): a compute block's reservation the meter
    reads — its block's job linked to it (`governance.ticked`) — is a job a bind's catch-up reads, so one a stop left live
    is settled there too; one with no job linked holds its worst case and is not read. Red on 6e32375 (a block
    reservation was never read)."""
    from hpc_bridge.ledger import Ledger, Owner

    now = time.time()
    led = Ledger.open(tmp_path)
    for eid in ("env-00000000000a", "env-00000000000b"):
        led.add_envelope(eid, facility="fac", account=None, unit="billing units", cap=100.0, deadline=now + 3600,
                         approved_by="s1", owner=Owner.here(), now=now - 3600)
    led.reserve_job("env-00000000000a", "job-00000000000a", session="s1", worst_case=4.2, source="pool_block",
                    native_id="5001", state="running", now=now - 3600)
    led.reserve_job("env-00000000000b", "job-00000000000b", session="s1", worst_case=4.2, source="pool_block",
                    now=now - 3600)
    assert [e["id"] for e in governance._stale_envelopes(led, "fac", now)] == ["env-00000000000a"]
