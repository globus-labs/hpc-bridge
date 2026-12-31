"""One wait for everything that takes time: `wait_for(ids, wait_s)`, and `status(id, wait_s)` for every kind of id
(hpc_bridge.waits).

Before: `status(wait_s)` waited for a batch only and was ignored for the rest, so an agent with a job, a batch and a
command out polled each in turn. The rules a wait keeps, each with its test here:

- it holds nothing while it rests: a connect_facility or a teardown_endpoint goes through at once, and ends it for the
  ids of that facility;
- one read of a facility's scheduler serves all that is waited for there, by every wait of the session, every
  SCHEDULER_S, and none is sent while a command holds hpc-bridge's login channel; ids of a facility not connected are
  read from the ledger alone;
- it takes nothing: a command's output is still poll_task's, also once the call was stopped (Esc), and how it ended is
  said in poll_task's own word;
- what is unknown, over, or new at the first look answers at once;
- a row or an array task that ends cleanly does not end it, nor an array that waits between two tasks, nor an error
  taken back; one more error, a change of state, a swarm's node ready and the end of the whole do;
- a swarm's worker learns nothing of an id outside its swarm, nor the session's spend;
- wait_for takes over nothing whose hpc-bridge server is gone: it says so at once, and that its status does;
- the answer's `session_spend` is that of after the wait;
- a read that fails or hangs on one facility neither ends nor holds up the wait on the others.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import itertools
import json
import math
import os
import sqlite3
import threading
import time
import uuid
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    bring_up,
    changes,
    envs,
    governance,
    ledger_session,
    sched_channel,
    sched_jobs,
    server,
    session_shell,
    stopping,
    swarm,
    swarm_nodes,
    swarm_sched,
    waits,
    warmth,
    work_queue,
)
from hpc_bridge.agents import Agent
from hpc_bridge.commands import LoginWorker
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.ledger import Ledger, LedgerError, Owner
from hpc_bridge.models import CancelResult, WaitResult
from hpc_bridge.runner import Look
from hpc_bridge.warmth import _shape_runtime
from tests.support.facility_pool import POOL, _opened, _pool_runners, _rows, world
from tests.support.node_block import node_jobs
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _facilities, _unbound_app, _warm_app
from tests.support.swarm_rows import set_node
from tests.swarm_world import BASH, HOSTS, pbs_world
from tests.test_batch_phase1 import _batch_app, _ok_report, _restart, _start
from tests.test_batch_phase2a import _confirmed
from tests.test_loaded_login_node import slurm
from tests.test_rebind_guard import connects
from tests.test_swarm_phase2 import COORD, OTHER_ROOT, W2, W3_OTHER, _call, _fake_globus, _ledger
from tests.test_swarm_phase3 import W1, _as, _assign, _clocked, _node_env, _on, _open, _running

_FIXTURES = (world, node_jobs, slurm, connects)   # pytest fixtures, used by name below
needs_bash = pytest.mark.skipif(BASH is None, reason="needs bash")
LIMIT_S = 30   # a ceiling for what must happen at once: far under the 90 s the waits here ask for


@pytest.fixture
def rests(monkeypatch):
    """The waits under test look every 10 ms, and a test acts while one rests (`await rests()`: it rested twice more,
    so every look before that is over). `held`: what a wait of `app` held whenever it rested — a facility's lock, a call
    in flight."""
    real, seen = waits._rest, asyncio.Condition()

    class Rests:
        def __init__(self) -> None:
            self.n, self.app, self.held = 0, None, []

        async def __call__(self, times: int = 2) -> None:
            async with seen:
                want = self.n + times
                await asyncio.wait_for(seen.wait_for(lambda: self.n >= want), LIMIT_S)

    rests = Rests()

    async def rest(news, s):
        for v in rests.app.views() if rests.app is not None else ():
            if v.lock.locked() or v.calls_in_flight:
                rests.held.append((v.here.key, v.lock.locked(), list(v.calls_in_flight.values())))
        async with seen:
            rests.n += 1
            seen.notify_all()
        await real(news, s)

    monkeypatch.setattr(waits, "_rest", rest)
    monkeypatch.setattr(waits, "POLL_S", 0.01)
    monkeypatch.setattr(waits, "NODE_S", 0.02)
    monkeypatch.setattr(waits, "NODE_REST_S", 0.02)
    monkeypatch.setattr(waits, "SERVER_S", 0.02, raising=False)
    monkeypatch.setattr(work_queue, "TICK_S", 0.02)
    return rests


@pytest.fixture
def ticks(monkeypatch):
    """The scheduler reads a wait sends (waits.tick), each answered at once: `calls` is (facility, its envelopes);
    `then[facility]` is awaited in the read, and answers it unless it returns None."""
    t = SimpleNamespace(calls=[], then={}, out=0, most=0)

    async def tick(app, *, envelope_ids=None, **_kw):
        key = app.here.key
        t.calls.append((key, tuple(envelope_ids or ())))
        t.out += 1
        t.most = max(t.most, t.out)
        try:
            await asyncio.sleep(0)
            got = await t.then[key]() if key in t.then else None
        finally:
            t.out -= 1
        return got or governance.Tick(True)

    monkeypatch.setattr(waits, "tick", tick)
    return t


def _jobs(session: Core, facility: str, n: int = 1, **fields) -> tuple[str, list[str]]:
    """An open envelope of this session on `facility`, with `n` jobs queued there: their ids, as the ledger has them."""
    app = session.app
    led, now = ledger_session.ledger_of(app), time.time()
    env = f"env-{uuid.uuid4().hex[:12]}"
    led.add_envelope(env, facility=facility, account=None, unit="node-hours", cap=1000.0, deadline=now + 86400,
                     approved_by=app.session_token, owner=ledger_session.owner_of(app), endpoint_id=f"ep-{facility}")
    jobs = []
    for i in range(n):
        jobs.append(f"job-{uuid.uuid4().hex[:12]}")
        led.reserve_job(env, jobs[-1], session=app.session_token, worst_case=1.0, walltime_s=3600.0, rate=1.0,
                        scheduler="slurm", deadline=now + 86400)
        led.update_job(jobs[-1], **{"native_id": str(100 + i), "state": "queued", "sched_state": "PENDING",
                                    "metered_at": now, **fields})
    return env, jobs


def _waiting(call) -> asyncio.Task:
    return asyncio.ensure_future(call)


async def _done(wait: asyncio.Task):
    return await asyncio.wait_for(wait, LIMIT_S)


def _by_id(out: WaitResult) -> dict:
    return {i.id: i for i in out.items}


async def _still_waits(rests, wait: asyncio.Task) -> None:
    await rests(4)
    assert not wait.done(), wait.result()


# ---- it looks when something changed ---------------------------------------------------------------------------------

async def _took(wait: asyncio.Task, change) -> float:
    """How long after `change` the resting `wait` answered."""
    await asyncio.sleep(2 * changes.ROUND_S)   # (it rests, and the last round of looks is over)
    assert not wait.done(), wait.result()
    at = time.monotonic()
    change()
    await _done(wait)
    return time.monotonic() - at


@pytest.mark.parametrize("what", ["a write to the ledger", "a command's result"])
async def test_a_change_in_this_process_ends_a_wait_at_once(what, ticks, monkeypatch):
    """…and not at its next look: there is none here. (The best of five: a busy machine is late now and then.)"""
    monkeypatch.setattr(waits, "POLL_S", 3600.0)
    took = []
    for _ in range(5):
        # (a session each: a second wait on one's facility has its first read later, and news waits GRACE_S for that)
        session, _bound = _facilities("alpha")
        if what == "a command's result":
            fut: concurrent.futures.Future = concurrent.futures.Future()
            ident = warmth._register_task(session.app, "compute", "default", "sleep 60", fut, 3600.0)
            by = threading.Thread(target=fut.set_result, args=(_Res(0, "out", ""),))   # as the SDK's own thread does
            took.append(await _took(_waiting(session.call().wait_for([ident], 90)), by.start))
        else:
            _env, [job] = _jobs(session, "alpha")
            took.append(await _took(_waiting(session.call().wait_for([job], 90)), lambda session=session, job=job: (
                session.app.ledger.update_job(job, state="running", sched_state="RUNNING"))))
    assert min(took) < 0.1, took


async def test_what_another_process_writes_is_found_at_the_next_look(ticks, monkeypatch):
    monkeypatch.setattr(waits, "POLL_S", 0.5)
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    other = Ledger.open()
    assert await _took(_waiting(session.call().wait_for([job], 90)), lambda: other.update_job(
        job, state="running", sched_state="RUNNING")) < LIMIT_S


async def test_a_look_that_changes_nothing_wakes_nobody(ticks, monkeypatch):
    """Neither a read of the ledger nor a write that touches no row: a wait's own look would else wake every other."""
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    pokes = []
    session.app.ledger.on_write = lambda: pokes.append(1)
    session.app.ledger.job(job)
    session.app.ledger.update_job("job-none", state="running")
    assert not pokes
    session.app.ledger.update_job(job, state="running")
    assert pokes == [1]


async def test_a_hundred_waits_are_woken_a_few_a_turn_and_a_round_begins_only_so_often(monkeypatch):
    monkeypatch.setattr(changes, "ROUND_S", 0.2)
    bus, loop = changes.Changes(), asyncio.get_running_loop()
    news = [asyncio.Event() for _ in range(100)]
    with contextlib.ExitStack() as hears:
        for n in news:
            hears.enter_context(bus.heard_by(n))
        began = loop.time()
        bus.poke()
        bus.poke()
        most = last = 0
        while last < 100:
            await asyncio.sleep(0)
            now = sum(n.is_set() for n in news)
            most, last = max(most, now - last), now
        assert most == changes.WAKE_EACH
        for n in news:
            n.clear()
        bus.poke()                                        # more, at once: heard of in the next round
        await asyncio.wait_for(news[0].wait(), LIMIT_S)
        assert loop.time() - began >= 0.2
        while bus._under_way:
            await asyncio.sleep(0)
    bus.poke()                                            # nobody listens any more
    assert not bus._poked and not bus._waits and not bus._due


def test_a_result_that_comes_in_after_the_loop_is_closed_raises_nothing():
    """On a thread of the Globus SDK's, where nobody would catch it."""
    bus = changes.Changes()
    wait = bus.heard_by(asyncio.Event())

    async def waits_on() -> None:
        wait.__enter__()

    asyncio.run(waits_on())
    bus.poke()
    assert bus._waits and not bus._poked


async def test_looks_that_take_long_leave_the_loop_to_the_others():
    """Something changes all the time, and a round of looks takes longer than `ROUND_S`: back to back, they would have
    the event loop to themselves."""
    bus, looks = changes.Changes(), [0.0]

    async def waits_on() -> None:
        news = asyncio.Event()
        with bus.heard_by(news):
            while True:
                await news.wait()
                news.clear()
                at = time.thread_time()
                while time.thread_time() - at < 0.02:     # its look
                    pass
                looks[0] += time.thread_time() - at

    calls = [asyncio.create_task(waits_on()) for _ in range(8)]
    began = time.monotonic()
    while time.monotonic() - began < 2:
        bus.poke()
        await asyncio.sleep(0.01)
    for c in calls:
        c.cancel()
    await asyncio.gather(*calls, return_exceptions=True)
    assert 0.16 <= looks[0] <= 0.35 * (time.monotonic() - began), looks


# ---- it holds nothing while it rests ---------------------------------------------------------------------------------

@pytest.mark.parametrize("tool", ["wait_for", "status"])
async def test_a_teardown_goes_through_at_once_during_a_wait_and_ends_it(tool, rests, ticks):
    session, _bound = _facilities("alpha", "beta")
    _env, [job] = _jobs(session, "alpha")
    _env, [other] = _jobs(session, "beta")
    rests.app = session.app
    call = session.call()
    wait = _waiting(call.wait_for([job, other], 90) if tool == "wait_for" else call.status(job, wait_s=90))
    await rests()
    down = await asyncio.wait_for(session.call(facility="alpha").teardown_endpoint(jobs="keep"), LIMIT_S)
    assert down.status == "draining" and down.reason != "call_in_flight", down
    out = await _done(wait)
    assert rests.held == []
    if tool == "status":
        assert out.reason == "endpoint_changed" and "endpoint" in out.notice, out
        return
    mine, theirs = out.items
    assert (out.phase, out.timed_out, out.woke) == ("changed", False, [job]), out
    assert (mine.error, mine.facility) == ("endpoint_changed", "alpha") and "alpha" in mine.note, mine
    assert (theirs.id, theirs.error, theirs.state, theirs.changed) == (other, None, "queued", False), theirs


async def test_a_repair_that_brings_another_endpoint_up_ends_a_wait_at_once(monkeypatch, ticks):
    """It writes nothing to the ledger, so it says so itself."""
    monkeypatch.setattr(waits, "POLL_S", 3600.0)
    monkeypatch.setattr(waits, "SCHEDULER_S", 3600.0)     # (a read's end would wake it as well)
    session, bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    app = session.app.on(bound["alpha"])
    wait = _waiting(session.call().wait_for([job], 90))
    await asyncio.sleep(2 * changes.ROUND_S)
    assert not wait.done()
    over = asyncio.get_running_loop().create_future()     # the facility's part of it
    over.set_result(("rebuilt it", "another-eid"))
    app.env_repair_tasks[app.state.endpoint_id] = over
    async with app.turns.one("login"):
        assert await warmth._repair_env(app, "login", "No module named 'jinja2'")
    assert app.state.endpoint_id == "another-eid"
    [item] = (await _done(wait)).items
    assert item.error == "endpoint_changed", item


async def test_a_status_whose_wait_ends_while_a_teardown_still_runs_says_that_the_endpoint_changed(rests, ticks):
    """The teardown's own writes wake the wait before the teardown is over, so the read after it is held off."""
    session, bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    app = session.app.on(bound["alpha"])
    wait = _waiting(session.call().status(job, wait_s=90))
    await rests()
    with sched_channel.rebind_guard(app, "teardown_endpoint", ""):
        app.state.endpoint_id = None
        out = await _done(wait)
    assert out.reason == "endpoint_changed" and "teardown_endpoint of alpha" in out.notice, out


@needs_bash
@pytest.mark.usefixtures("node_jobs")
@pytest.mark.parametrize("tool", ["wait_for", "status"])
async def test_a_connect_goes_through_at_once_during_a_wait_and_ends_it(tool, slurm, connects, rests):
    """With the scheduler's own reads: a wait's read is no call in flight either."""
    app = slurm.app
    job = (await _confirmed(app, command="sleep 3600", envelope={"cap": 20})).job.job_id
    rests.app = app
    call = Core(app).call()
    wait = _waiting(call.wait_for([job], 90) if tool == "wait_for" else call.status(job, wait_s=90))
    await rests()
    connects.then = lambda: setattr(app.state, "endpoint_id", "another-eid")
    res = await asyncio.wait_for(server._connect_facility(app, "fakehpc"), LIMIT_S)
    assert res.phase == "needs_account" and connects.calls == ["fakehpc"], res     # (`busy` where a call is in flight)
    out = await _done(wait)
    assert rests.held == []
    assert "endpoint_changed" in (out.reason if tool == "status" else out.items[0].error or ""), out


async def test_a_wait_on_a_batch_holds_nothing_either(rests):
    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    rests.app = app
    for call in (Core(app).call().wait_for([batch], 0.3), server._status(app, batch, wait_s=0.3)):
        await _done(_waiting(call))
    assert rests.n and rests.held == []


async def test_a_facility_taken_out_of_the_session_ends_the_wait_on_it(rests, ticks):
    session, bound = _facilities("alpha", "beta")
    _env, [job] = _jobs(session, "alpha")
    wait = _waiting(session.call().wait_for([job], 90))
    await rests()
    session.app.facility_manager.drop(bound["alpha"])
    [item] = (await _done(wait)).items
    assert item.error == "endpoint_changed" and "alpha is not connected any more" in item.note, item


# ---- one read of a scheduler for all that is waited for there --------------------------------------------------------

async def test_one_read_of_a_scheduler_a_cycle_serves_every_job_there(rests, ticks, monkeypatch):
    assert 5 <= waits.SCHEDULER_S <= 10
    session, _bound = _facilities("alpha", "beta")
    env_a, jobs_a = _jobs(session, "alpha", 10)
    env_b, jobs_b = _jobs(session, "beta", 2)
    out = await session.call().wait_for([*jobs_a, env_a, *jobs_b], 0.3)
    assert (out.phase, out.timed_out, out.woke) == ("timed_out", True, []), out
    assert sorted(ticks.calls) == [("alpha", (env_a,)), ("beta", (env_b,))]

    ticks.calls.clear()
    monkeypatch.setattr(waits, "SCHEDULER_S", 0.05)      # …and again a cycle later, never two at once on a facility
    wait = _waiting(session.call().wait_for([*jobs_a, env_a], 90))
    await rests(40)
    assert not wait.done() and 2 <= len(ticks.calls) < rests.n, (ticks.calls, rests.n)
    assert set(ticks.calls) == {("alpha", (env_a,))}
    wait.cancel()


async def test_waits_side_by_side_and_one_after_another_share_a_facilitys_reads(rests, ticks):
    """Six sub-agents that wait at once had sent six reads at once, and filled the login node's two workers."""
    assert 5 <= waits.JOIN_S <= waits.SCHEDULER_S <= 10
    session, _bound = _facilities("alpha", "beta")
    env, jobs = _jobs(session, "alpha", 6)
    _env, [other] = _jobs(session, "beta")
    outs = await asyncio.gather(*(session.call(facility=f).wait_for([j, other], 0.3)
                                  for j, f in zip(jobs, ["alpha", "beta"] * 3, strict=True)))
    assert all(o.timed_out and "not read" not in o.model_dump_json() for o in outs), outs
    assert [c for c in ticks.calls if c[0] == "alpha"] == [("alpha", (env,))] and len(ticks.calls) == 2, ticks.calls
    for wait_s in (0, 0.1):                               # …and one just after has that read too
        assert (await _done(_waiting(session.call().wait_for([jobs[0]], wait_s)))).timed_out
    assert len(ticks.calls) == 2, ticks.calls


async def test_a_wait_that_joins_a_read_under_way_gets_one_of_its_own_envelope(rests, ticks, monkeypatch):
    monkeypatch.setattr(waits, "JOIN_S", 0.2)
    session, _bound = _facilities("alpha")
    mine = [_jobs(session, "alpha") for _ in range(4)]
    go = asyncio.Event()

    async def held():
        await go.wait()

    ticks.then["alpha"] = held
    first = _waiting(session.call().wait_for([mine[0][1][0]], 90))
    await rests()
    joined = [_waiting(session.call().wait_for([ident], 0)) for ident in (mine[1][1][0], mine[2][0], mine[3][1][0])]
    await rests(10)
    assert ticks.calls == [("alpha", (mine[0][0],))] and not any(w.done() for w in joined), ticks.calls
    go.set()
    outs = [await _done(w) for w in joined]               # `wait_s=0`: each answers once a read of its own came back
    assert [o.timed_out for o in outs] == [True] * 3 and "not read" not in str(outs), outs
    assert ticks.calls[1:] == [("alpha", tuple(sorted(env for env, _ in mine)))] and ticks.most == 1, ticks.calls
    assert not first.done()
    first.cancel()


async def test_a_wait_just_after_a_read_of_other_envelopes_has_one_of_its_own_and_not_at_once(rests, ticks, monkeypatch):
    """JOIN_S after the last: long before the next is due, and never one read a wait in a row."""
    monkeypatch.setattr(waits, "JOIN_S", 0.3)
    monkeypatch.setattr(waits, "SCHEDULER_S", 3600.0)
    session, _bound = _facilities("alpha")
    mine, at = [_jobs(session, "alpha") for _ in range(3)], []

    async def when():
        at.append(time.monotonic())

    ticks.then["alpha"] = when
    for _env, [job] in mine:
        out = await _done(_waiting(session.call().wait_for([job], 0)))
        assert out.timed_out and "not read" not in out.items[0].note, out
    assert ticks.calls == [("alpha", (env,)) for env, _ in mine], ticks.calls
    assert all(later - before >= 0.3 for before, later in itertools.pairwise(at)), at


async def test_a_read_of_the_endpoint_before_is_not_this_ones(rests, ticks, monkeypatch):
    """The facility bound to another endpoint within the 8 s in which a read is shared."""
    session, bound = _facilities("alpha")
    monkeypatch.setattr(waits, "JOIN_S", 0.01)
    env, [job] = _jobs(session, "alpha")
    await _done(_waiting(session.call().wait_for([job], 0)))
    await _done(_waiting(session.call().wait_for([job], 0)))
    assert ticks.calls == [("alpha", (env,))]             # shared
    bound["alpha"].state.endpoint_id = "ep-other"
    session.app.ledger.update_envelope(env, endpoint_id="ep-other")
    await _done(_waiting(session.call().wait_for([job], 0)))
    assert ticks.calls == [("alpha", (env,))] * 2


@pytest.mark.parametrize("how", ["stopped", "over"])
async def test_a_wait_that_ends_leaves_the_read_another_one_waits_for(how, rests, ticks, monkeypatch):
    monkeypatch.setattr(waits, "SCHEDULER_S", 0.05)
    monkeypatch.setattr(waits, "GRACE_S", 0.05)
    session, _bound = _facilities("alpha")
    env, [job, other] = _jobs(session, "alpha", 2)
    led, go, ends = session.app.ledger, asyncio.Event(), []

    async def held():
        await go.wait()
        if ends:
            led.update_job(other, state="running", sched_state="RUNNING")

    ticks.then["alpha"] = held
    first = _waiting(session.call().wait_for([job], 90))   # it sends the read…
    await rests()
    second = _waiting(session.call().wait_for([other], 90))
    await rests()
    if how == "stopped":
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
    else:
        led.update_job(job, state="done", sched_state="COMPLETED", exit_code=0)
        assert (await _done(first)).woke == [job]
    await rests()
    assert ticks.calls == [("alpha", (env,))] and ticks.out == 1, ticks.calls
    go.set()                                              # …which the other wait has, and more after it
    while len(ticks.calls) < 4:
        await _still_waits(rests, second)
    ends.append(True)
    out = await _done(second)
    assert (out.woke, out.items[0].state) == ([other], "running") and ticks.most == 1, out
    await asyncio.wait_for(asyncio.gather(*session.app.reconciler.running(waits._READ)), LIMIT_S)
    sent = len(ticks.calls)
    await asyncio.sleep(0.2)                              # nobody waits: nobody asks
    assert len(ticks.calls) == sent and session.app.reconciler.running(waits._READ) == [], ticks.calls


@pytest.mark.parametrize("began", ["before it came back", "just after"])
async def test_a_read_cut_off_by_a_re_bind_is_not_taken_for_one(began, rests, ticks, monkeypatch):
    """The endpoint changed under it: it read nothing, so a wait that began since asks again."""
    monkeypatch.setattr(waits, "JOIN_S", 0.05)
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "alpha")
    go = asyncio.Event()

    async def cut():
        await go.wait()
        return governance.Tick(False, error="the endpoint changed", rebound=True) if len(ticks.calls) == 1 else None

    ticks.then["alpha"] = cut
    before = _waiting(session.call().wait_for([job], 90))
    await rests()
    session.app.state.endpoint_id = "another-eid"
    assert (await _done(before)).items[0].error == "endpoint_changed"
    if began == "just after":
        go.set()
        await asyncio.wait_for(asyncio.gather(*session.app.reconciler.running(waits._READ)), LIMIT_S)
    after = _waiting(session.call().wait_for([job], 0))
    if not go.is_set():
        await rests()
        go.set()
    out = await _done(after)
    assert out.timed_out and "not read" not in out.items[0].note and ticks.calls == [("alpha", (env,))] * 2, out


async def test_no_scheduler_read_is_sent_while_a_command_holds_the_login_channel(rests, ticks, monkeypatch):
    monkeypatch.setattr(waits, "SCHEDULER_S", 0.01)
    session, _bound = _facilities("alpha", "beta")
    held = {"alpha"}

    class Channel(LoginWorker):
        def busy(self, app):
            return "login-1" if app.here.key in held else None

    session.app.login_channel = Channel()
    for v in session.app.views():
        assert v.login_channel is session.app.login_channel
    _env, [job] = _jobs(session, "alpha")
    _env, [other] = _jobs(session, "beta")
    out = await session.call().wait_for([job, other], 0.2)
    assert {k for k, _ in ticks.calls} == {"beta"}, ticks.calls
    assert "not read just now (a command holds hpc-bridge's login channel)" in _by_id(out)[job].note, out
    assert "not read" not in _by_id(out)[other].note, out
    held.clear()                                          # let go: the next cycle asks
    assert "not read" not in (await session.call().wait_for([job], 0.2)).items[0].note
    assert "alpha" in {k for k, _ in ticks.calls}


async def test_ids_of_a_facility_not_connected_are_read_from_the_ledger_and_said_so(rests, ticks):
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "gamma")
    led = session.app.ledger
    wait = _waiting(session.call().wait_for([job, env], 90))
    await _still_waits(rests, wait)                       # no reason to end the wait by itself
    led.update_job(job, state="running", sched_state="RUNNING")     # another server's read
    out = await _done(wait)
    assert out.woke == [job] and ticks.calls == [], out   # (its envelope's state is as before)
    assert _by_id(out)[job].state == "running", out
    for item in out.items:
        assert item.facility == "gamma" and "gamma is not connected" in item.note and "ledger" in item.note, item


# ---- it takes nothing ------------------------------------------------------------------------------------------------

async def _long_command() -> tuple[Core, _FakeRunner, str]:
    app = _warm_app("")
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    session = Core(app)
    out = await session.call().run_shell("sleep 600; echo slept")
    assert out.phase == "running" and out.task_id, out
    return session, runner, out.task_id


async def test_a_command_that_ends_wakes_the_wait_and_its_output_is_still_poll_tasks(rests):
    session, runner, task = await _long_command()
    wait = _waiting(session.call().wait_for([task], 90))
    await _still_waits(rests, wait)
    runner.futures[-1].finish(_Res(0, "slept\n", ""))
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.kind, item.state, item.done, item.changed) == ([task], "task", "complete", True, True), out
    assert "slept" not in out.model_dump_json() and f"poll_task('{task}')" in item.note, out
    again = await session.call().wait_for([task], 90)     # still there: over already, it answers at once
    assert (again.phase, again.items[0].changed) == ("changed", False), again
    read = await session.call().poll_task(task)
    assert (read.phase, read.stdout) == ("complete", "slept\n"), read


@pytest.mark.parametrize(("ends", "state", "note"), [
    (lambda f: f.finish(_Res(0, "slept\n", "")), "complete", "exit code 0"),
    (lambda f: f.finish(_Res(3, "", "no such file\n")), "complete", "exit code 3"),   # (as poll_task: it ran)
    (lambda f: f.fail(RuntimeError("the worker was lost")), "failed", "no result came back"),
    (lambda f: f.cancel(), "failed", "cancelled"),
], ids=["exit 0", "exit 3", "failed", "cancelled"])
async def test_a_command_ends_in_poll_tasks_own_word(ends, state, note, rests):
    session, runner, task = await _long_command()
    wait = _waiting(session.call().wait_for([task], 90))
    await rests()
    ends(runner.futures[-1])
    [item] = (await _done(wait)).items
    assert (item.state, item.done, item.changed) == (state, True, True) and note in item.note, item
    assert (await session.call().poll_task(task)).phase == state


@pytest.mark.parametrize("how", ["read by another call", "its block was stopped"])
async def test_a_command_no_longer_held_here_is_never_said_to_be_complete(how, rests):
    session, runner, task = await _long_command()
    wait = _waiting(session.call().wait_for([task], 90))
    await rests()
    if how == "read by another call":                     # (its poll_task, between two looks of the wait)
        runner.futures[-1].finish(_Res(3, "", "no such file\n"))
        assert warmth._resolve_task(session.app, task).exit_code == 3
    else:
        warmth._drop_all_shapes(session.app, bank=True)   # (as a teardown and a re-connect do)
    [item] = (await _done(wait)).items
    assert (item.state, item.done, item.changed) == ("failed", True, True), item
    if how == "read by another call":
        assert "not known here" in item.note and "read by another call" in item.note and item.error is None, item
    else:
        assert item.error == "endpoint_changed", item
    assert (await session.call().poll_task(task)).phase == "failed"


@pytest.mark.parametrize("how", ["found at the service", "its block was stopped", "its endpoint is gone",
                                 "an install presumed lost"])
async def test_what_ends_a_command_without_its_result_landing_wakes_the_wait_too(how, monkeypatch, ticks):
    monkeypatch.setattr(waits, "POLL_S", 3600.0)
    session, runner, task = await _long_command()
    wait = _waiting(session.call().wait_for([task], 90))
    await asyncio.sleep(2 * changes.ROUND_S)
    assert not wait.done()
    if how == "found at the service":                     # by another call's poll_task, which asked by the task's id
        async def look_up(_fut, force=False):
            return Look(state="success", result=_Res(0, "slept\n", ""))

        runner.look_up = look_up
        await session.call().poll_task(task, 0)
    elif how == "its endpoint is gone":                   # found by another call's poll_task as well
        session.app.facility.workers = 0
        assert "ORPHANED" in (await session.call().poll_task(task, 0)).notice
    elif how == "an install presumed lost":               # past its ceiling, when the next one is asked for
        handle = session.app.tasks[task]
        handle.session_id, handle.ceiling_s = "install", -1e6
        assert (await swarm_sched.install(session.app, "https://exchange.example.invalid/v1", "install"))[0] == "failed"
    else:
        warmth._drain_shape_tasks(session.app, "compute")
    [item] = (await _done(wait)).items
    assert item.done, item


@pytest.mark.parametrize("by", ["guard", "env"])
async def test_a_command_refused_on_its_node_is_not_said_to_have_run(by, rests):
    """It reached another job than its block's, or its environment would not start: poll_task says what to do next."""
    session, runner, task = await _long_command()
    handle, nonce = session.app.tasks[task], "ab" * 8
    if by == "guard":
        handle.guard = session_shell.Guard(job="1001", nonce=nonce)
        res = _Res(session_shell.WRONG_BLOCK_EXIT, "", f"{session_shell.WRONG_BLOCK_MARKER} {nonce} 1002\n")
    else:
        handle.env = (nonce, None)
        res = _Res(envs.ENV_RC, "", f"{envs.REFUSED} {nonce} gone {'cd' * 8} no such directory\n")
    runner.futures[-1].finish(res)
    [item] = (await _done(_waiting(session.call().wait_for([task], 90)))).items
    assert (item.state, item.done) == ("failed", True) and "did not run" in item.note, item
    assert task in session.app.tasks                      # only looked at


async def test_a_wait_stopped_by_the_user_takes_nothing_and_leaves_its_read_to_finish(rests, ticks):
    """Esc: the command's output stays, and a scheduler read under way is not cut short (what it reads is written to the
    ledger; cut, its command would still hold the login channel)."""
    session, runner, task = await _long_command()
    session.app.machine = "alpha"
    env, [job] = _jobs(session, "alpha")
    go, read = asyncio.Event(), []

    async def slow():
        await go.wait()
        read.append(sched_channel.SSH_RIDES.get())

    ticks.then["alpha"] = slow
    wait = _waiting(session.call().wait_for([task, job], 90))
    await rests()
    wait.cancel()
    with pytest.raises(asyncio.CancelledError):
        await wait
    left = session.app.reconciler.running(waits._READ)     # the server's to end, as all its background work
    assert ticks.calls == [("alpha", (env,))] and len(left) == 1
    go.set()
    await asyncio.wait_for(asyncio.gather(*left), LIMIT_S)
    # it finished, and asked nothing more; no answer says what it does, so it never uses the user's own SSH connection
    assert read == [sched_channel.DETACHED] and len(ticks.calls) == 1
    runner.futures[-1].finish(_Res(0, "slept\n", ""))
    assert (await session.call().poll_task(task)).stdout == "slept\n"


# ---- the first look --------------------------------------------------------------------------------------------------

async def test_what_is_unknown_or_over_answers_at_once(rests, ticks):
    session, _bound = _facilities("alpha")
    _env, [job, over] = _jobs(session, "alpha", 2)
    session.app.ledger.update_job(over, state="done", sched_state="COMPLETED", exit_code=0)
    made_up = ["job-ffffffffffff", "batch-ffffffffffff", "env-ffffffffffff", "camp-ffffffffffff", "swm-ffffffffffff",
               "compute-9", "login-9", "hnd-ffffffffffff.1", "block:alpha", ""]
    for ident in [*made_up, over]:
        out = await _done(_waiting(session.call().wait_for([job, ident], 90)))
        item = _by_id(out)[ident]
        assert (out.phase, out.timed_out, out.woke) == ("changed", False, [ident]), out
        assert "Leave the ids in `woke` out of the next wait" in out.notice, out
        if ident == over:
            assert (item.state, item.done, item.changed, item.error) == ("done", True, False, None), item
            assert "exit code 0" in item.note, item
        else:
            assert (item.kind, item.state, item.done, item.error) == (None, "unknown", False, "unknown_id"), item


async def test_what_the_first_read_finds_new_answers_at_once(rests, ticks):
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")

    async def runs():
        session.app.ledger.update_job(job, state="running", sched_state="RUNNING")

    ticks.then["alpha"] = runs
    out = await _done(_waiting(session.call().wait_for([job], 90)))
    assert (out.woke, out.items[0].state, out.items[0].changed) == ([job], "running", True), out
    assert len(ticks.calls) == 1 and out.notice is None, (ticks.calls, out)


async def test_a_look_with_no_wait_makes_the_first_read_all_the_same(rests, ticks):
    for wait_s in (0, -5, math.nan):
        ticks.calls.clear()
        session, _bound = _facilities("alpha")            # (one just after another has the other's read)
        _env, [job] = _jobs(session, "alpha")
        out = await _done(_waiting(session.call().wait_for([job], wait_s)))
        assert out.timed_out and len(ticks.calls) == 1, (wait_s, out)


async def test_news_in_hand_waits_for_the_first_reads_only_so_long(rests, ticks, monkeypatch):
    """What is known at once is not held back by a facility slow to answer: it is waited for GRACE_S."""
    monkeypatch.setattr(waits, "GRACE_S", 0.1)
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    ticks.then["alpha"] = asyncio.Event().wait            # never answers
    out = await _done(_waiting(session.call().wait_for([job, "compute-9"], 90)))
    assert out.woke == ["compute-9"] and out.waited_s < LIMIT_S, out
    assert "not read just now (no answer yet)" in _by_id(out)[job].note, out
    await session.app.reconciler.close()


# ---- what ends a wait, and what does not -----------------------------------------------------------------------------

async def test_a_row_that_ends_cleanly_does_not_end_a_wait_and_one_that_fails_does(rests):
    app, _rt, runner = await _batch_app(workers=3)        # a window of 2
    batch = (await _start(app, n=6)).batch_id
    led = app.ledger
    wait = _waiting(Core(app).call().wait_for([batch], 90))
    await rests()
    for i in range(2):
        runner.futures[i].finish(_ok_report(i))
        while led.counts(batch)["done"] <= i:             # the wait's own passes collect it
            await rests()
        await _still_waits(rests, wait)
    runner.futures[2].finish(_ok_report(2, rc=3))
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.kind, item.changed, item.done) == ([batch], "batch", True, False), out
    assert "2 of 6 rows done" in item.note and "1 failed" in item.note, item


async def test_the_end_of_the_whole_batch_ends_a_wait(rests):
    app, _rt, runner = await _batch_app(workers=3)
    batch = (await _start(app, n=2)).batch_id
    wait = _waiting(Core(app).call().wait_for([batch], 90))
    await rests()
    for i in range(2):
        runner.futures[i].finish(_ok_report(i))
    out = await _done(wait)
    assert (out.items[0].state, out.items[0].done) == ("done", True) and "2 of 2 rows done" in out.items[0].note, out


async def test_array_tasks_that_end_cleanly_do_not_end_a_wait(rests, ticks):
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "alpha", state="running", sched_state="RUNNING", tasks=8,
                       array_counts=json.dumps({"RUNNING": 8}))
    wait = _waiting(session.call().wait_for([job, env], 90))
    await rests()
    for n in range(1, 4):
        session.app.ledger.update_job(job, array_counts=json.dumps({"RUNNING": 8 - n, "COMPLETED": n}))
        await _still_waits(rests, wait)
    wait.cancel()


async def test_a_throttled_array_between_two_tasks_does_not_end_a_wait(rests, ticks):
    """An array that runs one task at a time reads PENDING whenever one ended and the next has not begun."""
    session, _bound = _facilities("alpha")
    counts = [{"RUNNING": 1, "PENDING": 3}, {"COMPLETED": 1, "PENDING": 3}, {"COMPLETED": 1, "RUNNING": 1, "PENDING": 2},
              {"COMPLETED": 2, "PENDING": 2}]
    env, [job] = _jobs(session, "alpha", state="running", sched_state="RUNNING", tasks=4,
                       array_counts=json.dumps(counts[0]))
    wait = _waiting(session.call().wait_for([job, env], 90))
    await rests()
    for now in counts[1:]:
        state = ("running", "RUNNING") if "RUNNING" in now else ("queued", "PENDING")
        session.app.ledger.update_job(job, state=state[0], sched_state=state[1], array_counts=json.dumps(now))
        await _still_waits(rests, wait)
    session.app.ledger.update_job(job, array_counts=json.dumps({"PENDING": 4}))    # the whole of it is requeued
    assert (await _done(wait)).woke == [job]


async def test_a_running_job_put_back_in_the_queue_ends_a_wait(rests, ticks):
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha", state="running", sched_state="RUNNING",
                        array_counts=json.dumps({"RUNNING": 1}))
    wait = _waiting(session.call().wait_for([job], 90))
    await _still_waits(rests, wait)
    session.app.ledger.update_job(job, state="queued", sched_state="PENDING")      # (squeue's word: no counts)
    out = await _done(wait)
    assert (out.woke, out.items[0].state) == ([job], "queued"), out


async def test_an_error_taken_back_does_not_end_a_wait(rests, ticks):
    """A task that failed and was requeued, a row given up for lost whose result came after all."""
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "alpha", state="running", sched_state="RUNNING", tasks=8,
                       array_counts=json.dumps({"RUNNING": 5, "FAILED": 3}))
    wait = _waiting(session.call().wait_for([job, env], 90))
    await rests()
    for failed in (1, 3):                                 # …and back to what it was when the wait began
        session.app.ledger.update_job(job, array_counts=json.dumps({"RUNNING": 8 - failed, "FAILED": failed}))
        await _still_waits(rests, wait)
    session.app.ledger.update_job(job, array_counts=json.dumps({"RUNNING": 4, "FAILED": 4}))
    assert (await _done(wait)).woke == [job, env]

    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    row = app.ledger.tasks(batch)[0]
    assert app.ledger.settle(batch, row["idx"], row["attempt"], "presumed_lost")
    wait = _waiting(Core(app).call().wait_for([batch], 90))
    await rests()
    assert app.ledger.settle(batch, row["idx"], row["attempt"], "done")
    await _still_waits(rests, wait)
    row = app.ledger.tasks(batch)[1]
    assert app.ledger.settle(batch, row["idx"], row["attempt"], "failed")
    assert (await _done(wait)).woke == [batch]


@pytest.mark.parametrize("bad", ["FAILED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "CANCELLED"])
async def test_an_array_task_that_ends_badly_ends_a_wait(bad, rests, ticks):
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "alpha", state="running", sched_state="RUNNING", tasks=8,
                       array_counts=json.dumps({"RUNNING": 6, "COMPLETED": 1, bad: 1}))
    wait = _waiting(session.call().wait_for([job, env], 90))
    await _still_waits(rests, wait)                       # one that had failed before is no news
    session.app.ledger.update_job(job, array_counts=json.dumps({"RUNNING": 5, "COMPLETED": 1, bad: 2}))
    out = await _done(wait)
    assert out.woke == [job, env] and f"2 {bad}" in out.items[0].note, out
    assert not any(i.done for i in out.items), out


@pytest.mark.parametrize(("fields", "state", "done"), [
    ({"state": "running", "sched_state": "RUNNING"}, "running", False),
    ({"state": "submit_unknown"}, "queued", False),        # (whether it was taken at all: the agent is to ask)
    ({"state": "done", "sched_state": "COMPLETED", "exit_code": 0}, "done", True),
    ({"state": "failed", "sched_state": "FAILED", "exit_code": 3}, "failed", True),
])
async def test_a_jobs_change_of_state_ends_a_wait(fields, state, done, rests, ticks):
    session, _bound = _facilities("alpha")
    _env, [job, other] = _jobs(session, "alpha", 2)
    wait = _waiting(session.call().wait_for([other, job], 90))
    await _still_waits(rests, wait)
    session.app.ledger.update_job(job, **fields)
    out = await _done(wait)
    assert out.woke == [job], out
    assert (out.items[1].state, out.items[1].done, out.items[1].changed) == (state, done, True), out


async def test_an_envelope_ends_a_wait_with_its_last_job_not_with_each(rests, ticks):
    session, _bound = _facilities("alpha")
    env, jobs = _jobs(session, "alpha", 2)
    wait = _waiting(session.call().wait_for([env], 90))
    await rests()
    ended = {"state": "done", "sched_state": "COMPLETED", "exit_code": 0}
    session.app.ledger.update_job(jobs[0], **ended)
    await _still_waits(rests, wait)
    session.app.ledger.update_job(jobs[1], **ended)
    out = await _done(wait)
    assert out.woke == [env] and "0 of its 2 jobs queued or running" in out.items[0].note, out
    assert not out.items[0].done                          # it is open: a later job may still go in


@needs_bash
@pytest.mark.parametrize("state", ["open", "paused"])
async def test_an_envelope_ends_a_wait_once_its_campaign_has_nothing_out(state, world, rests):
    """What the campaign's pool may still cost is held in the envelope to its end: that is no job of it."""
    app = world.app
    c = (await _opened(app, {**POOL, "max_blocks": 1})).campaign
    led, env = app.ledger, c.envelope_id
    assert [j["source"] for j in led.jobs(envelope_id=env)] == ["campaign"]
    out = await _done(_waiting(Core(app).call().wait_for([env], 90)))
    assert out.woke == [env] and "0 of its 0 jobs" in out.items[0].note and not out.items[0].done, out
    await _rows(app, c.campaign_id, 1)
    if state == "paused":
        led.update_campaign(c.campaign_id, state="paused", pause_reason="drain")
    wait = _waiting(Core(app).call().wait_for([env], 90))
    await _still_waits(rests, wait)                       # its row is out
    [runner] = _pool_runners(world, c.token)
    runner.run_queued(world)
    while led.campaign_counts(c.campaign_id)["done"] < 1:
        await server._status(app, c.campaign_id)          # (its own loop collects it, in its own time)
    out = await _done(wait)
    assert out.woke == [env] and led.campaign(c.campaign_id)["state"] == state, out


@needs_bash
async def test_a_campaign_ends_a_wait_once_no_row_of_it_is_left(world, rests):
    """…and one of its blocks is no job to wait for: the campaign's id is."""
    app = world.app
    c = (await _opened(app, {**POOL, "max_blocks": 1})).campaign
    await _rows(app, c.campaign_id, 1)
    [runner] = _pool_runners(world, c.token)
    for call in (lambda: Core(app).call().wait_for([c.campaign_id], 90),
                 lambda: Core(app).call().status(c.campaign_id, wait_s=90)):
        wait = _waiting(call())
        await rests()
        assert not wait.done(), wait.result()
        runner.run_queued(world)
        out = await _done(wait)
        if isinstance(out, WaitResult):
            [item] = out.items
            assert (item.kind, item.state, item.done) == ("campaign", "open", False), out
            assert "1 of 1 rows done" in item.note and "run_batch adds more" in item.note, item
            await _rows(app, c.campaign_id, 1)            # one more, for the other tool
        else:
            assert out.phase == "open" and out.counts.done == 2, out
    block = f"job-{uuid.uuid4().hex[:12]}"
    app.ledger.reserve_block(c.campaign_id, block, session=app.session_token, worst_case=0.001)
    [item] = (await _done(_waiting(Core(app).call().wait_for([block], 90)))).items
    assert item.error == "no_job" and f"wait for '{c.campaign_id}'" in item.note, item


@needs_bash
async def test_a_campaigns_row_that_fails_ends_a_wait(world, rests):
    app = world.app
    c = (await _opened(app, {**POOL, "max_blocks": 1})).campaign
    batch = (await _rows(app, c.campaign_id, 2)).batch_id
    wait = _waiting(Core(app).call().wait_for([c.campaign_id], 90))
    await _still_waits(rests, wait)
    row = app.ledger.tasks(batch)[0]
    assert app.ledger.settle(batch, row["idx"], row["attempt"], "failed")
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.state, item.changed, item.done) == ([c.campaign_id], "open", True, False), out
    assert "0 of 2 rows done, 1 failed" in item.note, item


# ---- swarms ----------------------------------------------------------------------------------------------------------

async def _a_swarm(tmp_path, monkeypatch, **over):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    return w, (await _running(w, g, monkeypatch, **over)).swarm.swarm_id


@needs_bash
async def test_a_swarms_node_ready_ends_its_coordinators_wait(tmp_path, monkeypatch, rests):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    wait = _waiting(_as(w.app, COORD, "wait_for", ids=[sid], wait_s=90))
    await _still_waits(rests, wait)
    w.exchange.start(w, hosts=HOSTS[:2])
    await swarm_nodes.tick(w.app)
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.kind, item.state, item.done) == ([sid], "swarm", "open", False), out
    assert "2 of 2 nodes ready" in item.note, item

    led = _ledger()
    w.clock.advance(60)
    wait = _waiting(_as(w.app, COORD, "status", id=sid, wait_s=90))
    await _still_waits(rests, wait)
    assert led.swarm(sid)["coordinator_call"] == w.clock.t        # a coordinator that waits is there (the dead man's)
    set_node(led, sid, 1, state="lost")
    assert (await _done(wait)).swarm.swarm_id == sid


async def _queued_swarm(tmp_path, monkeypatch, *, hear_s: float = 0.02):
    """A swarm of two agents, its job queued, with no loop beside the waits: only they listen for its nodes, every
    `hear_s`. `reads`: the mailboxes read, each with the calls in flight on its facility then."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    monkeypatch.setattr(swarm_nodes, "START_HEAR_S", hear_s)
    monkeypatch.setattr(swarm_nodes, "HEAR_AGAIN_S", 0.0)
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    real, w.reads = w.exchange.read_started, []

    async def read(mailbox, keep):
        w.reads.append((list(w.app.calls_in_flight.values()), w.app.lock.locked(), sched_channel.SSH_RIDES.get()))
        await real(mailbox, keep)

    w.exchange.read_started = read
    return w, sid


@needs_bash
@pytest.mark.parametrize("queued_s", [0, 3600])
@pytest.mark.parametrize("tool", ["wait_for", "status"])
async def test_a_wait_hears_a_swarms_nodes_start_itself(tmp_path, monkeypatch, rests, tool, queued_s):
    """No tick and no loop: a wait slept until the next tick, up to 60 s after the node had said that it started. It
    listens as often after an hour in the queue, when the loop does not."""
    w, sid = await _queued_swarm(tmp_path, monkeypatch)
    w.clock.advance(queued_s)
    rests.app = w.app
    ask = {"ids": [sid]} if tool == "wait_for" else {"id": sid}
    wait = _waiting(_as(w.app, COORD, tool, wait_s=90, **ask))
    await _still_waits(rests, wait)
    began = time.monotonic()
    w.exchange.start(w, hosts=HOSTS[:2])
    out = await _done(wait)
    assert time.monotonic() - began < 5
    if tool == "wait_for":
        assert out.woke == [sid] and "nodes ready" in out.items[0].note, out
    else:
        assert "free" in [n.state for n in out.swarm.nodes], out
    assert rests.held == [] and w.reads and all(r == ([], False, sched_channel.DETACHED) for r in w.reads), w.reads
    assert {c[1] for c in w.exchange.calls} == {"status"}, w.exchange.calls   # it renews no lease


@needs_bash
async def test_a_wait_listens_no_more_once_every_node_of_the_swarm_is_known(tmp_path, monkeypatch, rests):
    w, sid = await _queued_swarm(tmp_path, monkeypatch)
    w.exchange.start(w, hosts=HOSTS[:2])
    assert "2 of 2 nodes ready" in (await _as(w.app, COORD, "wait_for", ids=[sid], wait_s=90)).items[0].note
    n = len(w.reads)
    wait = _waiting(_as(w.app, COORD, "wait_for", ids=[sid], wait_s=90))
    await rests(20)
    assert not wait.done() and len(w.reads) == n
    wait.cancel()


@needs_bash
async def test_a_stopped_wait_leaves_its_read_of_a_swarms_mailbox_to_finish(tmp_path, monkeypatch, rests):
    """What a read has taken off the exchange is nowhere else: cut off with the wait (Esc), it could lose the one
    message a node sends."""
    w, sid = await _queued_swarm(tmp_path, monkeypatch)
    monkeypatch.setattr(swarm_nodes, "CALL_TIMEOUT_S", 20.0)
    w.exchange.start(w, hosts=HOSTS[:2])
    real, go, reading = w.exchange.read_started, asyncio.Event(), asyncio.Event()

    async def slow(mailbox, keep):
        reading.set()
        await go.wait()
        await real(mailbox, keep)

    w.exchange.read_started = slow
    wait = _waiting(_as(w.app, COORD, "wait_for", ids=[sid], wait_s=90))
    await asyncio.wait_for(reading.wait(), LIMIT_S)
    wait.cancel()
    with pytest.raises(asyncio.CancelledError):
        await wait
    go.set()
    for _ in range(500):
        if not w.app.reconciler.running():
            break
        await asyncio.sleep(0.01)
    assert [n["state"] for n in _ledger().swarm_slices(sid)] == ["free", "free"] and not w.app.reconciler.running()


@needs_bash
async def test_a_worker_is_woken_by_its_own_node_and_told_of_no_other(tmp_path, monkeypatch, rests):
    w, sid = await _queued_swarm(tmp_path, monkeypatch)
    handle = (await _assign(w, sid, "alice")).handle                                  # node 0, still to start
    assert (await _on(w, W1, handle, "true")).phase == "cold_start"
    wait = _waiting(_as(w.app, W1, "wait_for", ids=[sid], wait_s=90))
    await _still_waits(rests, wait)
    w.exchange.start(w, hosts=HOSTS[:2])
    box = w.exchange.boxes[str(_ledger().swarm(sid)["mailbox"])]
    own = box.pop(next(i for i, said in enumerate(box) if said["node"] == 0))         # its message is still on its way
    while [n["state"] for n in _ledger().swarm_slices(sid)] != ["starting", "free"]:   # node 1 is another's
        await rests()
    await _still_waits(rests, wait)
    box.append(own)
    [item] = (await _done(wait)).items
    assert item.error is None and "1 of 1 of your nodes ready" in item.note, item


@needs_bash
async def test_a_swarms_node_that_cannot_start_ends_a_wait(tmp_path, monkeypatch, rests):
    """No node is ready before it or after it: the one more that is lost is the news."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2)).swarm.swarm_id
    wait = _waiting(_as(w.app, COORD, "wait_for", ids=[sid], wait_s=90))
    await _still_waits(rests, wait)
    set_node(_ledger(), sid, 1, state="refused")
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.changed, item.done) == ([sid], True, False), out
    assert "0 of 2 nodes ready, 1 lost" in item.note, item


@needs_bash
async def test_a_command_on_a_swarms_node_wakes_its_holder_and_keeps_its_output(tmp_path, monkeypatch, rests):
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.1)
    handle = (await _assign(w, sid, "alice")).handle
    go = tmp_path / "go"
    out = await _on(w, W1, handle, f"until [ -e {go} ]; do sleep 0.05; done; echo simulated")
    assert out.phase == "running" and out.task_id, out
    wait = _waiting(_as(w.app, W1, "wait_for", ids=[out.task_id], wait_s=90))
    await _still_waits(rests, wait)
    go.write_text("")
    got = await _done(wait)
    [item] = got.items
    assert (got.woke, item.kind, item.state, item.done) == ([out.task_id], "command", "complete", True), got
    assert "exit code 0" in item.note and "simulated" not in got.model_dump_json(), got
    assert got.session_spend is None      # not a worker's to know
    read = await _as(w.app, W1, "poll_task", task_id=out.task_id)
    assert read.phase == "complete" and "simulated" in read.stdout, read


@needs_bash
async def test_a_command_on_a_swarms_node_is_waited_for_in_a_process_with_nothing_connected(tmp_path, monkeypatch, rests):
    """A worker in a process of its own reaches its node over the exchange, and never connects the facility."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.1)
    handle = (await _assign(w, sid, "alice")).handle
    go = tmp_path / "go"
    task = (await _on(w, W1, handle, f"until [ -e {go} ]; do sleep 0.05; done")).task_id
    app = _unbound_app()
    app.exchange = w.exchange.view()
    out = await _done(_waiting(_as(app, W1, "wait_for", ids=[task], wait_s=0)))
    [item] = out.items
    assert (out.phase, item.kind, item.state, item.note) == ("timed_out", "command", "running", None), out
    wait = _waiting(_as(app, W1, "wait_for", ids=[task], wait_s=90))
    await _still_waits(rests, wait)
    go.write_text("")
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.state, item.done) == ([task], "complete", True) and "exit code 0" in item.note, out


@needs_bash
async def test_a_status_waits_for_a_swarm_in_a_process_with_nothing_connected(tmp_path, monkeypatch, rests):
    """As wait_for does. The swarm's owner hears its nodes; this process sees them on the ledger."""
    w, sid = await _queued_swarm(tmp_path, monkeypatch)
    app = _unbound_app()
    app.exchange = w.exchange.view()
    wait = _waiting(_as(app, COORD, "status", id=sid, wait_s=90))
    await _still_waits(rests, wait)
    w.exchange.start(w, hosts=HOSTS[:2])
    await swarm_nodes.hear_starting(w.app, sid)
    out = await _done(wait)
    assert [n.state for n in out.swarm.nodes] == ["free", "free"], out


@needs_bash
@pytest.mark.slow
async def test_a_swarms_worker_learns_nothing_of_an_id_that_is_not_its_own(tmp_path, monkeypatch, rests, ticks):
    """One answer for an id that exists and one that does not, for every kind, and no spend — of a session whose
    coordinator, asked the same, is told all of it."""
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.1)
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    session, led = Core(w.app), _ledger()
    handles = [(await _assign(w, sid, who)).handle for who in ("alice", "bob")]
    commands = [(await _on(w, who, h, "sleep 30")).task_id for who, h in zip((W1, W2), handles, strict=True)]
    env, [job] = _jobs(session, w.app.here.key)
    w.app.released_spend = 5.0
    theirs = [commands[1], job, env, str(led.swarm(sid)["job_id"])]
    made_up = ["hnd-ffffffffffff.1", "job-ffffffffffff", "env-ffffffffffff", "swm-ffffffffffff", "camp-ffffffffffff",
               "batch-ffffffffffff", "compute-1", "login-1"]
    said = set()
    for ident in [*theirs, *made_up]:
        out = await _done(_waiting(_as(w.app, W1, "wait_for", ids=[ident], wait_s=90)))
        assert (out.phase, out.items[0].error, out.session_spend) == ("changed", "unknown_id", None), (ident, out)
        said.add(out.model_dump_json(exclude={"waited_s"}).replace(ident, "X"))
    assert len(said) == 1 and ticks.calls == [], said

    out = await _as(w.app, W1, "wait_for", ids=[sid, commands[0]], wait_s=0)
    assert [i.error for i in out.items] == [None, None] and "1 of 1 of your nodes ready" in out.items[0].note, out
    assert out.session_spend is None, out

    n = rests.n
    for ident in (job, env):                              # …nor does its status wait on one, nor its wait read for it
        await _done(_waiting(_as(w.app, W1, "status", id=ident, wait_s=90)))
    assert (rests.n, ticks.calls) == (n, [])

    out = await _as(w.app, COORD, "wait_for", ids=[sid, job, env], wait_s=0)
    assert [i.error for i in out.items] == [None] * 3 and out.session_spend is not None, out


@needs_bash
@pytest.mark.slow
async def test_a_swarms_worker_gets_the_status_of_its_own_swarm_and_of_nothing_else(tmp_path, monkeypatch, rests, ticks):
    """With a wait and without, one refusal at once for an id that exists and one that does not, for every kind: no more
    is read of it than whose it is."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    env, [job] = _jobs(Core(w.app), w.app.here.key)
    await _on(w, W1, (await _assign(w, sid, "alice")).handle, "true")      # (its first command makes the node its own)
    theirs = str(_ledger().swarm(sid)["job_id"])
    said = set()
    for ident in (job, env, theirs, "job-ffffffffffff", "env-ffffffffffff", "batch-ffffffffffff", "camp-ffffffffffff",
                  "swm-ffffffffffff", "hnd-ffffffffffff.1", "compute-1"):
        for wait_s in (0, 90):
            out = await _done(_waiting(_as(w.app, W1, "status", id=ident, wait_s=wait_s)))
            assert (out.phase, out.reason) == ("refused", "unknown_id"), (ident, out)
            said.add(out.model_dump_json(exclude={"session_spend"}).replace(ident, "X"))
    assert len(said) == 1 and (rests.n, ticks.calls) == (0, []), said

    own = await _as(w.app, W1, "status", id=sid)
    assert own.reason is None and own.swarm.swarm_id == sid and len(own.swarm.nodes) == 1, own
    for ident in (job, env, theirs, sid):                 # …and its coordinator, asked the same, is told
        assert (await _as(w.app, COORD, "status", id=ident)).reason != "unknown_id", ident


@needs_bash
@pytest.mark.slow
async def test_a_swarms_worker_ends_the_node_it_holds_and_nothing_else(tmp_path, monkeypatch):
    """One refusal for an id that exists and one that does not, for every kind, its own swarm's too: before anything is
    written, or asked of a node or of the scheduler."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    led = _ledger()
    mine, bobs = [(await _assign(w, sid, who)).handle for who in ("alice", "bob")]
    for who, handle in ((W1, mine), (W2, bobs)):                            # (its first command makes the node its own)
        await _on(w, who, handle, "true")
    env, [job] = _jobs(Core(w.app), w.app.here.key)
    ids = (bobs, f"{bobs}.1", sid, str(led.swarm(sid)["job_id"]), job, env, "hnd-ffffffffffff", "swm-ffffffffffff",
           "job-ffffffffffff", "env-ffffffffffff", "batch-ffffffffffff", "camp-ffffffffffff", "compute-1", "nonsense")
    said = set()
    with monkeypatch.context() as m:
        for module, name in ((swarm_nodes, "release"), (swarm_nodes, "cancel_swarm"), (sched_jobs, "cancel"),
                             (work_queue, "cancel_campaign"), (work_queue, "cancel")):
            m.setattr(module, name, lambda *_a, _n=name, **_kw: pytest.fail(f"{_n} was reached"))
        for ident in ids:
            for mode in ("drain", "abort"):
                out = await _as(w.app, W1, "cancel", id=ident, mode=mode)
                assert out.status == "refused", (ident, out)
                said.add(out.model_dump_json().replace(ident, "X"))
    assert len(said) == 1 and 'cancel(\\"hnd-' in said.pop(), said
    assert led.swarm(sid)["state"] == "open" and led.job(job)["state"] == "queued"

    out = await _as(w.app, W1, "cancel", id=mine)                           # its own node goes back all the same…
    assert out.status in ("down", "draining") and led.swarm_handle(mine)["released_at"] is not None, out
    unused = (await _assign(w, sid, "alice")).handle                        # (one it was given and never used, too)
    out = await _as(w.app, W1, "cancel", id=unused)
    assert out.status == "down" and led.swarm_handle(unused)["released_at"] is not None, out
    assert led.swarm_handle(bobs)["released_at"] is None
    out = await _as(w.app, COORD, "cancel", id=bobs)                        # …and its coordinator takes any node back
    assert out.status in ("down", "draining") and led.swarm_handle(bobs)["released_at"] is not None, out


@needs_bash
async def test_who_held_a_node_is_a_worker_until_its_swarm_has_closed(tmp_path, monkeypatch, rests):
    """While its job is about ending, too, and with its node given back: it may end, start, read and wait for nothing of
    the session's. The coordinator's own rule ends as the swarm begins to close, and one that held no node has none then."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    handle = (await _assign(w, sid, "alice")).handle
    await _on(w, W1, handle, "true")
    assert (await _as(w.app, W1, "cancel", id=handle)).status == "down"
    _env, [job] = _jobs(Core(w.app), w.app.here.key)
    asked = []

    async def cancelled(_app, ident, *_a, **_kw):
        asked.append(ident)
        return CancelResult(id=ident, status="down")

    monkeypatch.setattr(sched_jobs, "cancel", cancelled)

    async def answers(who):
        """What it is told of the session's job, and of a start of its own: the reasons, None where it may."""
        end = await _as(w.app, who, "cancel", id=job)
        wait = await _as(w.app, who, "wait_for", ids=[job], wait_s=0)
        return ([asked.pop() if asked else end.status, wait.items[0].error, (await _as(w.app, who, "status", id=job)).reason]
                + [(await _as(w.app, who, tool, id=job, **more)).reason
                   for tool, more in (("status", {"detail": "services"}), ("node_telemetry", {}))]
                + [(swarm.spend_refusal(w.app, Agent(id=who, root=COORD)) or (None,))[0],
                   (swarm.submit_refusal(w.app, Agent(id=who, root=COORD), "qsub") or (None,))[0]])

    kept_out = ["refused", *["unknown_id"] * 4, "swarm_worker", "swarm_worker"]
    may = [job, None, None, None, None, None, None]
    assert await answers(W1) == kept_out == await answers(W2)
    assert (await answers(COORD))[5:] == ["swarm_open", "swarm_open"]
    w.sched.knob(cancel_lag=1000)                                           # its job is some time about ending
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert _ledger().swarm(sid)["state"] == "closing"
    assert await answers(W1) == kept_out
    assert await answers(COORD) == may == await answers(W2)
    _reason, why = swarm.spend_refusal(w.app, Agent(id=W1))
    _reason, hand = swarm.submit_refusal(w.app, Agent(id=W1), "qsub")
    assert all(sid in said and "closed" in said and "is open" not in said for said in (why, hand)), (why, hand)
    out = await _as(w.app, W1, "submit_job", command="hostname", confirm_spend=True)
    assert (out.phase, out.reason) == ("refused", "swarm_worker"), out
    with monkeypatch.context() as m:                                        # (in a server of its own, the same)
        m.setattr("hpc_bridge.swarm._held", lambda app: {})
        assert await answers(W1) == kept_out
    _ledger()._con.execute("update swarm set state = 'closed' where id = ?", (sid,))
    assert await answers(W1) == may


@needs_bash
async def test_no_status_tells_a_swarms_worker_what_the_session_has_cost(tmp_path, monkeypatch):
    """Nor why its spend grows, which can name another facility: of every kind of status, and where the ledger that says
    who is a worker cannot be read."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    handle = (await _assign(w, sid, "alice")).handle
    await _on(w, W1, handle, "true")
    _env, [job] = _jobs(Core(w.app), w.app.here.key)
    monkeypatch.setattr("hpc_bridge.calls._behind_notes", lambda _app: ["A BLOCK ELSEWHERE BILLS."])

    async def told(who, **args):
        out = await _as(w.app, who, "status", **args)
        spend, note = out.session_spend is not None, "A BLOCK ELSEWHERE BILLS." in (out.notice or "")
        assert spend == note, (who, args, out)
        return spend

    every = [{"detail": d, **i} for d in ("summary", "services") for i in ({}, {"id": sid}, {"id": job}, {"id": "job-ffffffffffff"})]
    for args in every:
        assert (await told(W1, **args), await told(COORD, **args)) == (False, True), args

    async def fails(*_a, **_kw):
        raise RuntimeError("made to fail")

    with monkeypatch.context() as m:
        m.setattr("hpc_bridge.core._status", fails)
        assert (await told(W1), await told(COORD)) == (False, True)
    for exc in (LedgerError("made to be unreadable"), sqlite3.OperationalError("made to be unreadable")):
        def unread(*_a, _exc=exc):
            raise _exc

        with monkeypatch.context() as m:
            m.setattr(swarm, "worker_in", unread)
            for args in every:
                assert not await told(W1, **args) and not await told(COORD, **args), args


@needs_bash
async def test_no_call_tells_a_swarms_worker_what_the_session_has_cost(tmp_path, monkeypatch):
    """`status` and `wait_for` told a worker nothing of the session's spend, while its next `run_shell` gave the figure
    and why it grows. No tool that carries the figure does now: a command on the login node, on its own node, or refused
    on the block; a poll; a block or a batch that is not its to start; a stop or a teardown. Nor does any where the ledger that says
    who is a worker cannot be read. The coordinator, and any agent beside a swarm, is told as before."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    handle = (await _assign(w, sid, "alice")).handle
    ran = await _on(w, W1, handle, "true")
    monkeypatch.setattr("hpc_bridge.calls._behind_notes", lambda _app: ["A BLOCK ELSEWHERE BILLS."])
    figures = ("session_spend", "session_spend_unit", "session_spend_basis", "session_spend_other")

    async def told(who, tool, **args):
        out = await _as(w.app, who, tool, **args)
        spend, note = out.session_spend is not None, "A BLOCK ELSEWHERE BILLS." in (out.notice or "")
        assert spend == note and (spend or all(getattr(out, f) is None for f in figures)), (who, tool, args, out)
        return spend

    calls = [("run_shell", {"command": "true", "shape": "login"}), ("run_shell", {"command": "true", "node": handle}),
             ("run_shell", {"command": "true"}), ("poll_task", {"task_id": ran.task_id or f"{handle}.1"}),
             ("poll_task", {"task_id": "login-999"}), ("reset_session", {"shape": "login"}), ("reset_session", {}),
             ("ensure_endpoint_up", {"shape": "login"}), ("ensure_endpoint_up", {}),
             ("run_batch", {"command": "echo {x}", "rows": [{"x": 1}]}), ("run_batch", {"batch_id": "bat-ffffffffffff"}),
             ("stop_endpoint", {}), ("teardown_endpoint", {})]   # (the coordinator's asks first, and ends nothing)
    for tool, args in calls:
        assert (await told(W1, tool, **args), await told(COORD, tool, **args)) == (False, True), (tool, args)

    def unread(*_a):
        raise LedgerError("made to be unreadable")

    with monkeypatch.context() as m:
        m.setattr(swarm, "worker_in", unread)
        for tool, args in calls:
            assert not await told(W1, tool, **args) and not await told(COORD, tool, **args), (tool, args)


@needs_bash
@pytest.mark.parametrize("op", ["stop", "teardown"])
async def test_a_swarms_worker_stops_and_tears_down_nothing(op, tmp_path, monkeypatch):
    """Not even asked: the question lists the session's running jobs with what each has cost, and its yes would end the
    coordinator's block and jobs. So too where the ledger that says who is a worker cannot be read; then the answer still
    says how the user ends the block. The coordinator is asked, as before; a former worker once its swarm has closed. In
    this server every other agent counts as a worker, a main conversation that was cleared since too: so the refusal says
    how the swarm ends without its coordinator."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    await _on(w, W1, (await _assign(w, sid, "alice")).handle, "true")
    _env, [job] = _jobs(Core(w.app), w.app.here.key)
    _ledger().update_job(job, charged=7.77)
    monkeypatch.setattr("hpc_bridge.elsewhere.held", lambda _app: pytest.fail("the other facilities were named"))
    acted, tool, inner = [], f"{op}_endpoint", getattr(stopping, f"_{op}_endpoint")

    async def acts(app, *a, **kw):
        acted.append(a)
        return await inner(app, *a, **kw)

    monkeypatch.setattr(stopping, f"_{op}_endpoint", acts)
    sent = len(w.login.commands)
    cleared = Agent(root="the-new-conversation", main=True)
    for who, args in ((W1, {}), (W1, dict.fromkeys(("jobs", "campaigns", "swarms"), "cancel")), (cleared, {})):
        st = await _as(w.app, who, tool, **args)
        assert (st.status, st.reason, st.session_spend, st.elsewhere) == ("refused", "swarm_worker", None, []), st
        assert not st.jobs and not st.swarms and job not in str(st) and "7.77" not in str(st), st
        assert "nothing was ended" in st.notice and "Ask the coordinator" in st.notice, st.notice
        assert f"`hpc-bridge close {sid}`" in st.notice, st.notice

    def unread(*_a):
        raise LedgerError("made to be unreadable")

    with monkeypatch.context() as m:
        m.setattr(swarm, "worker_in", unread)
        for who in (W1, COORD):
            st = await _as(w.app, who, tool, jobs="cancel", swarms="cancel")
            assert (st.status, st.reason, st.session_spend) == ("refused", "ledger_unreadable", None), st
            assert not st.jobs and "`qdel <job>`" in st.notice and "Tell the user now" in st.notice, st.notice
    assert acted == [] and len(w.login.commands) == sent and w.sched.calls("qdel") == [], (acted, w.login.commands[sent:])
    monkeypatch.setattr("hpc_bridge.elsewhere.held", lambda _app: [])
    st = await _as(w.app, COORD, tool)
    assert st.status == "needs_confirmation" and st.jobs and st.swarms and len(acted) == 1, st
    _ledger()._con.execute("update swarm set state = 'closed' where id = ?", (sid,))
    st = await _as(w.app, W1, tool)
    assert st.status == "needs_confirmation" and st.jobs and len(acted) == 2, st


@needs_bash
@pytest.mark.parametrize("who, told", [(COORD, True), (W1, False)])
async def test_a_connect_tells_a_swarms_worker_no_session_spend(tmp_path, monkeypatch, who, told):
    """Its answer has no `session_spend`, but its notice said the figure in words, and later what a block billed there
    does to a figure priced by a charge factor."""
    from hpc_bridge import binding, spend_view
    from tests.fakes import FakeCatalog, FakeFacility, fake_entry

    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    await _on(w, W1, (await _assign(w, sid, "alice")).handle, "true")
    monkeypatch.setattr(spend_view.Bill, "words", lambda _self: "≈ 7.77 node-hours")
    monkeypatch.setattr(spend_view, "session_bill", lambda _app: spend_view.Bill("node-hours", {"node-hours": 7.77}, {}))
    other = FakeFacility()
    other.workers = 1
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: other)
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_entry(id="b", facility_key="x")]))
    w.app.charge_factor = 2.0
    w.app.billed_on.add("elsewhere")
    out = await _as(w.app, who, "connect_facility", facility="b")
    says = [words in (out.notice or "") for words in ("7.77", "spend so far", "HPC_BRIDGE_CHARGE_FACTOR")]
    assert says == [told] * 3, out


@pytest.mark.parametrize("tool", ["cancel", "status"])
async def test_a_swarms_worker_is_not_told_which_facility_an_id_of_anothers_is_on(tool, monkeypatch):
    session, _bound = _facilities("alpha", "beta")
    _env, [job] = _jobs(session, "beta")
    asks = {named: getattr(session.call(Agent(id="conv-1"), named), tool) for named in ("alpha", "beta")}
    assert "beta" in (await asks["alpha"](job)).notice                      # (any other agent is)
    monkeypatch.setattr("hpc_bridge.swarm._role", lambda _app, _agent: ("swarm_worker", "swm-0123456789ab"))
    said = {(await getattr(session.call(Agent(id="conv-1"), named), tool)(ident)).notice.replace(ident, "X")
            for named in ("alpha", "beta") for ident in (job, "job-ffffffffffff")}
    assert len(said) == 1 and "beta" not in said.pop(), said


@needs_bash
@pytest.mark.slow
async def test_a_swarms_worker_lists_its_own_swarm_and_nothing_else(tmp_path, monkeypatch):
    """`status()` with no id: no other record, not even how many there are, and no look at the login node."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    env, [job] = _jobs(Core(w.app), w.app.here.key)
    looked = []

    async def footprint(_app, out, **_kw):
        looked.append(out)
        return out

    monkeypatch.setattr("hpc_bridge.commands._with_footprint", footprint)
    here = w.app.here.key
    for args, shown in (({}, [sid]), ({"active_only": True}, [sid]), ({"facility": here}, [sid]), ({"offset": 1}, [])):
        out = await _as(w.app, W1, "status", **args)
        assert ([e.id for e in out.entries], out.total, out.next_offset) == (shown, 1, None), (args, out)
        assert "its own swarm" in out.notice and not {job, env} & set(out.notice.split()), out
        assert out.session_spend is None, out                               # (nor what the session's blocks have cost)
    assert looked == []

    out = await _as(w.app, COORD, "status")                                 # its coordinator is shown all of it
    assert {sid, job, env} <= {e.id for e in out.entries} and out.total > 3 and len(looked) == 1, out


@needs_bash
async def test_an_agent_of_another_conversation_is_not_told_that_a_swarm_is_there(tmp_path, monkeypatch, rests):
    """In a process of its own (in the coordinator's it is a worker of the swarm)."""
    w, sid = await _a_swarm(tmp_path, monkeypatch, agents=2)
    monkeypatch.setattr("hpc_bridge.swarm._held", lambda app: {})
    said = set()
    for ident in (sid, "swm-ffffffffffff"):
        out = await _call(w.app, "wait_for", agent=W3_OTHER, root=OTHER_ROOT, ids=[ident], wait_s=90)
        assert out.items[0].error == "unknown_id", out
        said.add(out.items[0].model_dump_json().replace(ident, "X"))
    assert len(said) == 1, said
    n = rests.n
    await _done(_waiting(_call(w.app, "status", agent=W3_OTHER, root=OTHER_ROOT, id=sid, wait_s=90)))
    assert rests.n == n                                   # its status does not wait on it either


# ---- what no server runs any more ------------------------------------------------------------------------------------

def _record(led) -> list[str]:
    return list(led._con.iterdump())


def _next_server(world) -> AppCtx:
    """A new server on the state dir of `world`, whose own is gone."""
    world.app.ledger.close()
    app = world.again().app
    app.ledger, app.batch_owner = Ledger.open(), Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    app.ledger.pid_alive = lambda pid: pid != os.getpid()
    return app


async def test_a_wait_takes_over_no_batch_whose_server_is_gone(rests):
    """It only reads: the lease, the state and the rows stay as they are, and no loop of this server runs it. While its
    server lives it is waited for; once that is gone nothing runs it, which ends the wait: its status takes it over."""
    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    app, _rt, _runner = await _restart(app)
    led, gone = app.ledger, app.ledger.pid_alive
    led.pid_alive = lambda pid: True
    record = _record(led)
    assert led.batch(batch)["state"] == "admitting" and led.counts(batch)["in_flight"] == 2
    wait = _waiting(Core(app).call().wait_for([batch], 90))
    await _still_waits(rests, wait)
    led.pid_alive = gone
    out = await _done(wait)
    [item] = out.items
    assert (out.phase, out.woke, item.done, item.changed) == ("changed", [batch], False, False), out
    assert "no hpc-bridge server runs it now" in item.note and f"status('{batch}')" in item.note, item
    assert _record(led) == record and batch not in app.batches
    _env, [job] = _jobs(Core(app), app.here.key)
    out = await _done(_waiting(Core(app).call().wait_for([batch, job], 90)))
    assert out.woke == [batch] and out.notice is None, out   # (not "nothing more happens to it": its status sees to it)


@pytest.mark.parametrize("wait_s", [0, 90])
async def test_a_workers_status_takes_over_no_batch_whose_server_is_gone(wait_s, rests, monkeypatch):
    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    app, _rt, _runner = await _restart(app)
    record = _record(app.ledger)
    with monkeypatch.context() as m:
        m.setattr("hpc_bridge.swarm._role", lambda _app, _agent: ("swarm_worker", "swm-0123456789ab"))
        out = await _done(_waiting(Core(app).call(Agent(id="conv-1")).status(batch, wait_s=wait_s)))
    assert out.reason == "unknown_id" and _record(app.ledger) == record and batch not in app.batches, out
    assert (await Core(app).call().status(batch)).phase == "needs_confirmation"      # any other agent's does


async def test_a_wait_takes_over_no_batch_with_nothing_connected_either(rests):
    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    led = (await _restart(app))[0].ledger
    app = _unbound_app()
    app.ledger, record = led, _record(led)
    [item] = (await _done(_waiting(Core(app).call().wait_for([batch], 90)))).items
    assert f"status('{batch}')" in item.note and not item.done, item
    assert _record(led) == record and batch not in app.batches


@needs_bash
async def test_a_wait_takes_over_no_campaign_whose_server_is_gone(world, rests):
    app = world.app
    c = (await _opened(app, {**POOL, "max_blocks": 1})).campaign
    batch = (await _rows(app, c.campaign_id, 2)).batch_id
    app = _next_server(world)
    led, record = app.ledger, _record(app.ledger)
    out = await _done(_waiting(Core(app).call().wait_for([c.campaign_id, batch], 90)))
    for item in out.items:
        assert f"status('{item.id}') takes it over" in item.note and not item.done, item
    assert out.woke == [c.campaign_id, batch], out
    assert _record(led) == record and not app.campaigns
    st = await Core(app).call().status(c.campaign_id)
    assert (st.phase, led.campaign(c.campaign_id)["pause_reason"]) == ("needs_confirmation", "restart"), st
    wait = _waiting(Core(app).call().wait_for([c.campaign_id], 90))
    await _still_waits(rests, wait)                       # taken over: its rows still out are waited for
    wait.cancel()
    # …until another server resumes it, and is gone in its turn
    led.update_campaign(c.campaign_id, state="open", pause_reason=None)
    record = _record(led)
    [item] = (await _done(_waiting(Core(app).call().wait_for([c.campaign_id], 90)))).items
    assert "takes it over" in item.note and _record(led) == record, item


@needs_bash
@pytest.mark.parametrize("wait_s", [0, 90])
async def test_a_workers_status_takes_over_no_campaign_whose_server_is_gone(wait_s, world, rests, monkeypatch):
    c = (await _opened(world.app, {**POOL, "max_blocks": 1})).campaign
    batch = (await _rows(world.app, c.campaign_id, 2)).batch_id
    app = _next_server(world)
    record = _record(app.ledger)
    monkeypatch.setattr("hpc_bridge.swarm._role", lambda _app, _agent: ("swarm_worker", "swm-0123456789ab"))
    for ident in (c.campaign_id, batch):
        out = await _done(_waiting(Core(app).call(Agent(id="conv-1")).status(ident, wait_s=wait_s)))
        assert out.reason == "unknown_id" and _record(app.ledger) == record and not app.campaigns, out


@needs_bash
async def test_a_campaign_with_no_row_left_whose_server_is_gone_asks_for_none(world, rests):
    """It would take none: its yes went with its server."""
    c = (await _opened(world.app, {**POOL, "max_blocks": 1})).campaign
    app = _next_server(world)
    [item] = (await _done(_waiting(Core(app).call().wait_for([c.campaign_id], 90)))).items
    assert "run_batch" not in item.note and f"status('{c.campaign_id}') takes it over" in item.note, item


@needs_bash
@pytest.mark.parametrize("tool", ["wait_for", "status"])
async def test_a_campaign_that_pauses_ends_the_wait_on_its_batch(tool, world, rests):
    """The batch's own record says `admitting` all the while; its rows go out by its campaign's."""
    app = world.app
    c = (await _opened(app, {**POOL, "max_blocks": 1})).campaign
    batch = (await _rows(app, c.campaign_id, 2)).batch_id
    if tool == "status":                                  # the pause of a take-over
        app = _next_server(world)
        out = await _done(_waiting(Core(app).call().status(batch, wait_s=90)))
        assert out.phase == "needs_confirmation", out
        return
    wait = _waiting(Core(app).call().wait_for([batch], 90))
    await _still_waits(rests, wait)
    app.ledger.update_campaign(c.campaign_id, state="paused", pause_reason="drain")
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.state, item.changed) == ([batch], "needs_confirmation", True), out


@pytest.mark.parametrize("state", ["admitting", "needs_sizing"])
async def test_a_status_that_takes_a_batch_over_says_so_at_once(state, rests):
    """Taking it over paused it, or it now owes the user's yes beside its size: that is the news, however long its
    rows out still run."""
    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    app.ledger.update_batch(batch, state=state)
    app, _rt, _runner = await _restart(app)
    out = await _done(_waiting(Core(app).call().status(batch, wait_s=90)))
    assert rests.n == 0 and "stopped" in out.reason, out
    assert app.ledger.counts(batch)["in_flight"] == 2


# ---- the spend of after the wait -------------------------------------------------------------------------------------

@pytest.mark.parametrize("tool", ["wait_for", "status"])
async def test_the_spend_said_is_that_of_after_the_wait(tool, rests, ticks):
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    session.app.released_spend = 1.0
    call = session.call()
    wait = _waiting(call.wait_for([job], 90) if tool == "wait_for" else call.status(job, wait_s=90))
    await rests()
    session.app.released_spend = 7.0                      # what was billed meanwhile
    session.app.ledger.update_job(job, state="running", sched_state="RUNNING")
    out = await _done(wait)
    assert out.session_spend == pytest.approx(7.0) and out.session_spend_unit == "node-hours", out


async def test_a_wait_says_what_the_clocks_of_the_session_say(rests, ticks, monkeypatch):
    """A block's clock that ran during the wait is in the figure (`calls._fills_spend` writes the clocks after it)."""
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    rt = _shape_runtime(session.app, "compute")
    rt.warm_since = time.monotonic()
    wait = _waiting(session.call().wait_for([job], 90))
    await rests()
    rt.warm_since -= 3600.0                               # an hour of its block
    session.app.ledger.update_job(job, state="running", sched_state="RUNNING")
    out = await _done(wait)
    assert out.session_spend == pytest.approx(1.0, abs=0.05), out


# ---- one facility's trouble is not another's -------------------------------------------------------------------------

@pytest.mark.parametrize("how", ["raises", "refused", "hangs"])
async def test_a_read_that_fails_on_one_facility_neither_ends_nor_holds_up_the_others(how, rests, ticks, monkeypatch):
    monkeypatch.setattr(waits, "SCHEDULER_S", 0.02)
    monkeypatch.setattr(waits, "GRACE_S", 0.3)
    session, _bound = _facilities("alpha", "beta")
    _env, [job] = _jobs(session, "alpha")
    _env, [other] = _jobs(session, "beta")

    async def fails():
        if how == "raises":
            raise OSError("the network is down")
        if how == "hangs":
            await asyncio.Event().wait()
        return governance.Tick(False, error="slurmctld did not answer")

    ticks.then["alpha"] = fails
    wait = _waiting(session.call().wait_for([job, other], 90))
    await _still_waits(rests, wait)
    async with asyncio.timeout(LIMIT_S):                  # the reads of the other facility go on
        while [k for k, _ in ticks.calls].count("beta") < 3:
            await rests()
    session.app.ledger.update_job(other, state="running", sched_state="RUNNING")
    out = await _done(wait)
    assert out.woke == [other] and _by_id(out)[job].error is None, out
    why = {"raises": "OSError: the network is down", "refused": "slurmctld did not answer", "hangs": "no answer yet"}[how]
    assert f"not read just now ({why})" in _by_id(out)[job].note, out
    await session.app.reconciler.close()


async def test_a_wait_that_cannot_begin_leaves_no_read_running(rests, ticks, monkeypatch):
    """The ledger is locked while the second facility's read is made ready: the first one's stops with the call."""
    session, bound = _facilities("alpha", "beta")
    jobs = [_jobs(session, name)[1][0] for name in bound]
    real = waits._SchedulerWait

    def begin(of, news):
        if of[0].facility == "beta":
            raise sqlite3.OperationalError("database is locked")
        return real(of, news)

    monkeypatch.setattr(waits, "_SchedulerWait", begin)
    monkeypatch.setattr(waits, "SCHEDULER_S", 0.01)
    monkeypatch.setattr(waits, "JOIN_S", 0.01)
    out = await _done(_waiting(session.call().wait_for(jobs, 90)))
    assert (out.phase, out.reason) == ("refused", "ledger_unreadable"), out
    reads = bound["alpha"].wait_reads
    assert reads._waits == []
    await asyncio.wait_for(reads._task, LIMIT_S)


async def test_a_first_read_that_hangs_ends_with_the_wait(rests, ticks, monkeypatch):
    """A wait with no news waits out its own time, and a shorter one FIRST_S for the first read, never for ever."""
    monkeypatch.setattr(waits, "FIRST_S", 0.2)
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    ticks.then["alpha"] = asyncio.Event().wait
    out = await _done(_waiting(session.call().wait_for([job], 0)))
    assert out.timed_out and 0.2 <= out.waited_s < LIMIT_S, out
    assert "not read just now (no answer yet)" in out.items[0].note, out
    await session.app.reconciler.close()


async def test_a_wait_as_the_server_closes_answers_from_what_is_here(rests, ticks):
    """No read is started then, so none is waited for."""
    session, _bound = _facilities("alpha")
    _env, [job] = _jobs(session, "alpha")
    await session.app.reconciler.close()
    out = await _done(_waiting(session.call().wait_for([job], 0)))
    assert out.timed_out and out.waited_s < waits.FIRST_S and ticks.calls == [], (out, ticks.calls)


# ---- what is asked ---------------------------------------------------------------------------------------------------

async def test_no_ids_or_more_than_twenty_is_refused_and_one_named_twice_is_one(rests, ticks):
    session, _bound = _facilities("alpha")
    _env, jobs = _jobs(session, "alpha", 21)
    for bad in ([], jobs, jobs[0], [jobs[0], 3], None):
        out = await session.call().wait_for(bad, 90)
        assert (out.phase, out.reason, out.items, out.woke) == ("refused", "bad_ids", [], []), (bad, out)
        assert "nothing was waited for" in out.notice and out.session_spend is not None, out
    assert ticks.calls == []
    out = await session.call().wait_for([jobs[2], jobs[1], jobs[2]], 0)
    assert [i.id for i in out.items] == [jobs[2], jobs[1]], out
    assert len((await session.call().wait_for(jobs[:20], 0)).items) == 20


@pytest.mark.parametrize("asked", [1e9, math.inf, "3600"])
async def test_one_cap_for_every_wait(asked, rests, ticks, monkeypatch):
    assert bring_up._WAIT_MAX_S == 90.0
    monkeypatch.setattr(bring_up, "_WAIT_MAX_S", 0.1)
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "alpha")
    out = await _done(_waiting(session.call().wait_for([job], asked)))
    assert out.timed_out and out.waited_s < LIMIT_S, out
    for ident in (job, env):
        st = await _done(_waiting(session.call().status(ident, wait_s=asked)))
        assert st.phase in ("queued", "open"), st


async def test_a_ledger_that_cannot_be_read_is_said_and_no_spend_with_it(rests, monkeypatch):
    """Who is a swarm's worker is in the ledger: unread, the session's spend is not said."""
    import sqlite3

    session, _bound = _facilities("alpha")

    def unreadable(app, agent):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(swarm, "worker_in", unreadable)
    out = await session.call().wait_for(["compute-1"], 90)
    assert (out.phase, out.reason, out.session_spend) == ("refused", "ledger_unreadable", None), out
    assert "database is locked" in out.notice and "Call again" in out.notice, out


# ---- status(wait_s) --------------------------------------------------------------------------------------------------

async def test_status_waits_for_a_job_and_for_an_envelope(rests, ticks):
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "alpha")
    for ident in (job, env):
        session.app.ledger.update_job(job, state="queued", sched_state="PENDING")
        wait = _waiting(session.call().status(ident, wait_s=90))
        await _still_waits(rests, wait)
        session.app.ledger.update_job(job, state="submit_unknown")
        out = await _done(wait)
        assert out.reason != "endpoint_changed", out


async def test_a_batchs_status_says_that_another_pass_runs_to_the_end_of_its_wait(rests, monkeypatch):
    """The loop is alive, and stuck in that pass: the answer is the record as it stands."""
    app, _rt, _runner = await _batch_app(workers=3)
    batch = (await _start(app, n=6)).batch_id
    monkeypatch.setattr(work_queue, "LOCK_WAIT_S", 0.05)
    app.batch_autoloop = True
    q = work_queue._queue(app, batch)
    async with q.passing:
        out = await _done(_waiting(server._status(app, batch, wait_s=0.6)))
        assert q.loop is not None and not q.loop.done()
    assert "background loop is still running" in (out.notice or ""), out


async def test_status_of_what_nothing_here_reads_answers_at_once(rests, ticks):
    """An id that names nothing, one of a facility not connected: the status says so, and no wait would change it."""
    session, _bound = _facilities("alpha")
    env, [job] = _jobs(session, "gamma")
    for ident in (job, env, "job-ffffffffffff", "env-ffffffffffff", "camp-ffffffffffff", "swm-ffffffffffff",
                  "batch-ffffffffffff", "compute-1", None):
        await _done(_waiting(session.call().status(ident, wait_s=90)))
    assert rests.n == 0


async def test_a_named_agents_own_login_command_and_no_others(rests):
    """`_Own`: what a worker may ask about among the commands of the session."""
    app: AppCtx = _warm_app("")
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    mine, theirs = Agent(id="conv-1"), Agent(id="conv-2")
    ids = [(await Core(app).call(who).run_shell("sleep 60", shape="login")).task_id for who in (mine, theirs)]
    own = waits._Own(mine, frozenset({"swm-0123456789ab"}))
    led = ledger_session.ledger_of(app)
    assert [own.has(app, led, i) for i in ids] == [True, False], ids
    assert own.has(app, led, "swm-0123456789ab") and not own.has(app, led, "swm-ffffffffffff")
    assert not waits._Own(Agent(), frozenset()).has(app, led, ids[0])


async def test_a_wait_cancelled_as_something_changes_ends():
    """Python 3.11's asyncio.wait_for loses a cancel that comes in the moment its event is set: the wait ran on."""
    for turns in range(5):
        news = asyncio.Event()
        rest = asyncio.create_task(waits._rest(news, 60))
        await asyncio.sleep(0.01)
        news.set()
        for _ in range(turns):
            await asyncio.sleep(0)
        if rest.cancel():
            with pytest.raises(asyncio.CancelledError):
                await rest
