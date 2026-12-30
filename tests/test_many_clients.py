"""One server for many clients: 100 of them waiting at once beside a swarm of 200 nodes (the gate of Wave 3C-1).

All of a server's calls run on one event loop, so what one of them does there, every other waits behind. Measured is how
late that loop runs a timer while everybody waits, some read the telemetry of all the nodes and their bill, the swarm's
leases are renewed and its nodes accounted, and the ledger changes the whole time; and each client is told of its own
work and spend alone."""
from __future__ import annotations

import asyncio
import contextlib
import gc
import statistics
import sys
import time
from collections.abc import AsyncIterator, Iterator

import pytest

from hpc_bridge import ledger_session, server, spend_view, swarm_nodes, waits
from hpc_bridge.agents import Agent
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.governance import Tick
from hpc_bridge.models import SwarmTerms, TelemetryView
from tests.support.sessions import _facilities

CLIENTS, NODES = 100, 200
LAG_S = 0.1      # the gate: how late the loop runs a timer, at the 99th percentile
SID = "swm-0123456789ab"


class _Lag:
    """How late the loop ran a timer of 5 ms, each time (`late`), and the CPU time its thread used meanwhile (`cpu`):
    the server's own work, where a busy machine makes every process late."""

    def __init__(self) -> None:
        self.late: list[float] = []
        self.cpu: list[float] = []

    @contextlib.asynccontextmanager
    async def measured(self) -> AsyncIterator[_Lag]:
        async def probe() -> None:
            while True:
                due, used = time.perf_counter() + 0.005, time.thread_time()
                await asyncio.sleep(0.005)
                self.late.append(time.perf_counter() - due)
                self.cpu.append(time.thread_time() - used)

        task = asyncio.ensure_future(probe())
        try:
            yield self
        finally:
            task.cancel()


def _p99(took: list[float]) -> float:
    return statistics.quantiles(took, n=100)[98]


class _Exchange:
    """Every counterpart answers its renewal after a moment."""

    url = "https://exchange.example.invalid/v1"

    async def call(self, counterpart, action, args, *, timeout):
        assert action == "renew"
        await asyncio.sleep(0.01)
        return {"lease_until": time.time() + 3600, "running": int(counterpart.removeprefix("cp-")) % 2}


def _swarm(app: AppCtx) -> None:
    """An open swarm of 200 nodes that this server runs, the first 100 each given to a worker (`worker-<i>`)."""
    led, now, me = ledger_session.ledger_of(app), time.time(), ledger_session.owner_of(app)
    app.exchange = _Exchange()
    terms = SwarmTerms(facility="alpha", coordinator="coord", agents=NODES, jobs=1, nodes_per_job=NODES,
                       walltime="02:00:00", request="sbatch", hours_per_agent=2.0, deadline_hours=4.0, cap=400.0,
                       rate=1.0, worst_case=400.0)
    sid = led.ask_swarm(SID, facility="alpha", endpoint_id="ep-alpha", root_id="the-swarms", coordinator="coord",
                        identity="user", terms=terms.model_dump(), digest="d", owner=me)["id"]
    assert sid == SID and led.open_swarm(SID)["state"] == "open"
    led.add_envelope("env-swarm", facility="alpha", account=None, unit="node-hours", cap=400.0, deadline=now + 86400,
                     approved_by=SID, owner=me, endpoint_id="ep-alpha")
    led.reserve_job("env-swarm", "job-swarm", session=SID, source="swarm", worst_case=400.0, walltime_s=7200.0,
                    rate=float(NODES), scheduler="slurm", nodes=NODES, deadline=now + 86400)
    led.update_job("job-swarm", native_id="999", state="running", started_at=now - 600, sched_state="RUNNING", metered_at=now)
    led.update_swarm(SID, job_id="job-swarm", envelope_id="env-swarm", heartbeat=now)
    led.add_swarm_nodes(SID, "job-swarm", NODES)
    for i in range(CLIENTS):
        handle = f"hnd-{i:012x}"
        assert led.assign_swarm_slice(SID, f"w{i}", handle, per_agent=1, agents=NODES, now=now)[0] == "assigned"
        assert led.bind_handle(handle, f"worker-{i}", per_agent=1) == "ok"
    with led._tx(immediate=True) as c:
        c.execute("update swarm_node set state = 'up', last_seen = ?, counterpart = 'cp-' || node_idx", (now,))
        c.execute("update swarm_slice set acct_at = ?", (now,))
    led.add_samples("job", "job-swarm", [
        ({"agent": f"cp-{i}", "seq": m, "t": now - 60 * m, "host": f"n{i}", "period_s": 60.0, "job_cpus": 64,
          "job_cpu_used": 32.0, "job_mem_mb": 8000.0, "job_mem_limit_mb": 16000.0, "unknown": []}, now - 60 * m)
        for i in range(NODES) for m in range(8)])


def _job(app: AppCtx, i: int) -> str:
    """A queued job of client `i`'s own."""
    led, now, env, job = ledger_session.ledger_of(app), time.time(), f"env-{i:012x}", f"job-{i:012x}"
    led.add_envelope(env, facility="alpha", account=None, unit="node-hours", cap=1000.0, deadline=now + 86400,
                     approved_by=app.session_token, owner=ledger_session.owner_of(app), endpoint_id="ep-alpha")
    led.reserve_job(env, job, session=app.session_token, worst_case=500.0, walltime_s=3600.0, rate=1.0,
                    scheduler="slurm", deadline=now + 86400)
    led.update_job(job, native_id=str(1000 + i), state="queued", sched_state="PENDING", metered_at=now)
    return job


@pytest.fixture
def world(monkeypatch) -> Iterator[Core]:
    async def tick(app, *, envelope_ids=None, **_kw):
        await asyncio.sleep(0.005)
        return Tick(True)

    monkeypatch.setattr(waits, "tick", tick)
    session, _bound = _facilities("alpha", "beta")
    _swarm(session.app)
    server._spare_the_collector()   # as the server does as it starts. (A test process holds what other tests left, too)
    yield session
    gc.unfreeze()


async def _tick(app: AppCtx) -> None:
    """What the swarm's loop does to its nodes in one look."""
    led = ledger_session.ledger_of(app)
    await swarm_nodes._renew(app, led.swarm(SID), time.time())
    swarm_nodes.accrue(led, SID, time.time())


async def _watch(world: Core, client, told: list[TelemetryView]) -> None:
    """A client that asks for the telemetry of all the nodes again and again, and for its bill."""
    while True:
        told.append(await world.call(Agent("coord"), client=client).node_telemetry(SID))
        spend_view.session_bill(world.app.for_client(client))


def test_a_server_begins_with_what_it_loaded_out_of_the_collectors_way(monkeypatch):
    """A full garbage collection stops the loop for as long as it walks the heap: tens of ms for the imports alone."""
    frozen: list[int] = []
    monkeypatch.setattr(sys, "argv", ["hpc-bridge"])
    monkeypatch.setattr(server.mcp, "run", lambda: frozen.append(gc.get_freeze_count()))
    try:
        server.main()
    finally:
        gc.unfreeze()
    assert frozen and frozen[0] > 50_000


@pytest.mark.slow
async def test_a_hundred_clients_wait_beside_a_swarm_of_200_nodes_and_the_loop_stays_on_time(world: Core):
    app, idle, lag = world.app, _Lag(), _Lag()
    led = ledger_session.ledger_of(app)
    clients = [world.new_client() for _ in range(CLIENTS)]
    jobs = [_job(app.for_client(c), i) for i, c in enumerate(clients)]
    for _ in range(3):   # (a machine busy with other things is late now and then: the best of three)
        idle, lag = _Lag(), _Lag()
        async with idle.measured():
            await asyncio.sleep(0.5)
        async with lag.measured():
            told: list[TelemetryView] = []
            running = [asyncio.ensure_future(_watch(world, c, told)) for c in clients[::10]]
            for i, (c, job) in enumerate(zip(clients, jobs, strict=True)):   # each request comes in by itself
                for call in (world.call(client=c).wait_for([job], 60),
                             world.call(Agent(f"worker-{i}"), client=c).wait_for([SID], 60)):
                    running.append(asyncio.ensure_future(call))
                    await asyncio.sleep(0)
            end = time.monotonic() + 2.0
            while time.monotonic() < end:
                await _tick(app)
                led.update_swarm(SID, heartbeat=time.time())
                await asyncio.sleep(0.01)
            assert not any(t.done() for t in running), next(t.result() for t in running if t.done())
        for t in running:
            t.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        assert told and {(t.phase, (t.nodes_shown or 0) + (t.nodes_omitted or 0)) for t in told} == {("shown", NODES)}
        if _p99(lag.late) < LAG_S and _p99(lag.cpu) < LAG_S / 2:
            break
    late, work, noise = (_p99(x) * 1e3 for x in (lag.late, lag.cpu, idle.late))
    said = f"at the 99th percentile {late:.0f} ms late with {work:.0f} ms of work; an idle loop {noise:.0f} ms late"
    print(said)
    assert _p99(lag.cpu) < LAG_S / 2, said
    assert _p99(lag.late) < LAG_S or _p99(idle.late) > 0.01, said


async def test_a_swarms_look_at_200_nodes_writes_once_for_their_leases_and_once_for_their_accounts(world: Core):
    led = ledger_session.ledger_of(world.app)
    said: list[str] = []
    led._con.set_trace_callback(said.append)
    await _tick(world.app)
    led._con.set_trace_callback(None)
    assert [s for s in said if s.startswith(("begin", "commit"))] == ["begin immediate", "commit"] * 2
    # ... and what 200 of them get alike in one statement: between two of them another thread may run for milliseconds
    assert 0 < len([s for s in said if s.startswith("update")]) < 12, len(said)
    nodes = led.swarm_slices(SID)
    assert [n["running"] for n in nodes] == [i % 2 for i in range(NODES)]
    assert all(n["free_s"] + n["busy_s"] + n["held_s"] > 0 for n in nodes)


async def test_each_of_a_hundred_clients_is_told_of_its_own_work_and_spend_alone(world: Core):
    """They wait at once, each for its own job. Each job ends in its turn, and with its own bill."""
    led = ledger_session.ledger_of(world.app)
    clients = [world.new_client() for _ in range(CLIENTS)]
    jobs = [_job(world.app.for_client(c), i) for i, c in enumerate(clients)]
    calls = [asyncio.ensure_future(world.call(client=c).wait_for([job], 60))
             for c, job in zip(clients, jobs, strict=True)]
    await asyncio.sleep(0.2)
    for i, job in enumerate(jobs):
        led.update_job(job, state="failed" if i % 2 else "done", sched_state="COMPLETED", ended_at=time.time(),
                       charged=float(i + 1), meter_source="sacct", released_at=time.time())
        await asyncio.sleep(0)
    for i, (job, call) in enumerate(zip(jobs, calls, strict=True)):
        out = await asyncio.wait_for(call, 60)
        assert (out.woke, [x.state for x in out.items]) == ([job], ["failed" if i % 2 else "done"]), (i, out)
        assert out.session_spend == pytest.approx(i + 1), (i, out)
