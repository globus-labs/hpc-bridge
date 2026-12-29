"""Every mailbox read shares ONE HTTP session (the telemetry default's review, L2: one TLS handshake a pass, not one a
mailbox; then one for all of them, in a server of 200 nodes and 100 clients).

Against REAL Academy — hpc_bridge.exchange.AcademyExchange, Academy's own transport and its exchange server on
127.0.0.1 (tests/test_exchange_cut.py's) —: reads in a pass (`exchange.one_session`) and outside one open one session
between them and leave it open; the exchange's `close`, which the server's calls, closes it. And `telemetry.read_once`
end to end: five live records' mailboxes, their events and samples kept, over one session.
"""
from __future__ import annotations

import asyncio
import time
import uuid

import pytest

from hpc_bridge import exchange, login, stewards, telemetry
from hpc_bridge.core import Core
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeFacility
from tests.test_exchange_cut import CuttingExchange


@pytest.fixture
async def local():
    server = CuttingExchange()
    url = await server.start()
    try:
        yield server, url
    finally:
        await server.stop()


@pytest.fixture
def sessions(monkeypatch):
    """Every HTTP session Academy's transport opens, recorded."""
    from academy.exchange.cloud.client import HttpExchangeTransport

    made: list = []
    real = HttpExchangeTransport.create_session.__func__

    def counted(cls, info):
        s = real(cls, info)
        made.append(s)
        return s

    monkeypatch.setattr(HttpExchangeTransport, "create_session", classmethod(counted))
    return made


async def _post(url: str, box: str, events: list[dict]) -> None:
    """`events` sent into mailbox `box`, as a steward's push_event sends them (an `event` action, JSON)."""
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.identifier import AgentId
    from academy.message import ActionRequest, Message
    from academy.serialize import SerializationStrategy

    client = await HttpExchangeFactory(url).create_user_client(start_listener=False)
    try:
        dest = AgentId(uid=uuid.UUID(box), name=None, role="agent")
        for ev in events:
            body = ActionRequest(action="event", pargs=(ev,), serialization=SerializationStrategy.JSON,
                                 kind="action-request")
            await client.send(Message.create(client.client_id, dest, body))
    finally:
        await client.close()


@pytest.mark.slow
async def test_every_read_shares_one_session_which_the_server_s_close_closes(local, sessions, monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    _server, url = local
    ex = exchange.AcademyExchange(url, None)           # an exchange of the user's own, with no auth: no token needed
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.exchange = ex
    boxes = [await ex.new_mailbox("job") for _ in range(5)]
    for i, b in enumerate(boxes):
        await _post(url, b, [{"v": 1, "kind": "heartbeat", "n": i}])
    before = len(sessions)
    got: list[dict] = []
    async with exchange.one_session(ex):
        await asyncio.gather(*(ex.read_events(b, got.append, budget_s=3.0) for b in boxes[:3]))
    for b in boxes[3:]:                                 # outside a pass, and by the other read
        await ex.read_events(b, got.append, budget_s=3.0)
    await ex.read_started(boxes[0], got.append)
    assert sorted(e["n"] for e in got) == list(range(5))
    assert len(sessions) - before == 1 and not sessions[before].closed   # one, still open for the next read
    await Core(app).close()                             # the server goes
    assert all(s.closed for s in sessions)              # none left to "Unclosed client session": the client's, the reads'


async def test_read_once_reads_every_live_mailbox_over_one_session(local, sessions, tmp_path, monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://own.exchange.invalid/v1")   # no scope: no token needed
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)
    _server, url = local
    ex = exchange.AcademyExchange(url, None)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), stewards=True, telemetry=True)
    app.state.endpoint_id = str(uuid.uuid4())
    app.batch_autoloop = False
    app.exchange = ex
    app.ledger = led = Ledger.open(tmp_path / "state")
    now = time.time()
    led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0,
                     deadline=now + 3600, approved_by="s1", owner=Owner.here(), now=now - 60,
                     endpoint_id=app.state.endpoint_id)
    refs = []
    for i in range(5):
        ref = f"job-{i:012x}"
        led.reserve_job("env-0123456789ab", ref, session="s1", worst_case=1.0, state="running", now=now - 60)
        box = await ex.new_mailbox("job")
        led.add_steward_box("job", ref, mailbox=box, why_none=None, exchange=url, now=now - 30)
        agent = str(uuid.uuid4())
        await _post(url, box, [{"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - 20, "host": "c001",
                                "job": "1001", "scheduler": "slurm"},
                               {"v": 1, "kind": "sample", "agent": agent, "seq": 2, "t": now - 10, "host": "c001",
                                "period_s": 60.0, "job_cpu_used": 1.0, "job_cpus": 4}])
        refs.append(ref)
    before = len(sessions)
    assert await telemetry.read_once(app) == 5
    assert len(sessions) - before == 1                  # one session for the pass's five reads
    assert all(led.steward_box("job", r)["read_at"] is not None for r in refs)
    assert len(led.samples_since(0)) == 5 and all(len(led.stewards_of("job", r)) == 1 for r in refs)
    assert stewards.local(app).read_backoff == {}
    await ex.close()


async def test_opening_a_pass_s_session_is_bounded():
    """Review round 2: against an exchange that did not answer, opening the pass's session held the pass ~30 s. It is
    bounded (`open_s`: read_once passes its pass budget), and a pass whose session did not open still runs, each read
    deciding for itself."""
    class Unanswering:
        async def open_session(self):
            await asyncio.sleep(3600)

    t0 = time.monotonic()
    ran = False
    async with exchange.one_session(Unanswering(), open_s=0.3):
        ran = True
    assert ran and time.monotonic() - t0 < 2.0
