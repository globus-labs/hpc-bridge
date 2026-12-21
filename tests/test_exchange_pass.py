"""A telemetry read pass shares ONE HTTP session (the telemetry default's review, L2: one TLS handshake a pass, not one
a mailbox).

Against REAL Academy — hpc_bridge.exchange.AcademyExchange, Academy's own transport and its exchange server on
127.0.0.1 (tests/test_exchange_cut.py's) —: a pass's reads (`exchange.one_session`) open one session between them, read
every mailbox, never close the shared session under a read, and close it at the end; a read outside a pass opens its
own as before. And `telemetry.read_once` end to end: five live records' mailboxes, their events and samples kept, over
one session.
"""
from __future__ import annotations

import time
import uuid

import pytest

from hpc_bridge import exchange, login, stewards, telemetry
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
async def test_a_pass_s_reads_share_one_session_and_close_it_at_the_end(local, sessions, monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    _server, url = local
    ex = exchange.AcademyExchange(url, None)           # an exchange of the user's own, with no auth: no token needed
    boxes = [await ex.new_mailbox("job") for _ in range(5)]
    for i, b in enumerate(boxes):
        await _post(url, b, [{"v": 1, "kind": "heartbeat", "n": i}])
    before = len(sessions)
    got: list[dict] = []
    async with exchange.one_session(ex):
        for b in boxes:
            await ex.read_events(b, got.append, budget_s=3.0)
        shared = sessions[before]
        assert not shared.closed                        # never closed under a read
    assert sorted(e["n"] for e in got) == list(range(5))
    assert len(sessions) - before == 1 and shared.closed   # one session for five mailboxes, closed at the end
    await _post(url, boxes[0], [{"v": 1, "kind": "heartbeat", "n": 9}])
    before = len(sessions)
    await ex.read_events(boxes[0], got.append, budget_s=3.0)   # outside a pass: its own, as before
    assert len(sessions) - before == 1 and sessions[-1].closed and got[-1]["n"] == 9
    await exchange._close_client(ex._client)


@pytest.mark.slow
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
    await exchange._close_client(ex._client)


async def test_opening_a_pass_s_session_is_bounded():
    """Review round 2: opening the pass's session builds the client, under its lock; against an exchange that does
    not answer it held that lock ~30 s a pass. It is bounded (`open_s`: read_once passes its pass budget), and a pass
    whose session did not open reads as before, each read deciding for itself."""
    import asyncio

    class Unanswering:
        async def open_session(self):
            await asyncio.sleep(3600)

    t0 = time.monotonic()
    async with exchange.one_session(Unanswering(), open_s=0.3):
        assert exchange._PASS_SESSION.get() is None
    assert time.monotonic() - t0 < 2.0
