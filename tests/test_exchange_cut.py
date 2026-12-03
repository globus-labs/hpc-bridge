"""The exchange's listen stream, cut mid-body (found live on Aurora, 2026-12-03, job 9156633; academy-agents/academy#421).

The hosted exchange's SSE streams get cut (a reset, an early close: on Aurora direct, on Crux through the ALCF proxy,
from a laptop). Academy 1.0.0's `HttpExchangeTransport.listen` lets the cut's `aiohttp.ClientPayloadError` escape —
its PR #449 retries only OPENING the request — so the client's listener dies, and with it a Runtime's agent: on Aurora
the lead counterpart exited after 92 s and its job ended. `counterpart.guard_listen` is the stopgap, used at both ends.

These tests run REAL Academy (client, Runtime and its own exchange server, `academy.exchange.cloud.app`) on
127.0.0.1, with one addition: `CuttingExchange.cut()` closes the open listen streams mid-body, as the cut did. What
they pin (each written failing first, against 8eed39b):
(1) the guarded listen survives a cut and delivers the next message;
(2) the counterpart's Runtime (the shipped file's own `main()`, run as the node runs it) keeps running across a cut;
(3) hpc-bridge's exchange client keeps receiving replies (and its collector events) across a cut.
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from aiohttp import web


class CuttingExchange:
    """Academy's own exchange server, in this process, whose open listen streams `cut()` closes mid-body (the
    response is chunked SSE: closing its connection leaves the chunked body unfinished, as the live cut did). A cut
    stream's handler is cancelled with it, so a message sent after a cut waits in its mailbox for the next stream.
    That is a cut the server sees. One a proxy makes leaves the server's end of the old stream taking messages until
    its listen timeout, and those are lost: what these tests pin is that the listener lives on, not that every message
    sent during a cut arrives (a call times out and is sent again; a renewal repeats)."""

    def __init__(self) -> None:
        self.open: dict[object, tuple[str, asyncio.Task]] = {}   # a listen stream's transport -> (its mailbox, its handler)
        self.runner: web.AppRunner | None = None

    async def start(self) -> str:
        from academy.exchange.cloud.app import create_app

        app = create_app()

        @web.middleware
        async def listens(request: web.Request, handler):
            if request.path != "/mailbox/listen":
                return await handler(request)
            box = json.loads(json.loads(await request.text())["mailbox"])["uid"]
            t = request.transport          # kept: a closed request's own `transport` reads None
            self.open[t] = (box, asyncio.current_task())   # type: ignore[assignment]
            try:
                return await handler(request)
            finally:
                self.open.pop(t, None)

        app.middlewares.append(listens)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        return f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"   # type: ignore[union-attr]

    def streams(self, box: str | None = None) -> int:
        return sum(1 for b, _ in self.open.values() if box is None or b == str(box))

    def boxes(self) -> set[str]:
        return {b for b, _ in self.open.values()}

    def cut(self, *boxes: str) -> int:
        """Close the open listen streams of `boxes` (every one when none is named). Returns how many."""
        n = 0
        for t, (b, handler) in list(self.open.items()):
            if not boxes or b in {str(x) for x in boxes}:
                t.close()   # type: ignore[attr-defined]
                handler.cancel()
                n += 1
        return n

    async def stop(self) -> None:
        self.cut()   # a stream still open would hold the server's cleanup for its whole listen timeout
        if self.runner is not None:
            await self.runner.cleanup()


async def _until(pred, s: float = 20.0, what: str = "it never came to pass") -> None:
    end = time.monotonic() + s
    while not pred():
        assert time.monotonic() < end, what
        await asyncio.sleep(0.05)


@pytest.fixture
def unguarded(monkeypatch):
    """Academy's listen as shipped, restored after the test (a guard patches the class for its whole process)."""
    from academy.exchange.cloud.client import HttpExchangeTransport

    monkeypatch.setattr(HttpExchangeTransport, "listen", HttpExchangeTransport.listen)


async def _cut_and_wait(ex: CuttingExchange, *boxes: str) -> None:
    """Cut those streams, then wait until the server has dropped them (their handlers cancelled)."""
    assert ex.cut(*boxes) >= 1, "no listen stream was open to cut"
    await _until(lambda: all(ex.streams(b) == 0 for b in boxes) if boxes else ex.streams() == 0,
                 what="the cut streams' handlers never ended")


# ---- (1) the guard itself ----------------------------------------------------------------------------------------------

async def test_the_guarded_listen_survives_a_cut_and_delivers_the_next_message(unguarded):
    from academy.exchange.cloud.client import HttpExchangeTransport, _HttpConnectionInfo
    from academy.message import Message, PingRequest

    from hpc_bridge import counterpart

    counterpart.guard_listen()
    ex = CuttingExchange()
    url = await ex.start()
    info = _HttpConnectionInfo(url=url, additional_headers={})
    me = await HttpExchangeTransport.new(connection_info=info, auth_method=None)
    other = await HttpExchangeTransport.new(connection_info=info, auth_method=None)
    got: list = []

    async def listen() -> None:
        async for m in me.listen():
            got.append(m)

    task = asyncio.ensure_future(listen())
    try:
        await other.send(Message.create(other.mailbox_id, me.mailbox_id, PingRequest()))
        await _until(lambda: len(got) == 1 or task.done(), what="the first message never came")
        await _cut_and_wait(ex, str(me.mailbox_id.uid))
        await other.send(Message.create(other.mailbox_id, me.mailbox_id, PingRequest()))
        await _until(lambda: len(got) == 2 or task.done(), what="the message after the cut never came")
        assert not task.done(), task.exception()
        assert len(got) == 2 and ex.streams(str(me.mailbox_id.uid)) == 1   # listening again, on a new stream
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.gather(me.close(), other.close(), return_exceptions=True)
        await ex.stop()


# ---- (2) the counterpart's Runtime, as the node runs it ---------------------------------------------------------------

def _counterpart_home(tmp_path: Path, url: str) -> tuple[Path, Path]:
    """The facility home as lay_down leaves it (the shipped counterpart.py alone, counterpart.json), and a job dir."""
    from hpc_bridge import counterpart

    home = tmp_path / "home"
    d = home / ".hpc-bridge" / "counterpart"
    d.mkdir(parents=True)
    shutil.copy(counterpart.__file__, d / "counterpart.py")
    (d / "counterpart.json").write_text(json.dumps({"exchange": url, "heartbeat_s": 30}))
    job = tmp_path / "job"
    job.mkdir()
    return home, job


async def test_the_counterparts_runtime_keeps_running_across_a_cut(tmp_path, unguarded):
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.handle import Handle
    from academy.identifier import AgentId
    from academy.serialize import SerializationStrategy

    ex = CuttingExchange()
    url = await ex.start()
    home, job = _counterpart_home(tmp_path, url)
    argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
            "--swarm", "swm-0123456789ab", "--job", "job-cut", "--node", "0", "--dir", str(job),
            "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600), "--mailbox", str(uuid.uuid4()),
            "--native", "9156633", "--lead"]
    log = (tmp_path / "counterpart.log").open("w")
    proc = subprocess.Popen(argv, env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                            stdout=log, stderr=subprocess.STDOUT, cwd=str(job))
    uc = None
    try:
        rec = job / "counterparts" / "node0.json"
        await _until(lambda: rec.exists() or proc.poll() is not None, s=60, what="the counterpart never started")
        assert proc.poll() is None, (tmp_path / "counterpart.log").read_text()[-2000:]
        cp = json.loads(rec.read_text())["counterpart"]
        uc = await HttpExchangeFactory(url).create_user_client(start_listener=True)
        h = Handle(AgentId(uid=uuid.UUID(cp), name=None, role="agent"), exchange=uc,
                   request_serializer=SerializationStrategy.JSON)
        first = await asyncio.wait_for(h.action("call", "status", {}), 20)
        assert first["node"] == 0 and first["lead"] is True, first
        await _cut_and_wait(ex, cp)                                             # the counterpart's own stream
        again = await asyncio.wait_for(h.action("call", "status", {}), 20)
        assert again["node"] == 0 and proc.poll() is None, again                 # still there, still answering
        await asyncio.wait_for(h.action("call", "end", {}), 20)                 # the lead stops: its process exits
        await _until(lambda: proc.poll() is not None, s=30, what="the counterpart did not exit at end()")
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        log.close()
        if uc is not None:
            await asyncio.gather(uc.close(), return_exceptions=True)
        await ex.stop()


# ---- (3) hpc-bridge's own exchange client ------------------------------------------------------------------------------

async def test_hpc_bridges_exchange_client_keeps_receiving_replies_across_a_cut(unguarded):
    from academy.agent import Agent, action
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.handle import Handle
    from academy.identifier import AgentId
    from academy.runtime import Runtime, RuntimeConfig
    from academy.serialize import SerializationStrategy

    from hpc_bridge.exchange import AcademyExchange

    JSON = SerializationStrategy.JSON

    class Node(Agent):   # a counterpart's stand-in: its one action, as the real one answers it
        @action
        async def call(self, name: str, args: dict) -> dict:
            return {"answered": name}

    ex = CuttingExchange()
    url = await ex.start()
    factory = HttpExchangeFactory(url)
    other = await factory.create_user_client(start_listener=True)            # the test's own client
    reg = await other.register_agent(Node)
    node = asyncio.ensure_future(Runtime(Node(), exchange_factory=factory, registration=reg, config=RuntimeConfig(
        allowed_deserializers={JSON}, default_serializer=JSON)).run_until_complete())
    hb = AcademyExchange(url, None)
    try:
        box = await hb.new_mailbox()
        collector = Handle(AgentId(uid=uuid.UUID(box), name=None, role="agent"), exchange=other,
                           request_serializer=JSON)
        assert await hb.call(str(reg.agent_id.uid), "status", {}, timeout=20) == {"answered": "status"}
        await asyncio.wait_for(collector.action("event", {"kind": "heartbeat", "n": 1}), 20)
        await _until(lambda: bool(hb._boxes.get(box)), what="the first event never reached the collector")
        mine = [str(hb._client.client_id.uid), box]          # hpc-bridge's own streams: its client's, its collector's
        assert all(ex.streams(b) == 1 for b in mine), ex.boxes()
        await _cut_and_wait(ex, *mine)
        assert await hb.call(str(reg.agent_id.uid), "status", {}, timeout=20) == {"answered": "status"}
        await asyncio.wait_for(collector.action("event", {"kind": "heartbeat", "n": 2}), 20)
        await _until(lambda: [e.get("n") for e in hb._boxes.get(box, [])] == [1, 2],
                     what="the event after the cut never reached the collector")
    finally:
        node.cancel()
        for t in (node, *hb._runtimes):
            t.cancel()
        await asyncio.gather(node, *hb._runtimes, return_exceptions=True)
        for c in (hb._client, other):
            if c is not None:   # a client whose listener died re-raises its error here: the test said what failed
                await asyncio.gather(c.close(), return_exceptions=True)
        await ex.stop()
