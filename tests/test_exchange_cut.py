"""The exchange's listen stream, cut mid-body (found live on Aurora, 2026-12-03, job 9156633; academy-agents/academy#421).

The hosted exchange's SSE streams get cut (a reset, an early close: on Aurora direct, on Crux through the ALCF proxy,
from a laptop). Academy 1.0.0's `HttpExchangeTransport.listen` lets the cut's `aiohttp.ClientPayloadError` escape —
its PR #449 retries only OPENING the request — so the client's listener dies, and with it a Runtime's agent: on Aurora
the lead counterpart exited after 92 s and its job ended. `exchange.guard_listen` is the laptop's stopgap; the node's own
client listens again by itself (`counterpart.AgentRun`).

These tests run REAL Academy (its client, a Runtime and its own exchange server, `academy.exchange.cloud.app`) on
127.0.0.1, with one addition: `CuttingExchange.cut()` closes the open listen streams mid-body, as the cut did. What
they pin (each written failing first, against 8eed39b):
(1) the guarded listen survives a cut and delivers the next message;
(2) the counterpart's agent (the shipped file's own `main()`, run as the node runs it) keeps running across a cut;
(3) hpc-bridge's exchange client keeps receiving replies across a cut.
And a STALL (round 3b, written failing first against 8267cde): a half-open stream (a laptop's sleep, a proxy or NAT
dropping its state silently) sends nothing more and raises nothing — Academy's default client timeout has no read
bound, so its listen waited forever. Both ends now bound a read (`counterpart.SOCK_READ_S`; the hosted exchange pings
every 15 s), and listen again on the timeout too:
(4) the guarded listen survives a stall and delivers the next message;
(5) the counterpart's agent keeps answering across a stall;
(6) hpc-bridge's exchange client keeps receiving replies across a stall.
And the one "started" message (the slice-7 fix's round 2, the user's decision): (7) the shipped counterpart's `main()`,
run as the node runs it, sends its id to a swarm's mailbox that hpc-bridge made (`AcademyExchange.new_mailbox`), and
ANOTHER hpc-bridge client — a restart, a takeover — reads it there (`read_started`), once; and (slice 7, round 3)
(8) that read listens on a transport of its own, so it takes the message even while the client's own listen stream
is stalled, and the confirming call then gets no answer: what the read took must be kept (swarm_nodes._hear_started),
and tests/swarm_world.py's `deaf` read takes it too.
And the one client every swarm of a server shares, replaced while a call is in flight on it:
(9) with a new token, or by a `reconnect`, new calls go out by a new client, and the old one is closed only once the
call it carries is answered;
(10) a new client that cannot be made leaves the old one answering, and the calls after it try again;
(11) a mailbox read that stops early closes its connection, though the reads share one session: left open, the exchange
goes on putting the mailbox's messages into it, unread, and they never reach the next read;
(12) closing it waits for no client still being made, for the token held or for an older one.
"""
from __future__ import annotations

import asyncio
import functools
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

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
        self.stalls: set[str] = set()   # mailboxes whose next listen stream pings once, then says nothing more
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
                if box in self.stalls:   # a half-open stream: open, one ping, then silence (no error, no end)
                    self.stalls.discard(box)
                    resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                    resp.enable_chunked_encoding()
                    await resp.prepare(request)
                    await resp.write(b": ping\n\n")
                    await asyncio.sleep(3600)
                    return resp
                return await handler(request)
            finally:
                self.open.pop(t, None)

        app.middlewares.append(listens)
        # a subclass's own (tests/test_steward_exchange.py): `first` ahead of Academy's authentication (headers only:
        # it clones the request), `last` after it (they may read the body)
        first, last = self.middlewares()
        for m in reversed(first):
            app.middlewares.insert(0, m)
        app.middlewares.extend(last)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        return f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"   # type: ignore[union-attr]

    def middlewares(self) -> tuple[list, list]:
        return [], []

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
def fast_pings(monkeypatch):
    """The exchange pings its live streams every 0.2 s (the hosted one: every 15 s), so a read bound lowered to 1 s
    for a test trips only on a stalled stream, as the real 60 s does."""
    from academy.exchange.cloud import app
    from aiohttp_sse import sse_response

    monkeypatch.setattr(app, "sse_response", functools.partial(sse_response, ping_interval=0.2))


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

    from hpc_bridge import exchange

    exchange.guard_listen()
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

def _counterpart_home(tmp_path: Path, url: str, *, sock_read_s: float | None = None) -> tuple[Path, Path]:
    """The facility home as lay_down leaves it (the shipped counterpart.py alone, counterpart.json), and a job dir.
    `sock_read_s`: the shipped file's read bound, lowered in this copy (its process is not this one)."""
    from hpc_bridge import counterpart

    home = tmp_path / "home"
    d = home / ".hpc-bridge" / "counterpart"
    d.mkdir(parents=True)
    text = Path(counterpart.__file__).read_text()
    if sock_read_s is not None:
        text = text.replace("SOCK_READ_S = 60.0", f"SOCK_READ_S = {sock_read_s}")
    (d / "counterpart.py").write_text(text)
    (d / "counterpart.json").write_text(json.dumps({"exchange": url}))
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
            "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600),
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
        assert await hb.call(str(reg.agent_id.uid), "status", {}, timeout=20) == {"answered": "status"}
        mine = str(hb._client.client_id.uid)                 # hpc-bridge's one stream: its client's (no collector)
        assert ex.streams(mine) == 1, ex.boxes()
        await _cut_and_wait(ex, mine)
        assert await hb.call(str(reg.agent_id.uid), "status", {}, timeout=20) == {"answered": "status"}
    finally:
        node.cancel()
        await asyncio.gather(node, return_exceptions=True)
        for c in (hb, other):   # (a client whose listener died re-raises its error here: the test said what failed)
            await asyncio.gather(c.close(), return_exceptions=True)
        await ex.stop()


# ---- (4)-(6) a stalled stream: open, silent, no error -----------------------------------------------------------------

async def _stall_and_wait(ex: CuttingExchange, box: str) -> None:
    """Its next listen stream stalls: cut the current one, and wait until the client is on the stalled one."""
    ex.stalls.add(box)
    await _cut_and_wait(ex, box)
    await _until(lambda: box not in ex.stalls and ex.streams(box) == 1, what="the client never reopened its stream")


@pytest.mark.slow
async def test_the_guarded_listen_survives_a_stalled_stream_and_delivers_the_next_message(unguarded, fast_pings):
    import aiohttp
    from academy.exchange.cloud.client import HttpExchangeTransport, _HttpConnectionInfo
    from academy.message import Message, PingRequest

    from hpc_bridge import exchange

    exchange.guard_listen()
    ex = CuttingExchange()
    url = await ex.start()
    bound = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=1.0)     # the real one's 60 s, lowered
    me = await HttpExchangeTransport.new(connection_info=_HttpConnectionInfo(url=url, additional_headers={},
                                                                             client_timeout=bound), auth_method=None)
    other = await HttpExchangeTransport.new(connection_info=_HttpConnectionInfo(url=url, additional_headers={}),
                                            auth_method=None)
    got: list = []

    async def listen() -> None:
        async for m in me.listen():
            got.append(m)

    task = asyncio.ensure_future(listen())
    try:
        await other.send(Message.create(other.mailbox_id, me.mailbox_id, PingRequest()))
        await _until(lambda: len(got) == 1 or task.done(), what="the first message never came")
        await _stall_and_wait(ex, str(me.mailbox_id.uid))
        await other.send(Message.create(other.mailbox_id, me.mailbox_id, PingRequest()))
        await _until(lambda: len(got) == 2 or task.done(), s=10, what="the message after the stall never came")
        assert not task.done(), task.exception()
        assert len(got) == 2
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.gather(me.close(), other.close(), return_exceptions=True)
        await ex.stop()


@pytest.mark.slow
async def test_the_counterparts_runtime_keeps_answering_across_a_stalled_stream(tmp_path, unguarded, fast_pings):
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.handle import Handle
    from academy.identifier import AgentId
    from academy.serialize import SerializationStrategy

    ex = CuttingExchange()
    url = await ex.start()
    home, job = _counterpart_home(tmp_path, url, sock_read_s=1.0)
    argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
            "--swarm", "swm-0123456789ab", "--job", "job-stall", "--node", "0", "--dir", str(job),
            "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600),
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
        assert (await asyncio.wait_for(h.action("call", "status", {}), 20))["node"] == 0
        await _stall_and_wait(ex, cp)                                           # its stream: open and silent
        again = await asyncio.wait_for(h.action("call", "status", {}), 10)
        assert again["node"] == 0 and proc.poll() is None, again
        await asyncio.wait_for(h.action("call", "end", {}), 20)
        await _until(lambda: proc.poll() is not None, s=30, what="the counterpart did not exit at end()")
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        log.close()
        if uc is not None:
            await asyncio.gather(uc.close(), return_exceptions=True)
        await ex.stop()


@pytest.mark.slow
async def test_hpc_bridges_exchange_client_keeps_receiving_replies_across_a_stalled_stream(unguarded, fast_pings,
                                                                                        monkeypatch):
    from academy.agent import Agent, action
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.runtime import Runtime, RuntimeConfig
    from academy.serialize import SerializationStrategy

    from hpc_bridge import counterpart
    from hpc_bridge.exchange import AcademyExchange

    monkeypatch.setattr(counterpart, "SOCK_READ_S", 1.0, raising=False)         # the real 60 s, lowered
    JSON = SerializationStrategy.JSON

    class Node(Agent):
        @action
        async def call(self, name: str, args: dict) -> dict:
            return {"answered": name}

    ex = CuttingExchange()
    url = await ex.start()
    factory = HttpExchangeFactory(url)
    other = await factory.create_user_client(start_listener=False)
    reg = await other.register_agent(Node)
    node = asyncio.ensure_future(Runtime(Node(), exchange_factory=factory, registration=reg, config=RuntimeConfig(
        allowed_deserializers={JSON}, default_serializer=JSON)).run_until_complete())
    hb = AcademyExchange(url, None)
    try:
        assert await hb.call(str(reg.agent_id.uid), "status", {}, timeout=20) == {"answered": "status"}
        await _stall_and_wait(ex, str(hb._client.client_id.uid))               # hpc-bridge's own stream
        assert await hb.call(str(reg.agent_id.uid), "status", {}, timeout=10) == {"answered": "status"}
    finally:
        node.cancel()
        await asyncio.gather(node, return_exceptions=True)
        for c in (hb, other):   # (a client whose listener died re-raises its error here: the test said what failed)
            await asyncio.gather(c.close(), return_exceptions=True)
        await ex.stop()


# ---- (7) the one "started" message, through a swarm's mailbox that outlives its maker ------------------------------

@pytest.mark.slow
async def test_a_counterparts_started_message_waits_in_the_swarms_mailbox_for_any_later_client(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = CuttingExchange()
    url = await ex.start()
    maker, later = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _counterpart_home(tmp_path, url)
    proc = log = None
    try:
        box = await maker.new_mailbox()                                         # at the submit, by the first server
        await maker.close()                                                    # …which then goes away
        argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
                "--swarm", "swm-0123456789ab", "--job", "job-box", "--node", "0", "--dir", str(job),
                "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600), "--mailbox", box,
                "--native", "9156633", "--lead", f"--t0={time.time() - 5:.3f}"]
        log = (tmp_path / "counterpart.log").open("w")
        proc = subprocess.Popen(argv, env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                                stdout=log, stderr=subprocess.STDOUT, cwd=str(job))
        rec = job / "counterparts" / "node0.json"
        await _until(lambda: rec.exists() or proc.poll() is not None, s=60, what="the counterpart never started")
        assert proc.poll() is None, (tmp_path / "counterpart.log").read_text()[-2000:]
        cp = json.loads(rec.read_text())["counterpart"]
        got: list = []
        end = time.monotonic() + 20
        while not got and time.monotonic() < end:                               # the restarted server's looks
            await later.read_started(box, got.append)
        assert [(m["counterpart"], m["node"], m["swarm"]) for m in got] == [(cp, 0, "swm-0123456789ab")], got
        steps = got[0]["timings"]                                               # where its start-up time went
        assert list(steps) == ["t0", "t_proc", "t_imported", "t_registered", "t_running"], steps
        assert None not in steps.values() and list(steps.values()) == sorted(steps.values()), steps
        again: list = []
        await later.read_started(box, again.append)
        assert again == []                                                      # read once
        assert (await later.call(cp, "status", {}, timeout=20))["node"] == 0    # and it answers: renewals can begin
        await later.end_mailbox(box)                                            # the swarm closed: its mailbox goes
        await later.end_mailbox(box)                                            # (again: nothing)
        await later.call(cp, "end", {}, timeout=20)
        await _until(lambda: proc.poll() is not None, s=30, what="the counterpart did not exit at end()")
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        if proc is not None:
            proc.wait(timeout=10)
        if log is not None:
            log.close()
        await asyncio.gather(maker.close(), later.close())
        await ex.stop()


# ---- (8) the read takes the message while hpc-bridge's own listener is stalled ---------------------------------------

@pytest.mark.slow
async def test_a_mailbox_read_takes_the_message_while_the_clients_listener_is_stalled(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = CuttingExchange()
    url = await ex.start()
    maker, later = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _counterpart_home(tmp_path, url)
    proc = log = None
    try:
        box = await maker.new_mailbox()
        argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
                "--swarm", "swm-0123456789ab", "--job", "job-box", "--node", "0", "--dir", str(job),
                "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600), "--mailbox", box,
                "--native", "9156633", "--lead"]
        log = (tmp_path / "counterpart.log").open("w")
        proc = subprocess.Popen(argv, env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                                stdout=log, stderr=subprocess.STDOUT, cwd=str(job))
        rec = job / "counterparts" / "node0.json"
        await _until(lambda: rec.exists() or proc.poll() is not None, s=60, what="the counterpart never started")
        assert proc.poll() is None, (tmp_path / "counterpart.log").read_text()[-2000:]
        cp = json.loads(rec.read_text())["counterpart"]
        await asyncio.sleep(2.0)                                                # its one message is in the mailbox
        me = str((await later._user()).client_id.uid)                           # the client and its listener
        await _until(lambda: ex.streams(me) >= 1, s=10, what="no listen stream of the client's")
        ex.stalls.add(me)                                                       # its next stream: a ping, silence
        ex.cut(me)
        await asyncio.sleep(1.5)
        got: list = []
        await later.read_started(box, got.append)                              # a transport of its own: it reads
        assert [m["counterpart"] for m in got] == [cp], got
        with pytest.raises(TimeoutError):
            await later.call(cp, "status", {}, timeout=3)                       # the confirm's answer: lost
        again: list = []
        await later.read_started(box, again.append)
        assert again == []                                                      # gone from the exchange: kept or lost
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        if proc is not None:
            proc.wait(timeout=10)
        if log is not None:
            log.close()
        await asyncio.gather(maker.close(), later.close())
        await ex.stop()


# ---- (9)-(12) the one client, shared: replaced under a call, and a read that stops early ------------------------------

class NoNewMailbox(CuttingExchange):
    """Academy's exchange, which makes no mailbox while `refusing` is set (so no new client), and counts the asks. A
    400: Academy's client does not try it again."""

    def __init__(self) -> None:
        super().__init__()
        self.refusing = False
        self.refused = 0

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def refuse(request: web.Request, handler):
            if self.refusing and request.method == "POST" and request.path == "/mailbox":
                self.refused += 1
                return web.Response(status=400, text="made-up refusal")
            return await handler(request)

        return [refuse], []


@pytest.fixture
async def shared():
    """A counterpart's stand-in at work on a `NoNewMailbox` exchange, and hpc-bridge's client of it: a "slow" call says
    it has `begun`, and is answered at `go`."""
    from academy.agent import Agent, action
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.runtime import Runtime, RuntimeConfig
    from academy.serialize import SerializationStrategy

    from hpc_bridge.exchange import AcademyExchange

    JSON = SerializationStrategy.JSON
    begun, go = asyncio.Event(), asyncio.Event()

    class Node(Agent):
        @action
        async def call(self, name: str, args: dict) -> dict:
            if name == "slow":
                begun.set()
                await go.wait()
            return {"answered": name}

    server = NoNewMailbox()
    url = await server.start()
    factory = HttpExchangeFactory(url)
    other = await factory.create_user_client(start_listener=False)
    reg = await other.register_agent(Node)
    node = asyncio.ensure_future(Runtime(Node(), exchange_factory=factory, registration=reg, config=RuntimeConfig(
        allowed_deserializers={JSON}, default_serializer=JSON)).run_until_complete())
    hb = AcademyExchange(url, "tok-1")            # (this exchange checks no token)

    async def ask(name: str) -> dict:
        return await hb.call(str(reg.agent_id.uid), name, {}, timeout=20)

    try:
        yield SimpleNamespace(server=server, hb=hb, ask=ask, begun=begun, go=go)
    finally:
        go.set()
        await hb.close()
        node.cancel()
        await asyncio.gather(node, return_exceptions=True)
        await asyncio.gather(other.close(), return_exceptions=True)
        await server.stop()


@pytest.mark.parametrize("by", ["a new token", "a reconnect"])
async def test_a_client_replaced_under_a_call_is_closed_once_that_call_is_answered(shared, by):
    hb, server = shared.hb, shared.server
    slow = asyncio.ensure_future(shared.ask("slow"))
    await asyncio.wait_for(shared.begun.wait(), 20)
    old = hb._client
    its_stream = str(old.client_id.uid)
    await _until(lambda: server.streams(its_stream) == 1, what="the old client never listened")   # (later than its call)
    if by == "a new token":
        hb.adopt_token("tok-2")
    else:
        await hb.reconnect(1000.0)
    assert await shared.ask("status") == {"answered": "status"}
    assert hb._client is not old                                   # a new client's call, answered…
    assert server.streams(its_stream) == 1 and not slow.done()     # …while the old one still listens for its own
    shared.go.set()
    assert await slow == {"answered": "slow"}
    await _until(lambda: server.streams(its_stream) == 0, what="the old client was never closed")
    assert old._transport._session.closed and await shared.ask("status") == {"answered": "status"}


async def test_a_new_client_that_cannot_be_made_leaves_the_old_one_at_work(shared):
    hb, server = shared.hb, shared.server
    slow = asyncio.ensure_future(shared.ask("slow"))
    await asyncio.wait_for(shared.begun.wait(), 20)
    old = hb._client
    server.refusing = True
    await hb.reconnect(1000.0)                                     # raises nothing: the swarm that asked goes on
    assert server.refused == 1 and hb._client is old
    for tries in (2, 3):                                           # a healthy swarm's calls: answered by the old one,
        assert await shared.ask("status") == {"answered": "status"}
        await _until(lambda n=tries: server.refused == n and hb._making.done(), what="no call tried again")
    assert hb._client is old                                       # and each has tried for a new one
    server.refusing = False
    assert await shared.ask("status") == {"answered": "status"}
    await _until(lambda: hb._client is not old, what="no new client once the exchange made mailboxes again")
    assert await shared.ask("status") == {"answered": "status"} and server.refused == 3
    shared.go.set()
    assert await slow == {"answered": "slow"}


async def test_a_read_that_stops_early_ends_its_stream_at_the_exchange(shared):
    from academy.identifier import AgentId
    from academy.message import ActionRequest, Message
    from academy.serialize import SerializationStrategy

    hb, server = shared.hb, shared.server
    box = await hb.new_mailbox("job")

    async def post(n: int) -> None:
        body = ActionRequest(action="event", pargs=({"kind": "heartbeat", "n": n},), kind="action-request",
                             serialization=SerializationStrategy.JSON)
        dest = AgentId(uid=uuid.UUID(box), name=None, role="agent")
        await hb._client.send(Message.create(hb._client.client_id, dest, body))

    got: list = []
    lines: set = set()                                             # the connections the reads' streams came by

    def keep(event: dict) -> None:
        got.append(event["n"])
        lines.update(t for t, (b, _) in server.open.items() if b == box)

    def full(event: dict) -> None:
        keep(event)
        raise OSError("disk full")

    async def ended() -> None:
        await _until(lambda: all(t.is_closing() for t in lines), s=5, what="a stopped read's connection is still open")
        await _until(lambda: server.streams(box) == 0, s=5, what="the exchange still feeds a stopped read's stream")

    await post(0)
    await hb.read_events(box, keep, budget_s=0.0)                  # its budget is spent at the first message
    await ended()
    await post(1)
    with pytest.raises(OSError) as failed:                         # held to the end, and with it the read's own frames
        await hb.read_events(box, full, budget_s=5.0)
    await ended()
    for n in (2, 3):                                               # one read to its end leaves its connection to the next
        await post(n)
        await hb.read_events(box, keep, budget_s=5.0)
    assert got == [0, 1, 2, 3] and len(lines) == 3 and not hb._session.closed, failed


async def test_closing_waits_for_no_client_that_is_still_being_made():
    from hpc_bridge.exchange import AcademyExchange

    async def silent(reader, writer):
        await reader.read()
        writer.close()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)    # it takes a request and answers nothing
    hb = AcademyExchange(f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}", None)
    for token in ("tok-1", "tok-2"):                               # each call starts the making of a client
        hb.adopt_token(token)
        with pytest.raises(TimeoutError):
            await hb.call(str(uuid.uuid4()), "status", {}, timeout=0.2)
    await asyncio.wait_for(hb.close(), 5)
    assert not hb._tasks
    server.close()
