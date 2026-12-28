"""The swarm role against an exchange that blips, against RV2's review of the node counterpart (overnight 2026-12-20;
vault `Modules/counterpart.md`, `Planned/Agent swarms.md` D19). Written failing first, against bfab500a.

D19: "a short laptop sleep or network blip does not end the swarm" — its dead-man switch (15 minutes at least) is
what ends an unreachable one. But the swarm role's exchange client had Academy's defaults (one retry of each request,
one registration try) and its listen guard let every failure to OPEN the stream through: two 503s a second apart, at
one of the stream's reopenings (one every listen timeout, 60 s, ~2800 over a 47 h swarm), ended the lead — and the
job with it. And a Runtime that ended any way but its own stop left the node's commands running, with no lease and no
counterpart (finding 2); a node reached over ssh started every command with HUP, INT and QUIT ignored (finding 4).

These run Academy's REAL exchange server (on 127.0.0.1: tests/test_exchange_cut.py's CuttingExchange) and the
SHIPPED counterpart.py as a node runs it (`main()`), its constants lowered in the copy where a test says so. What the
node's listening opens again is also tested in this process, over a stand-in for its exchange. Synthetic ids only.

Section (5), the consolidation's Stage 10b: the exchange refusing the node's credential (a 403), or the credential
rewritten under it. The node waits for a newer one and runs again as the same agent, its commands untouched, as a
steward does; its own clock ends it if none comes.
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest
from aiohttp import web

from tests.test_exchange_cut import CuttingExchange, _counterpart_home, _until
from tests.test_steward_exchange import TapExchange, _credential, _events, _hash

SWARM = "swm-0123456789ab"


class FlakyExchange(CuttingExchange):
    """Academy's exchange whose listen route answers `down` (503: a proxy or load balancer in front of a restarting or
    overloaded exchange; 404: the mailbox gone) while it is set."""

    def __init__(self) -> None:
        super().__init__()
        self.down: int | None = None
        self.refused = 0

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def flaky(request: web.Request, handler):
            if self.down is not None and request.path == "/mailbox/listen":
                self.refused += 1
                return web.Response(status=self.down, text="made-up refusal")
            return await handler(request)

        return [flaky], []


class Run:
    """One shipped counterpart, started as its job script starts it (`launch`: what goes before its command line).
    `mailbox`: the swarm's; `cfg`: more of counterpart.json; `credential`: the one its facility home holds."""

    def __init__(self, tmp_path: Path, url: str, *, node: int = 0, dead_man_s: float = 900,
                 deadline: float | None = None, lower: dict[str, str] | None = None,
                 launch: list[str] | None = None, mailbox: str | None = None, cfg: dict | None = None,
                 credential: str | None = None) -> None:
        self.tmp_path, self.node = tmp_path, node
        self.detached = launch is not None   # its launch line returns at once (`nohup … &`): only its record says up
        self.home, self.job = _counterpart_home(tmp_path, url)
        p = self.home / ".hpc-bridge" / "counterpart" / "counterpart.py"
        text = p.read_text()
        for a, b in (lower or {}).items():   # a constant this build may not have is left (the red run's build)
            text = text.replace(a, b)
        p.write_text(text)
        (p.parent / "counterpart.json").write_text(json.dumps({"exchange": url, **(cfg or {})}))
        if credential is not None:
            _credential(self.home, credential)
        self.log_path = tmp_path / f"counterpart{node}.log"
        argv = [sys.executable, "-I", str(p), "--swarm", SWARM, "--job", f"job-made-up-{node}", "--node", str(node),
                "--dir", str(self.job), "--dead-man-s", str(dead_man_s),
                "--deadline", str(int(time.time()) + 3600 if deadline is None else deadline),
                "--native", "9000001.made-up"] + (["--lead"] if node == 0 else []) + (
                    ["--mailbox", mailbox] if mailbox else [])
        self.log = self.log_path.open("w")
        env = {"HOME": str(self.home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
        self.proc = subprocess.Popen((launch or []) + argv, env=env, stdout=self.log, stderr=subprocess.STDOUT,
                                     cwd=str(self.job))
        self.clients: list = []

    def rotate(self, tok: str) -> None:
        """A newer credential in the facility home, as a rotation leaves it."""
        t = time.time() + 1
        os.utime(_credential(self.home, tok), (t, t))

    def text(self) -> str:
        return self.log_path.read_text()

    def tail(self) -> str:
        return self.text()[-2500:]

    @property
    def record(self) -> Path:
        return self.job / "counterparts" / f"node{self.node}.json"

    async def up(self) -> str:
        await _until(lambda: self.record.exists() or (not self.detached and self.proc.poll() is not None), s=60,
                     what="the counterpart never came up")
        assert self.record.exists(), self.tail()
        return str(json.loads(self.record.read_text())["counterpart"])

    async def handle(self, url: str, cp: str):
        """A new user client of this test's (hpc-bridge's end) and a handle on the counterpart."""
        from academy.exchange.cloud.client import HttpExchangeFactory
        from academy.handle import Handle
        from academy.identifier import AgentId
        from academy.serialize import SerializationStrategy

        uc = await HttpExchangeFactory(url).create_user_client(start_listener=True)
        self.clients.append(uc)
        return Handle(AgentId(uid=uuid.UUID(cp), name=None, role="agent"), exchange=uc,
                      request_serializer=SerializationStrategy.JSON)

    async def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(timeout=10)
        self.log.close()
        await asyncio.gather(*(asyncio.wait_for(uc.close(), 5) for uc in self.clients), return_exceptions=True)


async def _call(h, name: str, args: dict | None = None, s: float = 20.0) -> dict:
    return await asyncio.wait_for(h.action("call", name, args or {}), s)


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def _restart_keeping_mailboxes(ex: CuttingExchange, port: int, down_s: float) -> web.AppRunner:
    """The exchange gone for `down_s` (its port refusing connections), then back on the same port with the same
    mailboxes (as the hosted exchange's, which a restart keeps)."""
    from academy.exchange.cloud.app import MANAGER_KEY, create_app

    assert ex.runner is not None
    backend = ex.runner.app[MANAGER_KEY]
    await ex.stop()
    await asyncio.sleep(down_s)
    app = create_app()
    app[MANAGER_KEY] = backend
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    return runner


# ---- (1) an exchange blip never ends a swarm's lead --------------------------------------------------------------------

@pytest.mark.slow
async def test_a_few_seconds_of_503_at_a_listen_reopening_never_ends_the_lead(tmp_path):
    """Its stream ends (a cut, or its 60 s listen timeout) and reopens into five seconds of 503s: two were enough to
    end the lead (Academy's one retry)."""
    ex = FlakyExchange()
    url = await ex.start()
    run = Run(tmp_path, url)
    try:
        cp = await run.up()
        h = await run.handle(url, cp)
        assert (await _call(h, "status"))["node"] == 0
        ex.down = 503
        ex.cut(cp)
        await asyncio.sleep(5.0)
        ex.down = None
        await asyncio.sleep(2.0)
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}) after {ex.refused} 503s: {run.tail()}"
        assert (await _call(h, "status"))["node"] == 0
    finally:
        await run.close()
        await ex.stop()


@pytest.mark.slow
async def test_an_outage_past_academys_own_retries_never_ends_the_lead_its_listen_reopens(tmp_path):
    """Past a request's own retries (lowered here to one, so a few seconds outlast them): the node opens the stream
    again (`AgentRun`'s `reopen`), with no count — an outage shorter than the dead-man time never ends a swarm."""
    ex = FlakyExchange()
    url = await ex.start()
    run = Run(tmp_path, url, lower={"RETRIES = 6 ": "RETRIES = 1 ", "REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    try:
        cp = await run.up()
        h = await run.handle(url, cp)
        assert (await _call(h, "status"))["node"] == 0
        ex.down = 503
        ex.cut(cp)
        await asyncio.sleep(8.0)
        ex.down = None
        await asyncio.sleep(2.0)
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}) after {ex.refused} 503s: {run.tail()}"
        assert (await _call(h, "status"))["node"] == 0
        assert ex.refused >= 6, ex.refused
        assert "could not be opened (ClientResponseError 503 /mailbox/listen); trying again" in run.text()
    finally:
        await run.close()
        await ex.stop()


@pytest.mark.slow
async def test_an_exchange_unreachable_a_while_never_ends_the_lead_and_it_answers_again(tmp_path):
    """The same at the TCP level: the exchange's port refuses connections for 8 s (a network blip, a restart), then
    the exchange is back with its mailboxes: the lead is up, and answers a call."""
    ex = CuttingExchange()
    url = await ex.start()
    port = int(url.rsplit(":", 1)[1])
    run = Run(tmp_path, url, lower={"RETRIES = 6 ": "RETRIES = 1 ", "REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    runner = None
    try:
        cp = await run.up()
        h = await run.handle(url, cp)
        assert (await _call(h, "status"))["node"] == 0
        runner = await _restart_keeping_mailboxes(ex, port, 8.0)
        await asyncio.sleep(2.0)
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}) after 8 s unreachable: {run.tail()}"
        h2 = await run.handle(url, cp)   # this end's own client lost its listener too (Academy's, unguarded here)
        assert (await _call(h2, "status", s=30))["node"] == 0
        assert "could not be opened (ConnectionRefusedError)" in run.text()
    finally:
        await run.close()
        if runner is not None:
            await runner.cleanup()


@pytest.mark.slow
async def test_a_lead_that_starts_during_an_exchange_outage_waits_it_out_past_its_registration_tries(tmp_path):
    """Its start: registration was one try (the steward's: REGISTER_TRIES), so a lead whose job started while the
    exchange was unreachable exited at once — its job ended, billed, the swarm's work never begun, after a queue wait.
    Now it registers as the steward does and, past those tries, goes on while the failure may pass, until its dead-man
    time from its start (D19). The exchange comes up only once the lead has said its fourth try failed (its waits between
    tries lowered to 0.5 s): a fixed four seconds held fewer tries than that on a busy computer."""
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()                                    # nothing listens there yet: connections refused
    url = f"http://127.0.0.1:{port}"
    run = Run(tmp_path, url, lower={"REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    runner = None
    try:
        await _until(lambda: "registration try 4 did not reach" in run.text() or run.proc.poll() is not None, s=60,
                     what="no fourth try")
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}) during the outage: {run.tail()}"
        from academy.exchange.cloud.app import create_app

        runner = web.AppRunner(create_app())
        await runner.setup()
        await web.TCPSite(runner, "127.0.0.1", port).start()
        await _until(lambda: run.record.exists() or run.proc.poll() is not None, s=30, what="neither up nor gone")
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}): {run.tail()}"
        assert run.text().count("did not reach the exchange (ConnectionRefusedError)") > 3, run.tail()
        assert "registration try 3 of 3 did not reach" in run.text(), run.tail()      # the floor's tries, counted
        assert "registration try 4 did not reach" in run.text(), run.tail()           # past them: the time left
    finally:
        await run.close()
        if runner is not None:
            await runner.cleanup()


async def test_a_lead_whose_exchange_stays_unreachable_gives_up_at_its_dead_man_time(tmp_path):
    """The bound: an exchange unreachable for the whole dead-man time (3 s here) ends the lead at about that time, as
    its dead-man switch would — never sooner, never much later."""
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    run = Run(tmp_path, f"http://127.0.0.1:{port}", dead_man_s=3, lower={"REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    try:
        t0 = time.monotonic()
        await _until(lambda: run.proc.poll() is not None, s=40, what="the lead never gave up")
        took = time.monotonic() - t0
        assert run.proc.returncode == 1 and "the swarm role stops: ConnectionRefusedError" in run.text(), run.tail()
        assert 2.0 <= took < 30, took   # it gives up a wait (REOPEN_S) early rather than try at the deadline
    finally:
        await run.close()


def _refusing_url() -> str:
    """An exchange URL where nothing listens: connections refused."""
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return f"http://127.0.0.1:{port}"


async def test_a_node_started_past_its_deadline_never_waits_out_an_outage(tmp_path):
    """Review round 1, C1: waiting out an outage is bounded by the swarm's deadline too, not the dead-man time alone. A
    node whose job starts past its deadline stops at once (`started_late`) — but registers first: with the exchange
    unreachable it held its node for the whole dead-man time (21.9 s of 20 here; up to 24 h live)."""
    run = Run(tmp_path, _refusing_url(), dead_man_s=20, deadline=time.time() - 60,
              lower={"REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    try:
        t0 = time.monotonic()
        await _until(lambda: run.proc.poll() is not None, s=60, what="the node never gave up")
        took = time.monotonic() - t0
        assert took < 10, f"a node past its deadline held its job {took:.1f} s waiting on the exchange: {run.tail()}"
    finally:
        await run.close()


async def test_a_node_whose_deadline_passes_during_a_start_up_outage_ends_near_its_deadline(tmp_path):
    """C1 too: the deadline 3 s away and the dead-man 25 s, it gave up at 26.3 s; it ends near its deadline."""
    run = Run(tmp_path, _refusing_url(), dead_man_s=25, deadline=time.time() + 3,
              lower={"REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    try:
        t0 = time.monotonic()
        await _until(lambda: run.proc.poll() is not None, s=60, what="the node never gave up")
        took = time.monotonic() - t0
        assert 1.5 < took < 12, f"its deadline was 3 s away; it held its job {took:.1f} s waiting on the exchange"
    finally:
        await run.close()


class StalledRegistration(CuttingExchange):
    """Takes a registration (POST /mailbox) and answers it only after `stall_s`: an exchange, or a proxy in front of
    it, that accepts and does not answer in time."""

    def __init__(self, stall_s: float) -> None:
        super().__init__()
        self.stall_s, self.posts = stall_s, 0

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def mw(request: web.Request, handler):
            if request.path == "/mailbox" and request.method == "POST":
                self.posts += 1
                await asyncio.sleep(self.stall_s)
                return web.Response(status=503, text="made-up refusal")
            return await handler(request)

        return [mw], []


@pytest.mark.slow
async def test_no_registration_try_starts_past_the_deadline_the_floor_of_tries_included(tmp_path):
    """Review round 2, C1-r2: the floor of REGISTER_TRIES ran every remaining try after the deadline (each up to
    REGISTER_S: 3 tries x 60 s live), the node holding its job meanwhile. Past `until` no new try starts; the one under
    way may finish first (bounded by REGISTER_S, lowered to 3 s here)."""
    ex = StalledRegistration(stall_s=8.0)
    url = await ex.start()
    run = Run(tmp_path, url, deadline=time.time() + 2, lower={"REGISTER_S = 60.0 ": "REGISTER_S = 3.0 "})
    try:
        t0 = time.monotonic()
        await _until(lambda: run.proc.poll() is not None, s=40, what="the node never gave up")
        took = time.monotonic() - t0
        assert took < 3.0 + 9.0, f"tries went on past the deadline: {took:.1f} s, {ex.posts} registrations"
        assert ex.posts == 1 and "registration try" not in run.text(), run.tail()
    finally:
        await run.close()
        await ex.stop()


class FastThenStall(CuttingExchange):
    """POST /mailbox: the first answered 503 at once, every later one held `stall_s` (then 503)."""

    def __init__(self, stall_s: float) -> None:
        super().__init__()
        self.stall_s, self.posts = stall_s, []

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def mw(request: web.Request, handler):
            if request.path == "/mailbox" and request.method == "POST":
                self.posts.append(time.time())
                if len(self.posts) > 1:
                    await asyncio.sleep(self.stall_s)
                return web.Response(status=503, text="made-up refusal")
            return await handler(request)

        return [mw], []


async def test_no_try_starts_at_the_deadline_a_wait_into_it_gives_up_instead(tmp_path):
    """Review round 3, C2-r3: the wait before the next try was cut to the time left, so that try started AT the
    deadline and ran its whole REGISTER_S (lowered to 5 s) past it. A node now gives up rather than wait into it. (Its
    wait is 20 s here, not 2, so that the deadline falls in it however long the node's process takes to start.)"""
    ex = FastThenStall(stall_s=30.0)
    url = await ex.start()
    deadline = time.time() + 15.0
    run = Run(tmp_path, url, deadline=deadline, lower={"REGISTER_S = 60.0 ": "REGISTER_S = 5.0 ",
                                                       "wait = min(2.0 * n, REOPEN_S)": "wait = 20.0"})
    try:
        await _until(lambda: run.proc.poll() is not None, s=40, what="the node never gave up")
        rel = [round(p - deadline, 2) for p in ex.posts]
        assert ex.posts and all(p < deadline for p in ex.posts), f"a try started at or past the deadline: {rel}"
        assert time.time() < deadline + 5.0 + 3.0   # at most the try under way before it (its REGISTER_S)
    finally:
        await run.close()
        await ex.stop()


class StartOutage(CuttingExchange):
    """Answers 503 to the Runtime's start (create_agent_client's one call: GET /mailbox/heartbeat) for `down_s` from
    the first one: an outage that begins just after the registration went through."""

    def __init__(self, down_s: float) -> None:
        super().__init__()
        self.down_s, self.first, self.refused = down_s, None, 0

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def mw(request: web.Request, handler):
            if request.path == "/mailbox/heartbeat" and request.method == "GET":
                self.first = self.first or time.monotonic()
                if time.monotonic() - self.first < self.down_s:
                    self.refused += 1
                    return web.Response(status=503, text="made-up refusal")
            return await handler(request)

        return [mw], []


@pytest.mark.slow
async def test_an_outage_beginning_at_the_runtimes_start_never_ends_the_lead(tmp_path):
    """Review round 1, C2: past the registration, the Runtime's start makes one exchange call (create_agent_client's
    heartbeat_status), outside both the registration's tries and the listen's reopening: two 503s there (Academy's
    retries lowered to one) ended the lead before it was ever up. Its start is tried again, as a registration is."""
    ex = StartOutage(down_s=6.0)
    url = await ex.start()
    run = Run(tmp_path, url, lower={"RETRIES = 6 ": "RETRIES = 1 ", "REOPEN_S = 10.0 ": "REOPEN_S = 0.5 "})
    try:
        await asyncio.sleep(8.0)
        assert run.proc.poll() is None, f"the lead EXITED after a 6 s outage at its Runtime's start: {run.tail()}"
        cp = await run.up()
        h = await run.handle(url, cp)
        assert (await _call(h, "status"))["node"] == 0
        assert ex.refused >= 2 and "its start did not reach the exchange (ClientResponseError 503" in run.text()
    finally:
        await run.close()
        await ex.stop()


# ---- (2) an unplanned end kills the node's commands -----------------------------------------------------------------

async def test_a_counterpart_whose_runtime_ends_unplanned_leaves_no_command_running(tmp_path):
    """A NON-lead (node 1) whose Runtime ends unplanned — here the exchange answers its listen with 404, the mailbox
    gone; a loop that raises ends it the same way — exited without its wind-down: the command it
    started ran on with no lease and no counterpart (its output to /dev/null, under both launchers). Now its end is the
    dead-man switch's, at once: its commands, and what they detached, killed."""
    ex = FlakyExchange()
    url = await ex.start()
    run = Run(tmp_path, url, node=1)
    pid = None
    try:
        cp = await run.up()
        h = await run.handle(url, cp)
        pidfile = tmp_path / "cmd.pid"
        got = await _call(h, "run", {"session": "s1", "request": "r1", "command": f"echo $$ > {pidfile}; exec sleep 300"})
        assert "ticket" in got, got
        await _until(lambda: pidfile.exists() and pidfile.read_text().strip(), s=10, what="no pid")
        pid = int(pidfile.read_text())
        ex.down = 404
        ex.cut(cp)
        await _until(lambda: run.proc.poll() is not None, s=30, what=f"the counterpart did not end: {run.tail()}")
        await _until(lambda: not _alive(pid), s=10,
                     what=f"the counterpart exited (rc {run.proc.returncode}); its command (pid {pid}) still runs")
    finally:
        if pid is not None and _alive(pid):
            os.kill(pid, signal.SIGKILL)
        await run.close()
        await ex.stop()


@pytest.mark.slow
async def test_its_own_end_while_the_exchange_is_down_still_ends_the_lead_promptly(tmp_path):
    """Its dead-man switch's end with the exchange down for good: its command killed, and the lead (the job) ends
    promptly. Before, the exchange going down ended the lead at once and left the command running (findings 1, 2);
    with Academy's retries now at RETRIES (6), the Runtime's shutdown — it closes the agent's mailbox on the exchange —
    would retry for a minute, and the lead's exit would wait on it (checked: without `exit_within`, not ended in 45 s).
    Once stopped, the lead ends within SHUTDOWN_S."""
    ex = CuttingExchange()
    url = await ex.start()
    run = Run(tmp_path, url, dead_man_s=10, lower={"GRACE_S = 120.0 ": "GRACE_S = 0.5 ",
                                                    "SHUTDOWN_S = 20.0 ": "SHUTDOWN_S = 3.0 "})
    pid = None
    try:
        cp = await run.up()
        h = await run.handle(url, cp)
        assert "lease_until" in await _call(h, "renew")
        pidfile = tmp_path / "cmd.pid"
        await _call(h, "run", {"session": "s1", "request": "r1", "command": f"echo $$ > {pidfile}; exec sleep 300"})
        await _until(lambda: pidfile.exists() and pidfile.read_text().strip(), s=10, what="no pid")
        pid = int(pidfile.read_text())
        await ex.stop()                              # down for good: connections refused
        t0 = time.monotonic()
        await _until(lambda: run.proc.poll() is not None, s=45, what=f"the lead did not end: {run.tail()}")
        assert time.monotonic() - t0 < 40
        assert not _alive(pid)
    finally:
        if pid is not None and _alive(pid):
            os.kill(pid, signal.SIGKILL)
        await run.close()


# ---- (4) a node reached over ssh starts its commands with the default dispositions ---------------------------------

async def test_a_counterpart_started_by_the_ssh_launch_line_starts_commands_with_hangups_at_their_defaults(tmp_path):
    """PBS's launcher (node_job.LAUNCHERS "ssh") runs `sh -c 'nohup <counterpart> … &'` on each other node: HUP, INT
    and QUIT ignored, and every command there started so. Run through that remote part (its log kept for the test): a
    command's own dispositions are the defaults, and the counterpart outlives a stray HUP."""
    ex = CuttingExchange()
    url = await ex.start()
    pidfile = tmp_path / "counterpart.pid"
    run = Run(tmp_path, url, node=1,
              launch=["sh", "-c", f'nohup "$@" >"$0" 2>&1 & echo $! > {pidfile}', str(tmp_path / "nohup.log")])
    cp_pid = None
    try:
        cp = await run.up()
        cp_pid = int(pidfile.read_text())
        h = await run.handle(url, cp)
        code = "import signal as s; print(*[s.getsignal(x) == s.SIG_IGN for x in (s.SIGHUP, s.SIGINT, s.SIGQUIT)])"
        got = await _call(h, "run", {"session": "s1", "request": "r1", "command": f'python3 -c "{code}"'})
        out = await _call(h, "poll", {"ticket": got["ticket"], "wait_s": 20}, s=40)
        assert out["state"] == "exited", out
        assert out["tail"].strip() == "False False False", f"ignored (HUP INT QUIT): {out['tail']}"
        os.kill(cp_pid, signal.SIGHUP)
        await asyncio.sleep(0.5)
        assert _alive(cp_pid) and (await _call(h, "status"))["node"] == 1
    finally:
        if cp_pid is not None and _alive(cp_pid):
            os.kill(cp_pid, signal.SIGKILL)
        await run.close()
        await ex.stop()


# ---- (5) the exchange refuses its credential, or the credential is rewritten (Stage 10b) ------------------------------

REFUSED = "the exchange refused its credential"


def _listens(ex: TapExchange, tok: str) -> int:
    """How many listen streams the exchange opened for `tok`."""
    return sum(p == "/mailbox/listen" and h == _hash(tok) and not refused for _t, p, h, refused in ex.seen)


async def _started(run: Run, call, command: str) -> tuple[str, int]:
    """`command` started on the node (its pid in a file it writes): its ticket and its pid."""
    pidfile = run.tmp_path / "cmd.pid"
    got = await call("run", {"session": "s1", "request": "r1", "command": f"echo $$ > {pidfile}; {command}"})
    assert "ticket" in got, got
    await _until(lambda: pidfile.exists() and pidfile.read_text().strip(), s=10, what="the command never started")
    return str(got["ticket"]), int(pidfile.read_text())


@pytest.mark.slow
async def test_a_refused_credential_never_ends_the_node_and_a_newer_one_brings_it_back_as_the_same_agent(tmp_path):
    """Its token refused with none newer in the file: the lead ended, its job and its command with it. Now the node
    stays up and its command runs on; once a rotation puts a newer one there, it answers as the SAME agent, with the
    command's ticket, its request and its samples' `seq` as they were."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-A"})
    url = await ex.start()
    reader = AcademyExchange(url, "reader")
    box = await reader.new_mailbox()
    run = Run(tmp_path, url, credential="tok-A", mailbox=box, cfg={"telemetry_s": 0.4},
              lower={"TELEMETRY_MIN_S = 30.0": "TELEMETRY_MIN_S = 0.2"})
    pid = None
    try:
        cp = await run.up()

        async def call(name: str, args: dict | None = None) -> dict:
            return await reader.call(cp, name, args or {}, timeout=20)

        ticket, pid = await _started(run, call, "echo first; exec sleep 300")
        before: list[dict] = []
        while not any(e["kind"] == "sample" for e in before):
            before += await _events(ex, reader, box)
        ex.allowed = {"reader"}                                                  # refused, and none newer
        ex.cut(cp)                                                               # its listen stream reopens: 403
        await _until(lambda: REFUSED in run.text() or run.proc.poll() is not None, s=60, what="never refused")
        await asyncio.sleep(2.5)
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}): {run.tail()}"
        assert _alive(pid)
        beside = run.home / ".hpc-bridge" / "counterpart" / "credential.for"     # so the next one written replaces it
        assert beside.read_text().strip() == "refused"
        before += await _events(ex, reader, box)
        run.rotate("tok-B")
        ex.allowed = {"reader", "tok-B"}
        await _until(lambda: f"agent {cp} goes on" in run.text(), s=30, what=f"it never went on: {run.tail()}")

        status = await call("status")
        assert (status["node"], status["sessions"], status["winding"]) == (0, {"s1": {"running": [ticket]}}, None)
        polled = await call("poll", {"ticket": ticket, "wait_s": 0})
        assert (polled["state"], polled["request"], polled["tail"].strip()) == ("running", "r1", "first"), polled
        again = await call("run", {"session": "s1", "request": "r1", "command": "exit 9"})   # asked again: the same
        assert again["ticket"] == ticket, again
        assert _alive(pid) and json.loads(run.record.read_text())["counterpart"] == cp
        after: list[dict] = []
        while not any(e["kind"] == "sample" for e in after):
            after += await _events(ex, reader, box)
        assert {e["agent"] for e in before + after if e["kind"] == "sample"} == {cp}
        assert (min(e["seq"] for e in after if e["kind"] == "sample")
                > max(e["seq"] for e in before if e["kind"] == "sample"))
    finally:
        if pid is not None and _alive(pid):
            os.kill(pid, signal.SIGKILL)
        await run.close()
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await ex.stop()


@pytest.mark.slow
async def test_a_refused_node_that_is_called_all_the_time_is_found_refused_all_the_same(tmp_path):
    """The exchange looks at a listen stream's credential when it is opened, and each message gives the stream a minute
    more: a node called every few seconds went on hearing each call and could answer none, never "refused", for as long
    as it was called. Now its stream has LISTEN_S more from the first refusal; a newer credential then brings it back."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-A"})
    url = await ex.start()
    reader = AcademyExchange(url, "reader")
    run = Run(tmp_path, url, credential="tok-A", lower={"LISTEN_S = 60.0": "LISTEN_S = 2.0"})
    calls: list[asyncio.Future] = []

    async def busy(cp: str) -> None:
        while True:
            calls.append(asyncio.ensure_future(reader.call(cp, "status", {}, timeout=30)))
            await asyncio.sleep(0.25)

    caller = None
    try:
        cp = await run.up()
        caller = asyncio.ensure_future(busy(cp))
        await asyncio.sleep(5)                                    # its credential good, it is heard on one stream
        opened = [p for _t, p, _h, _r in ex.seen if p == "/mailbox/listen"]
        assert REFUSED not in run.text() and sum(c.done() and c.exception() is None for c in calls) >= 15
        ex.allowed = {"reader"}                                   # refused, and none newer; its stream still open
        await _until(lambda: REFUSED in run.text() or run.proc.poll() is not None, s=8, what="never refused")
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}): {run.tail()}"
        assert len([p for _t, p, _h, r in ex.seen if p == "/mailbox/listen" and not r]) <= len(opened) + 1
        caller.cancel()
        run.rotate("tok-B")
        ex.allowed = {"reader", "tok-B"}
        await _until(lambda: _listens(ex, "tok-B"), s=30, what=f"it never listened again: {run.tail()}")
        assert f"agent {cp} goes on" in run.text()
        assert (await reader.call(cp, "status", {}, timeout=20))["node"] == 0
    finally:
        for c in [*calls, *([caller] if caller is not None else [])]:
            c.cancel()
        await asyncio.gather(*calls, return_exceptions=True)
        await run.close()
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await ex.stop()


@pytest.mark.slow
async def test_what_was_sent_to_a_refused_node_waits_in_its_mailbox_for_it(tmp_path):
    """The refused run leaves its mailbox open, so the same agent runs again in it: a call made meanwhile is answered
    once it is back. Here only its listen is refused, so a close would get through."""
    ex = FlakyExchange()
    url = await ex.start()
    run = Run(tmp_path, url, credential="tok-A")
    try:
        cp = await run.up()
        h = await run.handle(url, cp)
        assert (await _call(h, "status"))["node"] == 0
        ex.down = 403
        ex.cut(cp)
        await _until(lambda: REFUSED in run.text() or run.proc.poll() is not None, s=30, what="never refused")
        ex.down = None
        asked = asyncio.ensure_future(_call(h, "renew", s=40))
        await asyncio.sleep(2.5)
        assert run.proc.poll() is None and not asked.done(), run.tail()   # no newer credential: still waiting
        run.rotate("tok-B")
        assert "lease_until" in await asked, run.tail()
    finally:
        await run.close()
        await ex.stop()


@pytest.mark.slow
async def test_a_node_refused_as_it_registers_registers_once_a_newer_credential_is_in(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-B"})
    url = await ex.start()
    reader = AcademyExchange(url, "reader")
    run = Run(tmp_path, url, credential="tok-A")
    try:
        await _until(lambda: REFUSED in run.text() or run.proc.poll() is not None, s=60, what="never refused")
        await asyncio.sleep(2.5)
        assert run.proc.poll() is None, f"the lead EXITED (rc {run.proc.returncode}): {run.tail()}"
        assert not run.record.exists()                                           # not registered: nothing announced
        run.rotate("tok-B")
        cp = await run.up()
        assert (await reader.call(cp, "status", {}, timeout=20))["node"] == 0
    finally:
        await run.close()
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await ex.stop()


@pytest.mark.slow
@pytest.mark.parametrize("ends_by", ["dead-man switch", "deadline"])
async def test_a_refused_node_no_newer_credential_reaches_ends_on_time_its_command_stopped_once(tmp_path, ends_by):
    """It hears no renewal while it is refused, and its clock ticks on: its dead-man switch (or its deadline) ends it
    as it ends any node, a TERM, the grace, then the kill. One clock: one TERM."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-A"})
    url = await ex.start()
    reader = AcademyExchange(url, "reader")
    t0, ends_in = time.monotonic(), 10.0
    run = Run(tmp_path, url, credential="tok-A", lower={"GRACE_S = 120.0 ": "GRACE_S = 2.0 "},
              **({"dead_man_s": ends_in} if ends_by == "dead-man switch" else {"deadline": time.time() + ends_in}))
    pid = None
    try:
        cp = await run.up()
        terms = tmp_path / "terms"

        async def call(name: str, args: dict | None = None) -> dict:
            return await reader.call(cp, name, args or {}, timeout=20)

        _, pid = await _started(run, call, f"trap 'echo term >> {terms}' TERM; while :; do sleep 0.1; done")
        ex.allowed = {"reader"}
        ex.cut(cp)
        await _until(lambda: REFUSED in run.text() or run.proc.poll() is not None, s=8, what="never refused")
        assert run.proc.poll() is None and _alive(pid), run.tail()
        await _until(lambda: run.proc.poll() is not None, s=30, what=f"the refused node never ended: {run.tail()}")
        took = time.monotonic() - t0
        assert ends_in <= took < ends_in + 2.0 + 10.0, took
        assert run.proc.returncode == 0 and terms.read_text().split() == ["term"], run.tail()
        await _until(lambda: not _alive(pid), s=5, what="its command still runs")
    finally:
        if pid is not None and _alive(pid):
            os.kill(pid, signal.SIGKILL)
        await run.close()
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await ex.stop()


@pytest.mark.slow
async def test_a_node_refused_before_it_ever_registered_ends_at_its_dead_man_time_with_no_grace(tmp_path):
    """It has no command to give a grace: it never holds its node past its dead-man time for one."""
    ex = TapExchange(allowed=set())
    url = await ex.start()
    run = Run(tmp_path, url, credential="tok-A", dead_man_s=6)
    try:
        t0 = time.monotonic()
        await _until(lambda: run.proc.poll() is not None, s=40, what=f"the node never gave up: {run.tail()}")
        assert 5.0 <= time.monotonic() - t0 < 20 and run.proc.returncode == 0, run.tail()
        assert REFUSED in run.text()
    finally:
        await run.close()
        await ex.stop()


@pytest.mark.slow
async def test_a_credential_rewritten_under_a_running_node_is_used_with_no_new_run(tmp_path):
    """A rotation before the old token lapses: the node reads the file again within CRED_POLL_S, so the 403 that the
    old token then gets is answered with the new one (Academy's one retry), and the node never notices."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-A"})
    url = await ex.start()
    reader = AcademyExchange(url, "reader")
    run = Run(tmp_path, url, credential="tok-A")
    pid = None
    try:
        cp = await run.up()

        async def call(name: str, args: dict | None = None) -> dict:
            return await reader.call(cp, name, args or {}, timeout=20)

        ticket, pid = await _started(run, call, "exec sleep 300")
        run.rotate("tok-B")
        await asyncio.sleep(3.0)                                                 # looked at every 2 s
        ex.allowed = {"reader", "tok-B"}
        revoked = time.time()
        ex.cut(cp)
        status = await call("status")
        assert status["sessions"] == {"s1": {"running": [ticket]}}, status
        assert run.proc.poll() is None and REFUSED not in run.text(), run.tail()
        late = {(h, refused) for t, _, h, refused in ex.seen if t > revoked}
        assert {(_hash("tok-A"), True), (_hash("tok-B"), False)} <= late, late
        assert _alive(pid)
    finally:
        if pid is not None and _alive(pid):
            os.kill(pid, signal.SIGKILL)
        await run.close()
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await ex.stop()


async def test_academys_heartbeat_of_a_swarm_node_is_started_again_after_an_outage(tmp_path):
    """The steward's upkeep (hpc-bridge#343), the swarm role's too: Academy's heartbeat every 0.5 s and one retry here,
    so two failed POSTs end its task as a long outage would."""
    ex = TapExchange()
    url = await ex.start()
    run = Run(tmp_path, url, lower={"EXCHANGE_HB_S = 30.0": "EXCHANGE_HB_S = 0.5", "RETRIES = 6 ": "RETRIES = 1 "})
    try:
        cp = await run.up()
        await _until(lambda: ex.hb_ok.get(cp, 0) >= 1, what="no heartbeat of Academy's")
        ex.hb_cut[cp] = 2
        await _until(lambda: ex.hb_cut[cp] == 0, what="the heartbeat never failed")
        n = ex.hb_ok[cp]
        await _until(lambda: ex.hb_ok[cp] > n, s=15, what="Academy's heartbeat never came back")
        assert "started again (hpc-bridge#343)" in run.text() and run.proc.poll() is None
    finally:
        await run.close()
        await ex.stop()


async def test_on_the_hosted_exchange_a_node_with_no_credential_waits_for_one_and_never_logs_in(tmp_path):
    """The hosted exchange (its address, in this copy, is the local one's) with no usable credential in the home: the
    node made Academy start a Globus login, on a compute node, and ended. It waits for one, as a steward does."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-B"})
    url = await ex.start()
    reader = AcademyExchange(url, "reader")
    run = Run(tmp_path, url, lower={'DEFAULT_EXCHANGE_URL = "https://exchange.academy-agents.org/v1"':
                                    f"DEFAULT_EXCHANGE_URL = {url!r}"})
    try:
        await _until(lambda: "no usable credential at" in run.text() or run.proc.poll() is not None, s=60,
                     what="it said nothing")
        assert run.proc.poll() is None, run.tail()
        assert ex.seen == [], ex.seen                                            # nothing asked with no credential
        run.rotate("tok-B")
        cp = await run.up()
        assert (await reader.call(cp, "status", {}, timeout=20))["node"] == 0
    finally:
        await run.close()
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await ex.stop()


def test_the_nodes_clock_ticks_until_the_node_stops_and_a_tick_that_raises_ends_it(monkeypatch):
    """`keep_time` is the only thing that ticks a node: every second, whatever its agent is doing."""
    import types

    from hpc_bridge import counterpart

    ended: list[float] = []
    waits: list[float] = []
    monkeypatch.setattr(counterpart.time, "sleep", lambda s: None)
    monkeypatch.setattr(counterpart, "exit_within", ended.append)

    class Ticked:
        def __init__(self, raises: bool) -> None:
            self.ticks, self.stopped, self.raises, self.winding = 0, False, raises, None
            self.cancelled = types.SimpleNamespace(is_set=lambda: False, wait=waits.append)

        def tick(self) -> None:
            self.ticks += 1
            if self.raises:
                raise OSError("made-up")
            self.stopped = self.ticks == 3

        def stop_now(self) -> None:
            self.stopped = True

    ok, bad = Ticked(False), Ticked(True)
    counterpart.keep_time(ok)   # type: ignore[arg-type]
    counterpart.keep_time(bad)   # type: ignore[arg-type]
    assert (ok.ticks, bad.ticks, bad.stopped) == (3, 1, True) and waits == [1.0] * 3
    assert ended == [counterpart.SHUTDOWN_S] * 2   # and then the process never outlasts its node by more


@pytest.mark.parametrize("hung,idle", [(False, False), (True, False), (False, True)], ids=["slow", "hung", "idle"])
def test_the_process_ends_once_what_its_commands_detached_is_killed_or_the_bound_is_up(monkeypatch, tmp_path, hung,
                                                                                       idle):
    """The node reads as stopped before its clock's thread has found and killed what the commands detached, and its
    agent may be over by then: the process waits for that thread, SHUTDOWN_S at most. At an idle end that thread sets
    its job's cancel last (`cancel_if_left`), waited for as well."""
    import threading

    from hpc_bridge import counterpart

    killing, let_go, killed, cancels = threading.Event(), threading.Event(), [], []

    def scan_and_kill(_node, sig, session=None):
        killing.set()
        let_go.wait(30 if hung else 0.5)
        killed.append(sig)
        return 1

    async def agent(_cfg, node, *_args, **_kw):   # its agent sees the node stopped, and is over at once
        while not (node.stopped and killing.is_set()):
            await asyncio.sleep(0.01)

    monkeypatch.setattr(counterpart.Node, "_signal_marked", scan_and_kill)
    monkeypatch.setattr(counterpart, "_swarm_main", agent)
    monkeypatch.setattr(counterpart, "exit_within", lambda s: None)
    monkeypatch.setattr(counterpart, "cancel_if_left", lambda *job: cancels.append((*job, list(killed))))
    monkeypatch.setattr(counterpart, "SHUTDOWN_S", 0.3 if hung else 10.0)
    monkeypatch.setattr(counterpart, "catch_hangups", lambda: None)   # (this process's signals left alone)
    monkeypatch.setattr(counterpart, "read_config", dict)
    monkeypatch.setattr(counterpart, "credential_path", lambda: str(tmp_path / "credential"))
    before, t0 = set(threading.enumerate()), time.monotonic()
    try:
        counterpart.run_swarm(["--swarm", SWARM, "--job", "job-0123456789ab", "--node", "0", "--dir", str(tmp_path),
                               "--dead-man-s", "900", "--native", "1001.pbsserver",
                               *(["--deadline", str(time.time() + 900), "--lead", "--idle-s", "0.1"] if idle
                                 else ["--deadline", "1"])])
        assert killed == ([] if hung else [signal.SIGKILL])
        assert cancels == ([("pbs", "1001.pbsserver", [signal.SIGKILL])] if idle else [])
        assert time.monotonic() - t0 < 9
    finally:
        let_go.set()
        for t in set(threading.enumerate()) - before:
            t.join(5)


# ---- what the node's hold on the exchange outlives, in this process (over a stand-in for its exchange) ---------------

def _response_error(status: int):
    from hpc_bridge import counterpart

    return counterpart.ClientResponseError(status, "/mailbox/listen")


class StandIn:
    """An `Exchange` that asks nobody: `call` and `listen` raise each of `fails` in turn; then a call is answered, and a
    listen hands over one message (a ping) and stays open."""

    hung_up = False

    def __init__(self, fails: list[Exception]) -> None:
        self.fails, self.asked, self.heard = fails, 0, asyncio.Event()

    async def call(self, method: str, path: str, body: dict, **_kw) -> None:
        self.asked += 1
        if path == "/message":
            self.heard.set()
        elif self.fails:
            raise self.fails.pop(0)

    async def listen(self, box: str, take) -> float:
        self.asked += 1
        if self.fails:
            raise self.fails.pop(0)
        me, you = json.loads(box), {"uid": str(uuid.uuid4()), "name": None, "role": "user"}
        take(json.dumps({"header": {"src": you, "dest": me, "tag": "t1", "label": None, "kind": "request",
                                    "protocol_version": "1.1", "academy_version": "1.0.0"},
                         "body": {"kind": "ping-request"}}))
        await asyncio.Event().wait()
        return 0.0


@pytest.fixture
def held(monkeypatch):
    """An agent's run over a `StandIn` that fails with each of `fails` in turn, its waits lowered."""
    from hpc_bridge import counterpart

    for name, s in (("RETRIES", 0), ("REOPEN_S", 0.01), ("CRED_POLL_S", 0.01), ("EXCHANGE_HB_S", 0.01)):
        monkeypatch.setattr(counterpart, name, s)

    def run(fails: list[Exception], reopen: bool = True) -> counterpart.AgentRun:
        return counterpart.AgentRun(StandIn(fails), counterpart.Agent(), str(uuid.uuid4()), "a",   # type: ignore[arg-type]
                                    reopen=reopen)
    return run


async def test_only_a_closed_mailbox_ends_the_heartbeat(held):
    async def goes_on(exc: Exception) -> bool:
        run = held([exc])
        beat = asyncio.ensure_future(run._heartbeat())
        try:
            await _until(lambda: beat.done() or run.ex.asked > 2, s=10, what="the heartbeat hung")
            if beat.done():
                beat.result()   # raises what ended it
            return not beat.done()
        finally:
            beat.cancel()

    assert await goes_on(_response_error(503)) and await goes_on(OSError("made-up"))
    assert not await goes_on(_response_error(419))                               # its mailbox closed: a clean end
    assert await goes_on(_response_error(403)) and await goes_on(_response_error(401))   # the listening's to say


async def _heard(run) -> None:
    """`run` listens until the message is there (and answered), or its listening ended: raised, or closed."""
    listening = asyncio.ensure_future(run._listen())
    heard = asyncio.ensure_future(run.ex.heard.wait())
    try:
        done, _ = await asyncio.wait({listening, heard}, timeout=5, return_when=asyncio.FIRST_COMPLETED)
        assert done, "it hung"
        if listening in done:
            listening.result()
    finally:
        listening.cancel()
        heard.cancel()


async def test_the_swarm_roles_guard_opens_again_a_listen_whose_opening_failed_for_a_reason_that_may_pass(held):
    from http.client import BadStatusLine, RemoteDisconnected

    fails = [TimeoutError("made-up"), _response_error(503), _response_error(429), ConnectionRefusedError(111, "refused"),
             ConnectionResetError(), RemoteDisconnected("made-up"), BadStatusLine("made-up"), socket.gaierror(-3, "x")]
    n = len(fails)
    run = held(fails)
    await _heard(run)
    assert run.ex.heard.is_set() and not fails and run.ex.asked == n + 2         # the message's listen, and its answer


async def test_the_guard_never_reopens_a_refused_credential_or_a_gone_mailbox(held):
    from hpc_bridge import counterpart

    for status in (403, 401, 404, 400):
        run = held([_response_error(status)])
        with pytest.raises(counterpart.ClientResponseError, match=str(status)):
            await _heard(run)
        assert run.ex.asked == 1


def test_a_refused_certificate_never_passes_a_dropped_connection_may():
    """Review round 1, P1: a failure no wait can fix is not waited out for the dead-man time on every node — a
    certificate the node refuses (a proxy's, a wrong name) is refused again. A refused or reset connection may pass."""
    import ssl

    from hpc_bridge import counterpart

    assert not counterpart.transient(ssl.SSLCertVerificationError(1, "made-up: unable to verify"))
    assert not counterpart.transient(_response_error(403)) and not counterpart.transient(_response_error(404))
    assert not counterpart.transient(_response_error(419)) and not counterpart.transient(ValueError("made-up"))
    assert not counterpart.transient(counterpart.ProxyError(407)) and counterpart.transient(counterpart.ProxyError(503))
    assert counterpart.transient(ConnectionRefusedError(111, "refused"))
    assert counterpart.transient(ConnectionResetError()) and counterpart.transient(_response_error(502))


async def test_without_reopen_an_opening_failure_is_let_through(held, monkeypatch):
    """A guard (green before too): the steward's listening keeps a request's retries alone, and hpc-bridge's own client
    Academy's."""
    import types

    import aiohttp
    from academy.exchange.cloud.client import HttpExchangeTransport

    from hpc_bridge import counterpart, exchange

    with pytest.raises(counterpart.ClientResponseError):
        await _heard(held([_response_error(503)], reopen=False))

    async def stand_in(self, timeout=None):
        raise aiohttp.ClientResponseError(None, (), status=503)   # type: ignore[arg-type]
        yield                                                     # (an async generator)

    monkeypatch.setattr(HttpExchangeTransport, "listen", stand_in)
    exchange.guard_listen()
    me = types.SimpleNamespace(mailbox_id="m", _retry_time_ms=10)
    with pytest.raises(aiohttp.ClientResponseError):
        await asyncio.wait_for(HttpExchangeTransport.listen(me).__anext__(), 5)   # type: ignore[arg-type]


# ---- (6) the node's own client of the exchange: its proxy, its CA certificates, its end, its refusals ----------------
# Against a server of raw sockets (`Wire`), so that what goes over the wire is seen as it is, TLS included.

EXCHANGE_HOST = "exchange.example.org"   # what the certificate names: only a proxy finds the way there


class Wire:
    """An exchange's HTTP API on 127.0.0.1, by raw sockets (over TLS with `tls`, a server's context). `asked`: each
    request (method, target as asked, headers, body), answered with the next status of `answers[method, path]` (its last
    one stays; 200 with none). A listen stream stays open until it is closed here; `say` puts messages in the open ones."""

    def __init__(self, tls=None) -> None:
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port, self.tls = self.sock.getsockname()[1], tls
        self.url = f"http{'s' if tls else ''}://127.0.0.1:{self.port}/v1"
        self.asked: list[tuple[str, str, dict[str, str], dict]] = []
        self.answers: dict[tuple[str, str], list[int]] = {}
        self.streams: list[socket.socket] = []
        self.connections = 0
        self.revoked: set[str] = set()   # a request that sends one of these is refused; an open stream stays open
        self.hangs_up = False   # each connection closed after one answer, without a word
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        from http.client import parse_headers

        try:
            if self.tls is not None:
                conn = self.tls.wrap_socket(conn, server_side=True)
            f = conn.makefile("rb")
            while line := f.readline().decode():
                method, target, _ = line.split(" ", 2)
                headers = dict(parse_headers(f).items())
                body = json.loads(f.read(int(headers.get("Content-Length", 0))) or b"null")
                path = "/v1" + target.partition("/v1")[2]
                left = self.answers.get((method, path.removeprefix("/v1")), [200])
                status = left.pop(0) if len(left) > 1 else left[0]
                if headers.get("Authorization", "").removeprefix("Bearer ") in self.revoked:
                    status = 403
                self.asked.append((method, target, headers, body))
                if status == 200 and path == "/v1/mailbox/listen":
                    conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
                    self.streams.append(conn)
                    return
                last = self.hangs_up   # (read before it answers: the answer lets the test go on, and set it)
                conn.sendall(f"HTTP/1.1 {status} x\r\nContent-Length: 2\r\n\r\n{{}}".encode())
                if last:
                    f.close()
                    conn.close()
                    return
        except (OSError, ValueError):
            conn.close()

    def say(self, *messages: str) -> None:
        """Each message an event of its own, all of them (and a ping first) in one write: over TLS, in one record."""
        chunks = [b": ping\r\n\r\n", *(f"data: {m}\r\n\r\n".encode() for m in messages)]
        for s in self.streams:
            with contextlib.suppress(OSError):
                s.sendall(b"".join(b"%x\r\n%s\r\n" % (len(c), c) for c in chunks))

    def count(self, method: str, path: str) -> int:
        return sum(1 for m, t, _h, _b in list(self.asked) if m == method and t.endswith("/v1" + path))

    def sent(self, method: str, path: str) -> list[str | None]:
        """The credential each such request carried, in order."""
        return [h.get("Authorization") for m, t, h, _b in list(self.asked) if m == method and t.endswith("/v1" + path)]

    def answered(self) -> list[dict]:
        """The messages put in a mailbox: each one's body, its header in it."""
        got = [json.loads(b["message"]) for m, t, _h, b in list(self.asked) if m == "PUT" and t.endswith("/message")]
        return [{**m["body"], "header": m["header"]} for m in got]

    def close(self) -> None:
        self.sock.close()
        for s in self.streams:
            s.close()


class Proxy:
    """An HTTP proxy on 127.0.0.1 that opens every CONNECT's way to the port `to`, whatever it names (or answers it
    `refuses`). `asked`: each request line and its Proxy-Authorization."""

    def __init__(self, to: int, refuses: int | None = None) -> None:
        self.to, self.refuses = to, refuses
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.at = f"127.0.0.1:{self.sock.getsockname()[1]}"
        self.asked: list[tuple[str, str | None]] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        head = b""
        while not head.endswith(b"\r\n\r\n"):
            head += conn.recv(1)
        lines = head.decode().split("\r\n")
        said = [ln.partition(": ")[2] for ln in lines if ln.lower().startswith("proxy-authorization:")]
        self.asked.append((lines[0], said[0] if said else None))
        if self.refuses is not None:
            conn.sendall(f"HTTP/1.1 {self.refuses} x\r\nContent-Length: 0\r\n\r\n".encode())
            conn.close()
            return
        far = socket.create_connection(("127.0.0.1", self.to))
        conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")

        def pipe(a: socket.socket, b: socket.socket) -> None:
            with contextlib.suppress(OSError):
                while got := a.recv(65536):
                    b.sendall(got)
            for s in (a, b):
                with contextlib.suppress(OSError):
                    s.shutdown(socket.SHUT_RDWR)

        threading.Thread(target=pipe, args=(far, conn), daemon=True).start()
        pipe(conn, far)


@pytest.fixture(scope="module")
def certificate(tmp_path_factory) -> tuple[Path, Path]:
    """A certificate for EXCHANGE_HOST and 127.0.0.1 that signed itself, and its key: two files."""
    import datetime
    import ipaddress

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "a made-up CA")])
    now = datetime.datetime.now(datetime.UTC)
    usage = dict.fromkeys(("content_commitment", "key_encipherment", "data_encipherment", "key_agreement", "crl_sign",
                           "encipher_only", "decipher_only"), False)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(x509.KeyUsage(digital_signature=True, key_cert_sign=True, **usage), critical=True)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(EXCHANGE_HOST), x509.IPAddress(
                ipaddress.ip_address("127.0.0.1"))]), critical=False)
            .sign(key, hashes.SHA256()))
    d = tmp_path_factory.mktemp("ca")
    (d / "ca.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (d / "key.pem").write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                  serialization.NoEncryption()))
    return d / "ca.pem", d / "key.pem"


@pytest.fixture
def tls(certificate, monkeypatch):
    """A server's TLS context, on a node whose Python knows of no CA certificates (`uv`'s on RHEL and Rocky) and whose
    system keeps its own, the server's among them, in RHEL's place. No proxy in the environment."""
    import ssl

    from hpc_bridge import counterpart

    ca, key = certificate
    monkeypatch.setenv("SSL_CERT_FILE", str(ca.parent / "none.pem"))
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)
    monkeypatch.setattr(counterpart, "CA_BUNDLES", (str(ca.parent / "not-this-system's.crt"), str(ca)))
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(ca, key)
    return ctx


@pytest.fixture(autouse=True)
def no_proxy_here(monkeypatch):
    for name in ("http_proxy", "https_proxy", "no_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def _client(tmp_path: Path, url: str, tok: str = "tok-A", proxy: str | None = None):
    """The node's client of `url`, over a credential file that holds `tok`."""
    from hpc_bridge import counterpart

    _put_credential(tmp_path, tok)
    return counterpart.connect({"exchange": url, "proxy": proxy},
                               counterpart.CredentialWatch(str(tmp_path / "credential"), {}))


def _put_credential(tmp_path: Path, tok: str) -> None:
    new = tmp_path / "credential.new"
    new.touch(0o600)
    new.write_text(tok + "\n")
    new.replace(tmp_path / "credential")


def _agent_run(ex, calls: list | None = None, *, uid: str | None = None, reopen: bool = True, does=None):
    """A run of an agent whose `call` notes what it was asked in `calls`, waits for `does`, and answers it."""
    from hpc_bridge import counterpart

    class Echo(counterpart.Agent):
        async def call(self, name, args):
            if calls is not None:
                calls.append((name, args))
            if does is not None:
                await does()
            return {"name": name, "args": args}

    return counterpart.AgentRun(ex, Echo(), uid or str(uuid.uuid4()), "a", reopen=reopen)


def _run_on(ex, runs: list, *, uid: str = "", **more) -> asyncio.Future[str]:
    """One agent run again after each refusal, as every role's is (`run_through_refusals`): each run of it in `runs`."""
    from hpc_bridge import counterpart

    uid = uid or str(uuid.uuid4())

    async def run() -> str:
        runs.append(_agent_run(ex, uid=uid, **more))
        try:
            await runs[-1].complete()
        except counterpart.ClientResponseError as exc:
            assert counterpart.refused(exc)
            return "refused"
        return "over"

    async def newer(rejected: str | None) -> bool:
        return await counterpart.newer_credential(ex.watch, rejected, lambda: True)

    return asyncio.ensure_future(counterpart.run_through_refusals(ex, run, newer, lambda: uid))


def _message(run, body: dict, tag: str = "t1", kind: str = "request", version: str = "1.1") -> str:
    """A message to `run`'s agent from a user, as the exchange hands it over."""
    you = {"uid": "00000000-0000-4000-8000-000000000001", "name": None, "role": "user"}
    return json.dumps({"header": {"src": you, "dest": run.id, "tag": tag, "label": None, "kind": kind,
                                  "protocol_version": version, "academy_version": "1.0.0"}, "body": body})


def _action(name: str, args: dict, **other) -> dict:
    return {"kind": "action-request", "action": "call", "serialization": "json", "result_serialization": None,
            "exception_serialization": None, "pargs": json.dumps([name, args]), "kargs": "{}", **other}


async def test_an_agent_reaches_the_exchange_through_its_facilitys_proxy(tmp_path, tls):
    """The whole of its life by CONNECT: registered, listened to (a GET with a JSON body), called, answered, closed. The
    proxy is told who asks and where to, never the credential; the certificate is checked against the system's own CA
    file; and nothing of it is in this process's environment (a command inherits that)."""
    from hpc_bridge import counterpart

    wire = Wire(tls)
    proxy = Proxy(wire.port)
    env, calls = dict(os.environ), []
    ex = _client(tmp_path, f"https://{EXCHANGE_HOST}/v1", proxy=f"http://some%40one:p%3Aw@{proxy.at}")
    try:
        uid = await counterpart.register(ex, counterpart.Agent, "a")
        run = _agent_run(ex, calls, uid=uid)
        over = asyncio.ensure_future(run.complete())
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        wire.say(_message(run, _action("status", {"é": 1})))
        await _until(lambda: wire.answered() or over.done(), what="it never answered")
        run.agent.agent_shutdown()
        await asyncio.wait_for(over, 10)
        assert calls == [("status", {"é": 1})]
        (answer,) = wire.answered()
        assert (answer["kind"], answer["header"]["tag"], answer["header"]["dest"]["role"]) == ("action-response", "t1",
                                                                                              "user")
        assert json.loads(answer["result"][1]) == {"name": "status", "args": {"é": 1}}
        assert {m for m, *_ in wire.asked} == {"POST", "GET", "PUT", "DELETE"} and wire.count("DELETE", "/mailbox") == 1
        (listen,) = [(h, b) for m, t, h, b in wire.asked if t == "/v1/mailbox/listen" and m == "GET"]
        assert json.loads(listen[1]["mailbox"]) == run.id and 0 < listen[1]["timeout"] <= 60
        assert all(h["Host"] == EXCHANGE_HOST and h["Authorization"] == "Bearer tok-A" and h["academy_version"] == "1.0.0"
                   and "Proxy-Authorization" not in h for _m, _t, h, _b in wire.asked)
        assert proxy.asked and len(proxy.asked) == wire.connections                # no way there but the proxy's
        user = "Basic " + base64.b64encode(b"some@one:p:w").decode()
        assert {(ln.rsplit(" ", 1)[0], who) for ln, who in proxy.asked} == {(f"CONNECT {EXCHANGE_HOST}:443", user)}
        assert dict(os.environ) == env
    finally:
        wire.close()


async def test_a_plain_exchange_behind_a_proxy_is_asked_by_its_whole_url(tmp_path, monkeypatch):
    wire = Wire()   # the proxy itself, here: it is sent the request, to send on
    monkeypatch.setenv("http_proxy", f"http://u:p@127.0.0.1:{wire.port}")
    ex = _client(tmp_path, f"http://{EXCHANGE_HOST}:8080/v1")
    run = _agent_run(ex)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        run.agent.agent_shutdown()
        await asyncio.wait_for(over, 10)
        assert {t.rpartition("/v1/")[0] for _m, t, _h, _b in wire.asked} == {f"http://{EXCHANGE_HOST}:8080"}
        assert all(h["Host"] == f"{EXCHANGE_HOST}:8080" and h["Proxy-Authorization"].startswith("Basic ")
                   for _m, _t, h, _b in wire.asked)
    finally:
        wire.close()


async def test_a_proxys_own_refusal_says_nothing_of_the_credential(tmp_path):
    """Its 403 or 407 is not the exchange's: no newer credential would help, so none is waited for."""
    from hpc_bridge import counterpart

    for status, passes in ((407, False), (403, False), (503, True)):
        ex = _client(tmp_path, f"https://{EXCHANGE_HOST}/v1", proxy=f"http://{Proxy(0, refuses=status).at}")
        with pytest.raises(counterpart.ProxyError) as got:
            await ex.call("POST", "/mailbox", {}, retries=0)
        assert counterpart.why(got.value) == f"ProxyError {status}"
        assert counterpart.transient(got.value) is passes and not counterpart.refused(got.value)


@pytest.mark.parametrize("env,own,url,way", [
    ({}, None, "https://x.example", None),
    ({}, "http://own.example:3128", "https://x.example", "own.example"),
    ({}, "http://own.example:3128", "http://x.example", None),                       # counterpart.json's is for https
    ({"HTTPS_PROXY": "env.example:8080"}, "http://own.example:3128", "https://x.example", "env.example"),
    ({"http_proxy": "http://env.example"}, None, "https://x.example", None),
    ({"https_proxy": "http://env.example", "no_proxy": "x.example"}, None, "https://x.example", None),
    ({"no_proxy": ".example"}, "http://own.example:3128", "https://x.example", None),
])
def test_the_way_out_is_the_environments_proxy_then_the_facilitys(monkeypatch, env, own, url, way):
    from urllib.parse import urlsplit

    from hpc_bridge import counterpart

    for k, v in env.items():
        monkeypatch.setenv(k, v)
    found = counterpart.proxy_of(urlsplit(url), own)
    assert (found.hostname if found is not None else None) == way


@pytest.mark.parametrize("secure", [False, True], ids=["plain", "tls"])
async def test_a_listen_that_waits_ends_the_moment_it_is_told_to(tmp_path, tls, monkeypatch, secure):
    """A cancel, a requeue or an end never waits for the stream's next byte (15 s on the hosted exchange) nor for its
    read bound (60 s): the thread that reads is woken through its pipe, closes its connection itself, and is gone, in
    under a millisecond. (The best of ten is held to that, the worst to a second: this machine runs other tests too.)"""
    from hpc_bridge import counterpart

    wire = Wire(tls if secure else None)
    ex = _client(tmp_path, wire.url)
    real, ended = counterpart.Exchange.stream, []

    def stream(self, box, wake, take):
        try:
            return real(self, box, wake, take)
        except counterpart.Stopped:
            ended.append(time.perf_counter())
            raise

    monkeypatch.setattr(counterpart.Exchange, "stream", stream)
    took = []
    try:
        for n in range(1, 11):
            task = asyncio.ensure_future(ex.listen(json.dumps(counterpart.entity("u", "a")), lambda text: None))
            await _until(lambda n=n: len(wire.streams) == n, what="it never listened")
            await asyncio.sleep(0.02)   # blocked in its read
            t0 = time.perf_counter()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await _until(lambda n=n: len(ended) == n, what="its thread reads on")
            took.append(ended[-1] - t0)
        assert min(took) < 0.001 and max(took) < 1.0, took
        await _until(lambda: not [t for t in threading.enumerate() if t.name == "exchange"], what="a thread is left")
        for s in wire.streams:   # the connection was closed by its reader: its end is read here
            s.settimeout(5)
            assert s.recv(1) == b""
    finally:
        wire.close()


async def test_a_listen_told_to_stop_while_it_connects_never_asks_for_a_message(tmp_path, monkeypatch):
    """What it would have been given would be lost: nobody listens any more."""
    from hpc_bridge import counterpart

    wire, going, let = Wire(), threading.Event(), threading.Event()
    ex = _client(tmp_path, wire.url)
    real = counterpart.Exchange._connect

    def slow(self, timeout):
        going.set()
        let.wait(20)
        return real(self, timeout)

    monkeypatch.setattr(counterpart.Exchange, "_connect", slow)
    try:
        task = asyncio.ensure_future(ex.listen("{}", lambda text: None))
        await _until(going.is_set)
        t0 = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert time.monotonic() - t0 < 5   # never held by the thread
        let.set()
        await _until(lambda: not [t for t in threading.enumerate() if t.name == "exchange"], what="a thread is left")
        assert wire.asked == []
    finally:
        let.set()
        wire.close()


@pytest.mark.parametrize("secure", [False, True], ids=["plain", "tls"])
async def test_messages_that_come_together_are_all_heard_at_once(tmp_path, tls, secure):
    """TLS hands them over in one record: read to the first one's end, the socket shows nothing more, though it holds
    the rest (`SSLSocket.pending`). Waiting for the socket then, they would lie there until the next ping."""
    wire = Wire(tls if secure else None)
    calls: list = []
    run = _agent_run(_client(tmp_path, wire.url), calls)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        big = "x" * 40000   # more than one record, and than one read
        wire.say(*(_message(run, _action("n", {"i": i, "s": big if i == 3 else ""}), tag=f"t{i}") for i in range(6)))
        await _until(lambda: len(calls) == 6, s=10, what=f"{len(calls)} of 6 heard")
        assert [c[1]["i"] for c in calls] == list(range(6)) and len(calls[3][1]["s"]) == 40000
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


@pytest.mark.parametrize("secure", [False, True], ids=["plain", "tls"])
async def test_a_stream_that_falls_silent_is_given_up_and_listened_to_again(tmp_path, tls, monkeypatch, caplog, secure):
    """A half-open stream: open, and nothing more on it, no error. After SOCK_READ_S (0.3 s here) it is another one."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "SOCK_READ_S", 0.3)
    wire = Wire(tls if secure else None)
    calls: list = []
    run = _agent_run(_client(tmp_path, wire.url), calls, reopen=False)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: len(wire.streams) >= 2 or over.done(), what="it never listened again")
        assert not over.done() and wire.streams[0].recv(1) == b""   # the silent one, closed
        assert "stalled (TimeoutError): listening again" in caplog.text
        monkeypatch.setattr(counterpart, "SOCK_READ_S", 60.0)
        end = time.monotonic() + 20
        while not calls:   # said again: the stream open now may have begun under the old bound, and be given up too
            assert time.monotonic() < end, "nothing heard on the new stream"
            with contextlib.suppress(OSError):
                wire.say(_message(run, _action("status", {})))
            await asyncio.sleep(0.2)
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


def test_a_python_that_knows_of_no_ca_certificates_uses_the_systems(tls, certificate, monkeypatch, tmp_path):
    """`uv`'s standalone Python looks where Debian keeps them, whatever it runs on. On RHEL and Rocky that directory is
    there, and holds none it can use. A Python that has a file of its own, or a user's word on it, is left alone."""
    import ssl
    import types

    from hpc_bridge import counterpart

    ca = certificate[0]

    def loaded() -> int:
        return counterpart.tls_context().cert_store_stats()["x509_ca"]

    def python_knows(cafile: str | None, capath: str | None) -> None:
        monkeypatch.setattr(ssl, "get_default_verify_paths", lambda: types.SimpleNamespace(
            cafile=cafile, capath=capath, openssl_capath_env="SSL_CERT_DIR"))

    assert ssl.get_default_verify_paths().cafile is None
    monkeypatch.setattr(ssl.SSLContext, "load_default_certs", lambda self, purpose=None: None)   # (this machine's own)
    assert loaded() == 1
    python_knows(None, str(tmp_path))                       # RHEL's /etc/ssl/certs: there, with nothing it can use
    assert loaded() == 1
    monkeypatch.setenv("SSL_CERT_DIR", str(tmp_path))       # the user's own word
    assert loaded() == 0
    monkeypatch.delenv("SSL_CERT_DIR")
    python_knows(str(ca), None)
    assert loaded() == 0                                    # its own file, and nothing beside it
    python_knows(None, None)
    monkeypatch.setattr(counterpart, "CA_BUNDLES", (str(tmp_path / "none"),))
    assert loaded() == 0                                    # none anywhere: no error here; the certificate is refused


async def test_a_certificate_no_ca_vouches_for_is_refused_and_no_credential_goes(tmp_path, tls, monkeypatch):
    import ssl

    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "CA_BUNDLES", ())
    wire = Wire(tls)
    try:
        with pytest.raises(ssl.SSLCertVerificationError):
            await _client(tmp_path, wire.url).call("POST", "/mailbox", {})   # at once: no wait would help
        assert wire.asked == []
    finally:
        wire.close()


@pytest.mark.parametrize("where", [("GET", "/mailbox/listen"), ("POST", "/mailbox/heartbeat"),
                                   ("GET", "/mailbox/heartbeat")], ids=["listen", "heartbeat", "start"])
async def test_a_mailbox_closed_on_the_exchange_is_a_clean_end_of_its_listening(tmp_path, monkeypatch, where):
    """A 419: asked no more, never taken for a refused credential, never closed again. The agent's own loops run on: what
    a steward has left to say (its job's exit) goes to another's mailbox."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.02)
    wire = Wire()
    wire.answers[where] = [419]
    run = _agent_run(_client(tmp_path, wire.url))
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: run.closed or over.done(), what="it never heard")
        await asyncio.sleep(0.3)
        listens, beats = wire.count("GET", "/mailbox/listen"), wire.count("POST", "/mailbox/heartbeat")
        await asyncio.sleep(0.2)
        assert wire.count(*where) == 1 and wire.count("GET", "/mailbox/listen") == listens
        if where[0] == "GET" and where[1] == "/mailbox/heartbeat":
            assert (listens, beats) == (0, 0)
        assert not over.done() and run.uid not in counterpart._REFUSED
        await run.tell(str(uuid.uuid4()), {"kind": "exit"}, 5.0)
        assert [m["action"] for m in wire.answered()] == ["event"]
        run.agent.agent_shutdown()
        await asyncio.wait_for(over, 10)
        assert wire.count("DELETE", "/mailbox") == 0
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_a_message_to_a_closed_mailbox_is_dropped_and_the_agent_goes_on(tmp_path):
    """Its caller went (hpc-bridge restarted, its mailbox closed): that answer goes nowhere, and the next call's does."""
    from hpc_bridge import counterpart

    wire = Wire()
    wire.answers["PUT", "/message"] = [419, 419, 200]
    run = _agent_run(_client(tmp_path, wire.url))
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        wire.say(_message(run, _action("a", {}), tag="t1"))
        await _until(lambda: wire.count("PUT", "/message") == 1, what="no answer went")
        assert not await counterpart.push_event(run.agent, str(uuid.uuid4()), {"kind": "sample"})
        wire.say(_message(run, _action("b", {}), tag="t3"))
        await _until(lambda: wire.count("PUT", "/message") == 3, what="no answer went")
        assert not over.done() and not run.closed and wire.count("GET", "/mailbox/listen") == 1
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("where", [("GET", "/mailbox/heartbeat"), ("GET", "/mailbox/listen"),
                                   ("POST", "/mailbox/heartbeat")], ids=["start", "listen", "heartbeat"])
async def test_a_refusal_with_a_newer_credential_in_place_is_asked_again_with_it_and_the_run_goes_on(
        tmp_path, monkeypatch, status, where):
    """A7: a rotation landed since the watch last looked. The request that was refused is asked once more with it, and
    nothing is torn down: one run, one registration, its stream as it was."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    wire = Wire()
    ex = _client(tmp_path, wire.url)
    _put_credential(tmp_path, "tok-BB")   # after the watch read the first one, and before it looks again
    wire.answers[where] = [status, 200]
    run = _agent_run(ex)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: (wire.streams and wire.count(*where) >= 2) or over.done(), what="it never went on")
        await asyncio.sleep(0.2)
        assert not over.done() and wire.sent(*where)[:2] == ["Bearer tok-A", "Bearer tok-BB"]
        assert ex.auth == "Bearer tok-BB" and run.uid not in counterpart._REFUSED     # and all it sends from now on
        assert wire.count("GET", "/mailbox/listen") == (2 if where[1] == "/mailbox/listen" else 1)
        assert wire.count("DELETE", "/mailbox") == 0
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_a_heartbeat_refused_leaves_the_open_stream_to_bring_what_is_sent_meanwhile(tmp_path, monkeypatch):
    """The exchange's end of a stream closed here goes on taking messages for up to a minute, and loses them. So a
    refusal said by the heartbeat closes none: the stream's own next opening, soon after, ends the run as refused."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    wire, calls = Wire(), []
    beat = ("POST", "/mailbox/heartbeat")
    wire.answers[beat] = [200, 403]
    run = _agent_run(_client(tmp_path, wire.url), calls)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.count(*beat) >= 4 or over.done(), what="the heartbeat stopped")
        assert not over.done() and run.uid not in counterpart._REFUSED
        wire.say(_message(run, _action("while-refused", {})))
        await _until(lambda: calls or over.done(), what="it was not heard")
        assert calls == [("while-refused", {})] and wire.count("GET", "/mailbox/listen") == 1
        wire.answers["GET", "/mailbox/listen"] = [403]
        wire.streams[0].sendall(b"0\r\n\r\n")                 # the exchange ends the stream, as it does each minute
        with pytest.raises(counterpart.ClientResponseError):
            await asyncio.wait_for(over, 10)
        assert run.uid in counterpart._REFUSED and wire.count("DELETE", "/mailbox") == 0
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_a_refused_agent_whose_stream_stays_open_is_given_a_while_then_its_run_ends(tmp_path, monkeypatch, caplog):
    """Its stream brings one message after another, so the exchange never ends it. What comes in that while is heard."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    monkeypatch.setattr(counterpart, "LISTEN_S", 0.6)
    wire, calls = Wire(), []
    run = _agent_run(_client(tmp_path, wire.url), calls)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        for n in range(20):                                       # its credential good: past LISTEN_S, one stream
            wire.say(_message(run, _action("good", {}), tag=f"g{n}"))
            await asyncio.sleep(0.05)
        assert not over.done() and len(calls) == 20 and run.cut is None
        wire.revoked.add("tok-A")
        t0, n = time.monotonic(), 0
        while not over.done() and time.monotonic() - t0 < 5:
            wire.say(_message(run, _action("refused", {}), tag=f"r{n}"))
            n += 1
            await asyncio.sleep(0.05)
        with pytest.raises(counterpart.ClientResponseError):
            await asyncio.wait_for(over, 1)
        assert 0.5 < time.monotonic() - t0 < 2 and calls.count(("refused", {})) >= n - 1 > 5
        assert run.uid in counterpart._REFUSED and run.ex.refused == "Bearer tok-A"
        assert wire.count("GET", "/mailbox/listen") == 1 and wire.count("DELETE", "/mailbox") == 0
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


@pytest.mark.parametrize("why", ["a newer credential came", "it was not the credential"])
async def test_a_request_that_gets_through_after_a_refusal_lets_the_run_go_on(tmp_path, monkeypatch, why):
    """A rotation lands within the while; or a message was for another identity's mailbox, which is a 403 as well."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    monkeypatch.setattr(counterpart, "LISTEN_S", 0.4)
    wire = Wire()
    run = _agent_run(_client(tmp_path, wire.url))
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        if why == "a newer credential came":
            wire.revoked.add("tok-A")
            await _until(lambda: run.cut is not None or over.done(), what="it was never refused")
            _put_credential(tmp_path, "tok-BB")
        else:
            wire.answers["PUT", "/message"] = [403]
            assert not await counterpart.push_event(run.agent, str(uuid.uuid4()), {"kind": "sample"})
        await asyncio.sleep(1.0)
        assert not over.done() and run.cut is None and run.uid not in counterpart._REFUSED
        assert wire.count("GET", "/mailbox/listen") == 1
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


@pytest.mark.parametrize("status", [200, 503])
async def test_a_cancelled_run_ends_at_once_and_leaves_its_mailbox_open(tmp_path, status):
    """The node's shared process cancels an earlier run of a requeued job: its mailbox may be the next run's. It waits
    for nothing, not the answer to the call it was at either, whether the exchange takes requests or not."""
    from hpc_bridge import counterpart

    wire, calls = Wire(), []
    wire.answers["PUT", "/message"] = wire.answers["DELETE", "/mailbox"] = [status]
    run = _agent_run(_client(tmp_path, wire.url), calls, does=asyncio.Event().wait)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        wire.say(_message(run, _action("long", {})))
        await _until(lambda: calls or over.done(), what="it was not heard")
        t0 = time.monotonic()
        over.cancel()
        with pytest.raises(asyncio.CancelledError):
            await over
        assert time.monotonic() - t0 < 0.1 and run.ended
        await _until(lambda: wire.count("PUT", "/message"), what="its caller was not told")
        await asyncio.sleep(0.3)
        assert wire.count("DELETE", "/mailbox") == 0 and wire.count("GET", "/mailbox/listen") == 1
        assert run.uid not in counterpart._REFUSED
    finally:
        wire.close()


async def test_an_agent_that_is_done_is_not_held_up_by_an_exchange_that_is_away(tmp_path, monkeypatch, caplog):
    """Its mailbox's closing is asked twice, and no more: it is over all the same, and says so."""
    wire = Wire()
    wire.answers["DELETE", "/mailbox"] = [503]
    run = _agent_run(_client(tmp_path, wire.url))
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        run.agent.agent_shutdown()
        await asyncio.wait_for(over, 5)
        assert wire.count("DELETE", "/mailbox") == 2 and "was not closed on the exchange" in caplog.text
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_the_credential_marked_refused_is_the_one_that_was_and_not_the_runs_first(tmp_path, monkeypatch):
    """A run begun with one credential took a newer one in place, and that one is refused: the note beside the file is
    of that one, and the next run waits for a third."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    monkeypatch.setattr(counterpart, "LISTEN_S", 0.3)
    monkeypatch.setattr(counterpart, "CRED_POLL_S", 0.02)
    wire, runs = Wire(), []
    ex, beside = _client(tmp_path, wire.url), tmp_path / "credential.for"
    over = _run_on(ex, runs)
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        _put_credential(tmp_path, "tok-BB")
        wire.revoked.add("tok-A")
        await _until(lambda: ex.auth == "Bearer tok-BB" or over.done(), what="the newer one was never sent")
        await asyncio.sleep(0.5)
        assert len(runs) == 1 and not beside.exists()
        wire.revoked.add("tok-BB")
        await _until(lambda: beside.exists() or over.done(), what="it was never marked refused")
        assert beside.read_text().strip() == "refused"
        await asyncio.sleep(0.3)
        assert len(runs) == 1                                     # not run again with the one just refused
        _put_credential(tmp_path, "tok-CCC")
        await _until(lambda: (len(runs) == 2 and runs[1].up) or over.done(), what="it never ran again")
        assert ex.auth == "Bearer tok-CCC" and runs[0].id == runs[1].id
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_a_credential_that_lands_as_a_refused_run_ends_is_not_taken_for_the_refused_one(tmp_path, monkeypatch):
    """The run's last answer already goes with the newer credential. It is good: it is not marked refused, and the next
    run begins with it at once."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "CRED_POLL_S", 0.02)
    wire, runs, calls = Wire(), [], []

    async def rotated_at_its_end() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            _put_credential(tmp_path, "tok-BB")
            raise

    ex = _client(tmp_path, wire.url)
    over = _run_on(ex, runs, calls=calls, does=rotated_at_its_end)
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        wire.say(_message(runs[0], _action("long", {})))
        await _until(lambda: calls or over.done(), what="it was not heard")
        wire.revoked.add("tok-A")
        wire.streams[0].sendall(b"0\r\n\r\n")                    # the exchange ends the stream: the next is refused
        await _until(lambda: (len(runs) == 2 and runs[1].up) or over.done(), what="it never ran again")
        assert wire.sent("PUT", "/message") == ["Bearer tok-A", "Bearer tok-BB"]
        assert ex.refused == "Bearer tok-A" and not (tmp_path / "credential.for").exists()
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


@pytest.mark.slow
async def test_the_first_call_to_an_agent_back_from_a_refusal_is_not_lost(tmp_path, monkeypatch):
    """Over Academy's own exchange, whose end of a stream closed at the agent's goes on until it has taken one message
    more. That was the first call after the refusal, unless another happened to come before it (CI, 2026-12-27)."""
    from hpc_bridge import counterpart
    from hpc_bridge.exchange import AcademyExchange

    for name, s in (("EXCHANGE_HB_S", 0.1), ("LISTEN_S", 4.0), ("CRED_POLL_S", 0.02)):
        monkeypatch.setattr(counterpart, name, s)
    exchange = TapExchange(allowed={"reader", "tok-A"})
    url = await exchange.start()
    reader, ex = AcademyExchange(url, "reader"), _client(tmp_path, url)
    runs, calls = [], []

    uid = await counterpart.register(ex, counterpart.Agent, "a")
    over, unanswered = _run_on(ex, runs, uid=uid, calls=calls), None
    try:
        await _until(lambda: _listens(exchange, "tok-A") or over.done(), what="it never listened")
        exchange.allowed = {"reader"}
        await _until(lambda: runs[0].cut is not None or over.done(), what="it was never refused")
        await asyncio.sleep(3)      # late in what its stream has left: the exchange's end of it now waits 4 s more
        unanswered = asyncio.ensure_future(reader.call(uid, "while refused", {}, timeout=30))
        await _until(lambda: runs[0].ended or over.done(), what="its run never ended")
        assert [name for name, _args in calls] == ["while refused"]
        await asyncio.sleep(0.2)
        assert exchange.streams(uid) == 1                                     # …though nobody is at the other
        exchange.allowed = {"reader", "tok-BB"}
        _put_credential(tmp_path, "tok-BB")
        await _until(lambda: _listens(exchange, "tok-BB") or over.done(), what="it never listened again")
        assert await reader.call(uid, "first", {}, timeout=8) == {"name": "first", "args": {}}
    finally:
        for t in (over, *([unanswered] if unanswered is not None else [])):
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await exchange.stop()


async def test_a_run_that_has_ended_listens_no_more(held):
    """Before Python 3.12, `asyncio.wait_for` can swallow a cancel that comes as what it waits for is done: the word to
    stop, that way, as the agent's own first message goes. Its run's end then waited for its listening for ever."""
    run = held([])
    run.ended = True
    await asyncio.wait_for(run._listen(), 5)
    assert run.ex.asked == 0


@pytest.mark.parametrize("goes", [True, False])
async def test_an_agent_back_from_a_refusal_first_sends_itself_a_message_that_asks_nothing(tmp_path, monkeypatch,
                                                                                         caplog, goes):
    """For the exchange's end of the stream its refused run closed. An agent's first run sends none; one that does not
    go is not waited for long; and one that comes back to the agent itself is dropped without a word."""
    from hpc_bridge import counterpart

    for name, s in (("EXCHANGE_HB_S", 0.05), ("LISTEN_S", 0.3), ("CRED_POLL_S", 0.02), ("CALL_S", 0.3)):
        monkeypatch.setattr(counterpart, name, s)
    wire, runs, calls = Wire(), [], []
    over = _run_on(_client(tmp_path, wire.url), runs, calls=calls)
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        await asyncio.sleep(0.1)
        assert wire.count("PUT", "/message") == 0
        wire.revoked.add("tok-A")
        await _until(lambda: runs[0].ended or over.done(), what="its run never ended")
        wire.answers["PUT", "/message"] = [200 if goes else 503]
        _put_credential(tmp_path, "tok-BB")
        await _until(lambda: len(wire.streams) == 2 or over.done(), what="it never listened again")
        assert [(m, t.removeprefix("/v1")) for m, t, _h, _b in wire.asked if t.endswith(("/message", "/listen"))] == [
            ("GET", "/mailbox/listen"), ("PUT", "/message"), ("GET", "/mailbox/listen")]
        (own,) = wire.answered()
        assert own["header"]["src"] == own["header"]["dest"] == runs[1].id and own["header"]["kind"] == "response"
        caplog.clear()
        wire.say(json.dumps({"header": own.pop("header"), "body": own}), _message(runs[1], _action("next", {})))
        await _until(lambda: calls or over.done(), what="it was not heard")
        assert calls == [("next", {})] and not caplog.text
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


def test_an_events_data_is_one_message_whatever_comments_stand_between_its_lines():
    """A comment may be a colon alone: it is no blank line, which is what ends an event."""
    from hpc_bridge import counterpart

    sent = [b"data: {\"a\":\n:\ndata: 1}\n: ping\n\n:\n\n", b"data: 2\r\n", b"\r\nretry: 5000\n\n", b""]
    got: list[str] = []
    assert counterpart.read_events(lambda _n: sent.pop(0), got.append) == 5.0
    assert got == ['{"a":\n1}', "2"]


async def test_what_one_agent_of_a_process_sends_changes_no_others_credential(tmp_path, monkeypatch):
    """A node's shared process: the credential was written again for another Globus identity, and a second job's steward
    starts with it. The first one's mailbox is its own identity's: it goes on with the credential it has."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    wire = Wire()
    ex = _client(tmp_path, wire.url)
    beat = ("POST", "/mailbox/heartbeat")

    def beats(run) -> list[str | None]:
        return [h.get("Authorization") for m, at, h, body in list(wire.asked)
                if (m, at.partition("/v1")[2]) == beat and body == run.box]

    one, two = _agent_run(ex.beside()), _agent_run(ex.beside())
    over = [asyncio.ensure_future(one.complete())]
    try:
        await _until(lambda: beats(one) or over[0].done(), what="the first never began")
        _put_credential(tmp_path, "tok-BB")
        assert ex.watch.check()
        over.append(asyncio.ensure_future(two.complete()))
        await _until(lambda: len(beats(two)) >= 2 or over[1].done(), what="the second never began")
        n = len(beats(one))
        await _until(lambda: len(beats(one)) > n + 1 or over[0].done(), what="the first fell silent")
        assert set(beats(one)) == {"Bearer tok-A"} and set(beats(two)) == {"Bearer tok-BB"}
    finally:
        for o in over:
            o.cancel()
        await asyncio.gather(*over, return_exceptions=True)
        wire.close()


async def test_a_refusal_with_none_newer_ends_the_run_not_the_agent(tmp_path, monkeypatch):
    """The run ends refused, its mailbox left open; the wait for a newer credential; then a run as the same agent. What
    the first run's stream still hands over is nobody's: the second one answers, once."""
    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "EXCHANGE_HB_S", 0.05)
    monkeypatch.setattr(counterpart, "CRED_POLL_S", 0.02)
    wire, runs, calls = Wire(), [], []
    ex = _client(tmp_path, wire.url)
    uid = str(uuid.uuid4())
    wire.answers["GET", "/mailbox/listen"] = [403, 200]
    takes: list = []   # what each stream's thread hands its messages to
    real = counterpart.Exchange.listen

    async def listen(self, box, take):
        takes.append(take)
        return await real(self, box, take)

    monkeypatch.setattr(counterpart.Exchange, "listen", listen)

    async def run() -> str:
        runs.append(_agent_run(ex, calls, uid=uid))
        counterpart._REFUSED.discard(uid)
        try:
            await runs[-1].complete()
        except counterpart.ClientResponseError as exc:
            assert counterpart.refused(exc) and uid in counterpart._REFUSED
            return "refused"
        return "over"

    async def newer(rejected: str | None) -> bool:
        return await counterpart.newer_credential(ex.watch, rejected, lambda: True)

    over = asyncio.ensure_future(counterpart.run_through_refusals(ex, run, newer, lambda: uid))
    try:
        beside = tmp_path / "credential.for"
        await _until(lambda: beside.exists() or over.done(), what="it was never refused")
        assert beside.read_text().strip() == "refused" and wire.count("DELETE", "/mailbox") == 0
        await asyncio.sleep(0.1)
        assert len(runs) == 1 and runs[0].ended                                      # silent until there is one
        _put_credential(tmp_path, "tok-BB")
        await _until(lambda: (len(runs) == 2 and runs[1].up and len(takes) == 2) or over.done(), what="never again")
        assert runs[1].id == runs[0].id and wire.count("POST", "/mailbox") == 0       # the same agent, not a new one
        await _until(lambda: wire.sent("GET", "/mailbox/listen")[-1] == "Bearer tok-BB", what="never listened")
        takes[0](_message(runs[0], _action("late", {}), tag="t-late"))                 # the first run's stream, late
        takes[1](_message(runs[1], _action("now", {}), tag="t-now"))
        await _until(lambda: wire.answered(), what="it never answered")
        await asyncio.sleep(0.1)
        assert calls == [("now", {})] and [m["header"]["tag"] for m in wire.answered()] == ["t-now"]
        runs[1].agent.agent_shutdown()
        assert await asyncio.wait_for(over, 10) == "over" and wire.count("DELETE", "/mailbox") == 1
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_only_json_is_ever_read(tmp_path):
    """A1: a call in any other form is refused before its arguments are read, and so is one that wants its answer in
    one. A message of another protocol is said to be so; one that is not a request at all is dropped."""
    wire, calls = Wire(), []
    run = _agent_run(_client(tmp_path, wire.url), calls)
    over = asyncio.ensure_future(run.complete())
    try:
        await _until(lambda: wire.streams or over.done(), what="it never listened")
        pickled = {"serialization": "pickle", "pargs": "gASVAAAAAAAAAA==", "kargs": "gASVAAAAAAAAAA=="}
        wire.say(_message(run, _action("a", {}, **pickled), tag="t1"),
                 _message(run, _action("a", {}, result_serialization="pickle"), tag="t2"),
                 _message(run, _action("a", {}, exception_serialization="pickle"), tag="t3"),
                 _message(run, _action("a", {}, action="drop"), tag="t4"),
                 _message(run, _action("a", {}), tag="t5", version="2.0"),
                 _message(run, _action("a", {}), tag="t6", version="1.1+a-fork"),
                 _message(run, {"kind": "success-response"}, tag="t7", kind="response"),
                 "not json", "[]", json.dumps({"header": {}}),
                 _message(run, _action("ok", {}), tag="t8"))
        await _until(lambda: len(wire.answered()) == 7, what="not all answered")
        by = {m["header"]["tag"]: m for m in wire.answered()}
        assert calls == [("ok", {})]
        assert [by[t]["kind"] for t in ("t1", "t2", "t3", "t4")] == ["user-error-response"] * 4
        assert all("JSON only" in by[t]["exception"] for t in ("t1", "t2", "t3"))
        assert [by[t]["error_code"] for t in ("t5", "t6")] == [5, 5] and by["t8"]["kind"] == "action-response"
        assert not over.done()
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        wire.close()


async def test_a_connection_is_used_again_and_one_that_was_closed_meanwhile_is_not(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    wire = Wire()
    ex = _client(tmp_path, wire.url)
    try:
        for _ in range(3):
            await ex.call("PUT", "/message", {}, retries=0)
        assert wire.connections == 1
        wire.hangs_up = True
        await ex.call("PUT", "/message", {}, retries=0)
        await asyncio.sleep(0.1)                                  # its end is there to see: another one is opened
        await ex.call("PUT", "/message", {}, retries=0)
        assert (wire.connections, wire.count("PUT", "/message")) == (2, 5)
        await asyncio.sleep(0.1)
        monkeypatch.setattr(counterpart, "readable", lambda what: False)   # not seen in time: asked again, not lost
        await ex.call("PUT", "/message", {}, retries=0)
        assert (wire.connections, wire.count("PUT", "/message")) == (3, 6)
        monkeypatch.setattr(counterpart, "KEEP_S", 0.0)
        wire.hangs_up = False
        await ex.call("PUT", "/message", {}, retries=0)
        await ex.call("PUT", "/message", {}, retries=0)
        assert wire.connections == 5
    finally:
        wire.close()


async def test_a_node_with_no_thread_to_spare_asks_again(tmp_path, monkeypatch):
    """A limit on this user's processes, met for a moment, is as good as a lost connection: never its agent's end."""
    from hpc_bridge import counterpart

    wire, real, fails = Wire(), threading.Thread.start, [1, 1]

    def start(self):
        if self.name == "exchange" and fails:
            fails.pop()
            raise RuntimeError("can't start new thread")
        real(self)

    async def at_once(_s):
        return None

    monkeypatch.setattr(threading.Thread, "start", start)
    monkeypatch.setattr(counterpart.asyncio, "sleep", at_once)
    try:
        before = len(os.listdir("/dev/fd"))
        with pytest.raises(OSError):
            await _client(tmp_path, wire.url).listen("{}", lambda text: None)
        assert len(os.listdir("/dev/fd")) == before               # nor its pipe's ends left open
        await _client(tmp_path, wire.url).call("PUT", "/message", {})
        assert wire.count("PUT", "/message") == 1 and not fails
    finally:
        wire.close()


def test_it_speaks_the_academy_that_hpc_bridge_does():
    """The two ends say the same versions, and mean the same hosted exchange."""
    import academy
    from academy import message
    from academy.exchange.cloud.client import DEFAULT_EXCHANGE_URL

    from hpc_bridge import counterpart, exchange

    assert (academy.__version__,
                                                                           str(message.PROTOCOL_VERSION)) == (counterpart.ACADEMY_VERSION, counterpart.PROTOCOL_VERSION)
    assert counterpart.DEFAULT_EXCHANGE_URL == DEFAULT_EXCHANGE_URL == exchange.DEFAULT_URL


async def test_a_node_runs_with_no_package_installed(tmp_path):
    """The shipped file by a Python that sees no site-packages (`-S`): up, and a call answered by Academy's own client."""
    ex = CuttingExchange()
    url = await ex.start()
    run = Run(tmp_path, url, launch=["sh", "-c", 'py=$1; shift 2; exec "$py" -I -S "$@"', "sh"])
    try:
        cp = await run.up()
        assert (await _call(await run.handle(url, cp), "status"))["node"] == 0
    finally:
        await run.close()
        await ex.stop()


async def test_academys_own_client_reads_every_answer_it_gives(tmp_path):
    """Its answers, a call's own error among them, against Academy's real client and server."""
    from academy.exception import ActionCancelledError
    from academy.exchange.cloud.client import HttpExchangeFactory
    from academy.handle import Handle
    from academy.identifier import AgentId
    from academy.serialize import SerializationStrategy

    from hpc_bridge import counterpart

    server = CuttingExchange()
    url = await server.start()
    going = asyncio.Event()

    class Odd(counterpart.Agent):
        async def call(self, name, args):
            if name == "raises":
                raise ValueError(f"no {args['what']}")
            if name == "waits":
                going.set()
                await asyncio.sleep(60)
            return {"ok": [1, None, "é"]}

    ex = _client(tmp_path, url)
    uid = await counterpart.register(ex, Odd, "odd")
    run = counterpart.AgentRun(ex, Odd(), uid, "odd")
    over = asyncio.ensure_future(run.complete())
    uc = await HttpExchangeFactory(url).create_user_client(start_listener=True)
    try:
        h = Handle(AgentId(uid=uuid.UUID(uid), name="odd", role="agent"), exchange=uc,
                   request_serializer=SerializationStrategy.JSON)
        assert await asyncio.wait_for(h.action("call", "x", {}), 20) == {"ok": [1, None, "é"]}
        with pytest.raises(Exception, match="ValueError: no such thing"):
            await asyncio.wait_for(h.action("call", "raises", {"what": "such thing"}), 20)
        with pytest.raises(Exception, match="no action"):
            await asyncio.wait_for(h.action("other"), 20)
        await asyncio.wait_for(h.ping(), 20)
        waits = asyncio.ensure_future(h.action("call", "waits", {}))
        await asyncio.wait_for(going.wait(), 20)
        await asyncio.wait_for(h.shutdown(), 20)
        with pytest.raises(ActionCancelledError):               # told so, before its mailbox closes
            await asyncio.wait_for(waits, 20)
        await asyncio.wait_for(over, 20)
    finally:
        over.cancel()
        await asyncio.gather(over, return_exceptions=True)
        await uc.close()
        await server.stop()


async def test_a_nodes_process_listens_for_each_of_its_stewards_at_once(tmp_path, monkeypatch):
    """`_host_main` with three jobs' stewards: three agents on the exchange, each with a stream and a thread of its own.
    All answer at the same time; one job's end is that agent's alone; and once its own job is over the process ends at
    once, whatever streams the others still wait on."""
    from hpc_bridge import counterpart
    from hpc_bridge.exchange import AcademyExchange

    class Exited(Exception):
        pass

    def exit_(code: int) -> None:
        raise Exited(code)

    monkeypatch.setattr(os, "_exit", exit_)
    monkeypatch.setattr(counterpart, "HOST_SCAN_S", 0.05)
    monkeypatch.setattr(counterpart, "EXIT_POLL_S", 0.05)
    monkeypatch.setattr(counterpart, "TWICE_GAP_S", 0.05)
    server = CuttingExchange()
    url = await server.start()
    reader = AcademyExchange(url, None)
    spool = counterpart.node_spool("c1", home=str(tmp_path))
    assert spool
    scripts = [subprocess.Popen(["sleep", "120"]) for _ in range(3)]
    jobs, keys = [], []

    def listeners() -> list[threading.Thread]:
        return [t for t in threading.enumerate() if t.name == "exchange"]

    async def status(job: Path) -> dict:
        agent = json.loads((job / "steward.up").read_text())["agent"]
        return await reader.call(agent, "status", {}, timeout=20)

    clients: list = []
    serve = counterpart.serve_steward

    async def serve_steward(ex, *args, **kw):
        clients.append(ex)
        return await serve(ex, *args, **kw)

    monkeypatch.setattr(counterpart, "serve_steward", serve_steward)
    watch = counterpart.CredentialWatch(str(tmp_path / "none"), {})
    host = None
    try:
        for i, p in enumerate(scripts):
            jobs.append(tmp_path / f"job{i}")
            jobs[-1].mkdir()
            req = counterpart.make_request(
                {"mailbox": await reader.new_mailbox(), "record": f"job-0123456789a{i}", "dir": str(jobs[-1]),
                 "walltime_s": 600.0, "payload": True, "t0": None, "batch": p.pid}, {"SLURM_JOB_ID": f"700{i}"},
                keeper=os.getpid())
            assert req is not None
            counterpart.write_request(spool, req)
            keys.append(str(req["key"]))
        host = asyncio.ensure_future(counterpart._host_main({"exchange": url}, watch, spool, keys[0], "c1", [],
                                                            hosted=False))
        await _until(lambda: all((j / "steward.up").exists() for j in jobs) or host.done(), what="not all are up")
        agents = {json.loads((j / "steward.up").read_text())["agent"] for j in jobs}
        await _until(lambda: agents <= server.boxes() and len(listeners()) == 3, what="not one stream each")
        got = await asyncio.gather(*(status(j) for j in jobs))
        assert [g["job"] for g in got] == ["7000", "7001", "7002"] and len(agents) == 3
        assert len({id(ex) for ex in clients}) == 3                             # each its own credential's (`beside`)
        scripts[1].kill()
        scripts[1].wait()
        await _until(lambda: (jobs[1] / "steward.done").exists() and len(listeners()) == 2, what="it never ended")
        got = await asyncio.gather(status(jobs[0]), status(jobs[2]))
        assert [g["job"] for g in got] == ["7000", "7002"]
        scripts[0].kill()
        scripts[0].wait()
        with pytest.raises(Exited):
            await asyncio.wait_for(host, 10)
        assert json.loads((jobs[2] / "steward.up").read_text())["agent"] in server.boxes()   # left as it was
    finally:
        for p in scripts:
            p.kill()
            p.wait()
        left = [t for t in asyncio.all_tasks() if "serve_steward" in repr(t) or t is host]
        for t in left:
            t.cancel()
        await asyncio.gather(*left, return_exceptions=True)
        loop = asyncio.get_running_loop()
        loop.remove_signal_handler(signal.SIGTERM)
        loop.remove_signal_handler(signal.SIGUSR2)
        if reader._client is not None:
            await asyncio.gather(asyncio.wait_for(reader._client.close(), 5), return_exceptions=True)
        await server.stop()
