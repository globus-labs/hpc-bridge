"""The swarm role against an exchange that blips, against RV2's review of the node counterpart (overnight 2026-12-20;
vault `Modules/counterpart.md`, `Planned/Agent swarms.md` D19). Written failing first, against bfab500a.

D19: "a short laptop sleep or network blip does not end the swarm" — its dead-man switch (15 minutes at least) is
what ends an unreachable one. But the swarm role's exchange client had Academy's defaults (one retry of each request,
one registration try) and its listen guard let every failure to OPEN the stream through: two 503s a second apart, at
one of the stream's reopenings (one every listen timeout, 60 s, ~2800 over a 47 h swarm), ended the lead — and the
job with it. And a Runtime that ended any way but its own stop left the node's commands running, with no lease and no
counterpart (finding 2); a node reached over ssh started every command with HUP, INT and QUIT ignored (finding 4).

These run REAL Academy (its own exchange server on 127.0.0.1: tests/test_exchange_cut.py's CuttingExchange) and the
SHIPPED counterpart.py as a node runs it (`main()`), its constants lowered in the copy where a test says so. The guard's
own reopening is also tested in this process, against a stand-in for Academy's listen. Synthetic ids only.

Section (5), the consolidation's Stage 10b: the exchange refusing the node's credential (a 403), or the credential
rewritten under it. The node waits for a newer one and runs again as the same agent, its commands untouched, as a
steward does; its own clock ends it if none comes.
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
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
    """Past Academy's own retries (lowered here to one, so a few seconds outlast them): the guard opens the stream
    again (`guard_listen(reopen=True)`), with no count — an outage shorter than the dead-man time never ends a swarm."""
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
        assert "could not be opened (ClientConnectorError)" in run.text()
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
        assert run.text().count("did not reach the exchange (ClientConnectorError)") > 3, run.tail()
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
        assert run.proc.returncode == 1 and "the swarm role stops: ClientConnectorError" in run.text(), run.tail()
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
    hosted = "from academy.exchange.cloud import client as _c; _c.DEFAULT_EXCHANGE_URL = "
    run = Run(tmp_path, url, lower={'if __name__ == "__main__":': f'{hosted}{url!r}\nif __name__ == "__main__":'})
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
    for name in ("catch_hangups", "guard_listen"):   # (this process's signals, and Academy's client, left alone)
        monkeypatch.setattr(counterpart, name, lambda **kw: None)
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


async def test_only_a_heartbeat_task_that_died_of_an_error_is_started_again():
    import types

    from academy.exception import ForbiddenError, UnauthorizedError

    from hpc_bridge import counterpart

    async def ends(exc: BaseException | None = None) -> None:
        if exc is not None:
            raise exc

    async def restarted(task: asyncio.Task | None) -> bool:
        again: list[int] = []
        if task is not None:
            await asyncio.wait([task], timeout=0.05)
        counterpart.keep_heartbeat(types.SimpleNamespace(_heartbeat_task=task, _start_heartbeat=lambda: again.append(1)))
        return again == [1]

    spawn = asyncio.ensure_future
    assert await restarted(spawn(ends(_response_error(503)))) and await restarted(spawn(ends(OSError("made-up"))))
    assert not await restarted(spawn(ends()))                                    # its mailbox closed: a clean end
    assert not await restarted(spawn(ends(ForbiddenError("made-up"))))           # refused: the agent runs again
    assert not await restarted(spawn(ends(UnauthorizedError("made-up"))))
    going = spawn(asyncio.sleep(30))
    assert not await restarted(going)
    going.cancel()
    assert not await restarted(going) and not await restarted(None)


# ---- the guard's reopening, in this process (a stand-in for Academy's listen) ----------------------------------------

def _response_error(status: int):
    import aiohttp

    return aiohttp.ClientResponseError(None, (), status=status)   # type: ignore[arg-type]


@pytest.fixture
def reopening(monkeypatch):
    """The swarm role's guard over a stand-in for Academy's listen that raises each of `fails` in turn as it opens,
    then yields one message; both restored after the test (a guard patches the class for its whole process)."""
    from academy.exchange.cloud.client import HttpExchangeTransport

    from hpc_bridge import counterpart

    monkeypatch.setattr(counterpart, "LISTEN_REOPENS", False, raising=False)
    monkeypatch.setattr(counterpart, "REOPEN_S", 0.01, raising=False)
    opened: list[float | None] = []

    def install(fails: list[BaseException], reopen: bool = True):
        async def stand_in(self, timeout=None):
            opened.append(timeout)
            if fails:
                raise fails.pop(0)
            yield "the message"

        monkeypatch.setattr(HttpExchangeTransport, "listen", stand_in)
        if reopen:
            counterpart.guard_listen(reopen=True)
        else:
            counterpart.guard_listen()
        return HttpExchangeTransport

    return install, opened


async def test_the_swarm_roles_guard_opens_again_a_listen_whose_opening_failed_for_a_reason_that_may_pass(reopening):
    import types

    import aiohttp

    install, opened = reopening
    fails = [aiohttp.ConnectionTimeoutError("made-up"), _response_error(503), _response_error(429),
             aiohttp.ClientConnectorError(types.SimpleNamespace(ssl=None, host="h", port=1), OSError(111, "refused")),
             ConnectionResetError(), TimeoutError()]
    T = install(fails)
    me = types.SimpleNamespace(mailbox_id="m", _retry_time_ms=10)
    got = await asyncio.wait_for(T.listen(me).__anext__(), 5)   # type: ignore[arg-type]
    assert got == "the message" and len(opened) == 7


async def test_the_guard_never_reopens_a_refused_credential_a_gone_mailbox_or_a_listen_with_a_timeout(reopening):
    import types

    import aiohttp
    from academy.exception import BadEntityIdError, ForbiddenError, UnauthorizedError
    from academy.identifier import UserId

    install, _opened = reopening
    me = types.SimpleNamespace(mailbox_id="m", _retry_time_ms=10)
    for exc in (ForbiddenError("made-up"), UnauthorizedError("made-up"), BadEntityIdError(UserId.new()),
                _response_error(400)):
        T = install([exc])
        with pytest.raises(type(exc)):
            await asyncio.wait_for(T.listen(me).__anext__(), 5)   # type: ignore[arg-type]
    T = install([aiohttp.ConnectionTimeoutError("made-up")])
    with pytest.raises(aiohttp.ConnectionTimeoutError):   # the caller's own timeout: its listen is its own
        await asyncio.wait_for(T.listen(me, 30.0).__anext__(), 5)   # type: ignore[arg-type]


def test_a_refused_certificate_never_passes_a_dropped_connection_may():
    """Review round 1, P1: a failure no wait can fix is not waited out for the dead-man time on every node — a
    certificate the node refuses (a proxy's, a wrong name) is refused again. A refused or reset connection may pass."""
    import ssl
    import types

    import aiohttp

    from hpc_bridge import counterpart

    key = types.SimpleNamespace(ssl=None, host="h", port=1)
    cert = aiohttp.ClientConnectorCertificateError(key, ssl.SSLCertVerificationError(1, "made-up: unable to verify"))
    assert not counterpart.transient(cert)
    assert not counterpart.transient(ssl.SSLCertVerificationError(1, "made-up"))
    assert not counterpart.transient(_response_error(403)) and not counterpart.transient(_response_error(404))
    assert counterpart.transient(aiohttp.ClientConnectorError(key, OSError(111, "refused")))
    assert counterpart.transient(ConnectionResetError()) and counterpart.transient(_response_error(502))


async def test_without_reopen_the_guard_still_lets_an_opening_failure_through(reopening):
    """A guard (green before too): the steward's and hpc-bridge's own client keep Academy's retries alone."""
    import types

    import aiohttp

    install, _opened = reopening
    T = install([_response_error(503)], reopen=False)
    me = types.SimpleNamespace(mailbox_id="m", _retry_time_ms=10)
    with pytest.raises(aiohttp.ClientResponseError):
        await asyncio.wait_for(T.listen(me).__anext__(), 5)   # type: ignore[arg-type]
