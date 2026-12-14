"""The steward role against a real exchange (vault `Planned/Stewards.md` §11, the local-exchange tier): the steward
build's step 3a, written failing first.

These run REAL Academy (its client, a Runtime and its own exchange server, `academy.exchange.cloud.app`) on
127.0.0.1, as tests/test_exchange_cut.py does, and the SHIPPED file's own `main()` with `--role steward`, started as
job.sh starts it: in the background, with the job's scheduler variables and a facility home holding counterpart.py
and counterpart.json. The mailbox is the record's, made by hpc-bridge's own client (`AcademyExchange.new_mailbox`);
another client reads it, as a restarted server would. The exchange here can also play the hosted one's part: a tap
answers 403 to a request without a token it allows (the exchange's answer for an expired or revoked token), and can
fail Academy's heartbeat POST (an outage longer than its retries). Constants the tests lower are lowered in the copy
of the shipped file (its process is not this one).

What they pin:
(1) it registers, writes `steward.up`, sends `started`, heartbeats and its payload's `exit` into the record's mailbox,
    each read once — `started` and `exit` twice, one seq each (a cut read loses at most one copy), a heartbeat once;
    it answers `status`, refuses a swarm action, still answers after its listen stream is cut (`guard_listen`); its
    normal end leaves no ERROR and no CancelledError in its log (#347);
(2) a credential others can read is refused: never sent, no registration, no `steward.up`, the steward gone;
(3) a rewritten credential is used after a 403: its events go on once the old token is revoked, with no restart (A7);
(4) Academy's heartbeat task, dead after an outage longer than its retries, is started again (#343);
(5) end() runs the stub `scancel` with its own job's id, and the SIGTERM that follows is reported as `ending` reason
    `end` (twice, one seq);
(6) (Linux only) it dies with its job script while still connecting (PR_SET_PDEATHSIG; A2);
(7) (review round 1) an exchange answering 502 — whose aiohttp error carries the request's headers in its repr —
    never puts the credential in the log: not at registration (its tries, its last line), not once it is up (its
    heartbeats, Academy's, its listen stream), and not in a swarm counterpart's log either.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from aiohttp import web

from tests.test_exchange_cut import CuttingExchange, _cut_and_wait, _until


def _hash(tok: str) -> str:
    return hashlib.sha256(f"Bearer {tok}".encode()).hexdigest()[:12]


class TapExchange(CuttingExchange):
    """Academy's exchange (auth off), plus a tap: `allowed` (when set) is the tokens it takes — any other request is
    answered 403 "Token expired or revoked."; `seen` keeps each request's path, a 12-hex hash of its Authorization
    header (never the header) and whether it was refused; `hb_cut[box]` answers that many of the mailbox's heartbeat
    POSTs 503; `hb_ok[box]` counts the ones that went through."""

    def __init__(self, allowed: set[str] | None = None) -> None:
        super().__init__()
        self.allowed = allowed
        self.down = False   # every new request answered 502 (an outage behind a load balancer)
        self.seen: list[tuple[float, str, str | None, bool]] = []
        self.hb_cut: dict[str, int] = {}
        self.hb_ok: dict[str, int] = {}

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def tap(request: web.Request, handler):   # first: the headers only
            if self.down:
                return web.Response(status=502, text="Bad Gateway")
            auth = request.headers.get("Authorization", "")
            refused = self.allowed is not None and auth.removeprefix("Bearer ") not in self.allowed
            self.seen.append((time.time(), request.path, hashlib.sha256(auth.encode()).hexdigest()[:12] if auth
                              else None, refused))
            if refused:
                return web.Response(status=403, text="Token expired or revoked.")
            return await handler(request)

        @web.middleware
        async def heartbeats(request: web.Request, handler):   # last: it reads the body
            if request.path == "/mailbox/heartbeat" and request.method == "POST":
                box = json.loads(json.loads(await request.text())["mailbox"])["uid"]
                if self.hb_cut.get(box, 0) > 0:
                    self.hb_cut[box] -= 1
                    return web.Response(status=503, text="unavailable")
                self.hb_ok[box] = self.hb_ok.get(box, 0) + 1
            return await handler(request)

        return [tap], [heartbeats]


def _home(tmp_path: Path, url: str, lower: dict[str, str] | None = None) -> tuple[Path, Path]:
    """The facility home as the install leaves it (the shipped counterpart.py, counterpart.json), and a job dir.
    `lower`: a constant's line in the copy, replaced (its process is not this one)."""
    from hpc_bridge import counterpart

    home = tmp_path / "home"
    d = home / ".hpc-bridge" / "counterpart"
    d.mkdir(parents=True)
    text = Path(counterpart.__file__).read_text()
    for old, new in (lower or {}).items():
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    (d / "counterpart.py").write_text(text)
    (d / "counterpart.json").write_text(json.dumps({"exchange": url}))
    job = tmp_path / "job"
    job.mkdir()
    return home, job


def _credential(home: Path, tok: str, mode: int = 0o600) -> Path:
    p = home / ".hpc-bridge" / "counterpart" / "credential"
    fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, (tok + "\n").encode())
    finally:
        os.close(fd)
    p.chmod(mode)
    return p


def _start(tmp_path: Path, home: Path, job: Path, box: str, job_env: dict[str, str], *,
           path_first: Path | None = None) -> subprocess.Popen[bytes]:
    """The steward, started as job.sh's line starts it (the shipped file, its venv's Python: here this one)."""
    argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"), "--role", "steward",
            "--mailbox", box, "--record", "job-0123456789ab", "--payload", "--walltime-s", "600",
            "--t0", f"{time.time():.6f}", "--dir", str(job), "--hb-s", "0.5"]
    path = os.environ.get("PATH", "/usr/bin:/bin")
    env = {"HOME": str(home), "PATH": f"{path_first}{os.pathsep}{path}" if path_first else path, **job_env}
    return subprocess.Popen(argv, env=env, stdin=subprocess.DEVNULL, stdout=(tmp_path / "steward.log").open("w"),
                            stderr=subprocess.STDOUT, cwd=str(job))


def _log(tmp_path: Path) -> str:
    return (tmp_path / "steward.log").read_text()


async def _events(server: CuttingExchange, ex, box: str, budget_s: float = 3.0) -> list[dict]:
    """The events waiting in `box`, each read once (a short listen of its own, as `AcademyExchange.read_started` reads
    a swarm's: a read takes a message off the exchange). It stops when the mailbox is empty (1 s with nothing) or the
    budget is spent (a steward heartbeating every 0.5 s never lets the mailbox go empty). Stopped on its budget, the
    exchange's end of that stream would go on and take the mailbox's next message, which is then lost (Academy's
    listen route looks for a gone client only between messages): the stream is closed at the server too."""
    from academy.identifier import AgentId
    from academy.message import ActionRequest

    await ex._user()
    transport = await ex._factory._create_transport(mailbox_id=AgentId(uid=uuid.UUID(box), name=None, role="agent"))
    got: list[dict] = []
    end = time.monotonic() + budget_s
    try:
        async with contextlib.aclosing(transport.listen(timeout=1.0)) as stream:
            async for m in stream:
                body = getattr(m, "body", None)
                if isinstance(body, dict) and body.get("kind") == "action-request":
                    body = ActionRequest.model_validate(body)
                if isinstance(body, ActionRequest) and body.action == "event":
                    got += [a for a in body.get_args() if isinstance(a, dict)]
                if time.monotonic() > end:
                    break
    except TimeoutError:
        pass
    finally:
        await transport.close()
        server.cut(box)
    return got


async def _gather(server: CuttingExchange, ex, box: str, got: list[dict], until, s: float = 30.0,
                  what: str = "it never came") -> None:
    """Read `box` into `got` until `until(got)`."""
    end = time.monotonic() + s
    while not until(got):
        assert time.monotonic() < end, f"{what}: {[(e['kind'], e['seq']) for e in got]}"
        got += await _events(server, ex, box)


async def _up(tmp_path: Path, proc: subprocess.Popen[bytes], job: Path) -> str:
    up = job / "steward.up"
    await _until(lambda: up.exists() or proc.poll() is not None, s=60, what="the steward never registered")
    assert proc.poll() is None, _log(tmp_path)[-3000:]
    return str(json.loads(up.read_text())["agent"])


async def _close(proc, clients, ex) -> None:
    if proc is not None and proc.poll() is None:
        proc.kill()
    if proc is not None:
        proc.wait(timeout=10)
    for c in clients:
        if c._client is not None:
            await asyncio.gather(asyncio.wait_for(c._client.close(), 5), return_exceptions=True)
    await ex.stop()


SLURM_JOB = {"SLURM_JOB_ID": "4242"}
COMMON = {"v", "kind", "agent", "seq", "t", "record", "scheduler", "job", "task", "host"}


# ---- (1) its events, read once each ------------------------------------------------------------------------------------

async def test_the_shipped_steward_registers_and_sends_its_events_into_the_records_mailbox(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url)
    proc = None
    try:
        box = await maker.new_mailbox()                                          # the record's, at its placement
        end_time = int(time.time()) + 600
        proc = _start(tmp_path, home, job, box, {**SLURM_JOB, "SLURM_JOB_END_TIME": str(end_time)})
        agent = await _up(tmp_path, proc, job)
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: sum(e["kind"] == "heartbeat" for e in g) >= 2,
                      what="no started and two heartbeats")
        status = await reader.call(agent, "status", {}, timeout=20)
        assert (status["agent"], status["job"], status["scheduler"], status["cancel_id"]) == (agent, "4242", "slurm",
                                                                                              "4242"), status
        assert status["end_time"] == end_time and status["ending"] is None
        refused = await reader.call(agent, "run", {"session": "a", "command": "id"}, timeout=20)
        assert "no action" in refused["refused"], refused                       # no shell
        (job / "exit_code").write_text("3\n")                                   # the payload exits 3
        await _until(lambda: proc.poll() is not None, s=15, what="it did not end after reporting the exit")
        assert proc.returncode == 0
        got += await _events(ex, reader, box)
        sent = [(e["kind"], e["seq"]) for e in got]
        # `started` and `exit` each twice, one seq (a cut read loses at most one copy); a heartbeat once
        assert sent.count(("started", 1)) == 2 and sent[0] == ("started", 1), sent
        exits = [e for e in got if e["kind"] == "exit"]
        assert len(exits) == 2 and exits[0] == exits[1], sent                   # the very same event, twice
        beats = [s for k, s in sent if k == "heartbeat"]
        assert len(beats) == len(set(beats)) >= 2, sent
        kept, last_seq = [], 0                                                   # what hpc-bridge keeps: seq > last
        for e in got:
            if e["seq"] > last_seq:
                kept.append(e)
                last_seq = e["seq"]
        assert kept[0]["kind"] == "started" and kept[-1]["kind"] == "exit", sent
        assert {e["kind"] for e in kept[1:-1]} == {"heartbeat"}, sent
        first, last = kept[0], kept[-1]
        assert set(first) == COMMON | {"end_time", "timings"} and first["end_time"] == end_time, first
        assert all(first["timings"][k] for k in ("t0", "t_proc", "t_imported", "t_registered", "t_running"))
        assert set(last) == COMMON | {"rc"} and last["rc"] == 3, last
        assert {(e["agent"], e["record"], e["job"], e["scheduler"]) for e in got} == {
            (agent, "job-0123456789ab", "4242", "slurm")}
        assert await _events(ex, reader, box) == []                                  # read once: nothing left
        log = _log(tmp_path)
        assert "CancelledError" not in log and " ERROR " not in log and "Traceback" not in log, log[-3000:]
    finally:
        await _close(proc, (maker, reader), ex)


async def test_the_steward_still_answers_after_its_listen_stream_is_cut(tmp_path):
    """`guard_listen` (academy#421), the steward's too. (Apart from the test above: a cut can leave aiohttp's "Unclosed
    connection" at ERROR in the log, whose normal end that test reads.)"""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url)
    proc = None
    try:
        box = await maker.new_mailbox()
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        agent = await _up(tmp_path, proc, job)
        assert (await reader.call(agent, "status", {}, timeout=20))["job"] == "4242"
        await _cut_and_wait(ex, agent)                                           # its listen stream: cut
        assert (await reader.call(agent, "status", {}, timeout=20))["job"] == "4242"   # still answering
        assert proc.poll() is None
    finally:
        await _close(proc, (maker, reader), ex)


# ---- (2) a loose credential --------------------------------------------------------------------------------------------

async def test_a_credential_others_can_read_is_refused_never_sent(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-loose"})
    url = await ex.start()
    maker = AcademyExchange(url, "reader")
    home, job = _home(tmp_path, url)
    proc = None
    try:
        box = await maker.new_mailbox()
        _credential(home, "tok-loose", 0o644)
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        await _until(lambda: proc.poll() is not None, s=60, what="the steward did not stop")
        assert proc.returncode == 0 and not (job / "steward.up").exists()        # no registration: silence
        assert _hash("tok-loose") not in {h for _, _, h, _ in ex.seen}          # never sent
        assert any(refused for _, _, h, refused in ex.seen if h is None)         # it tried, with none
        log = _log(tmp_path)
        assert "readable by others" in log and "the steward stops" in log, log[-3000:]
    finally:
        await _close(proc, (maker,), ex)


# ---- (3) a rewritten credential, after a 403 ---------------------------------------------------------------------------

async def test_a_rewritten_credential_is_used_after_a_403_with_no_restart(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-A"})
    url = await ex.start()
    maker, reader = AcademyExchange(url, "reader"), AcademyExchange(url, "reader")
    home, job = _home(tmp_path, url)
    proc = None
    try:
        box = await maker.new_mailbox()
        cred = _credential(home, "tok-A")
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        await _up(tmp_path, proc, job)
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: any(e["kind"] == "heartbeat" for e in g))
        _credential(home, "tok-B-rotated")                                       # a later placement rewrites it
        os.utime(cred, (time.time() + 1, time.time() + 1))
        await asyncio.sleep(2.5)                                                 # read again (every 2 s)
        ex.allowed = {"reader", "tok-B-rotated"}                                 # ...and the old token revoked
        revoked = time.time()
        after: list[dict] = []
        await _gather(ex, reader, box, after, lambda g: sum(e["t"] > revoked + 1 for e in g if e["kind"] == "heartbeat")
                      >= 2, s=20, what="no heartbeat after the old token was revoked")
        assert proc.poll() is None                                               # no restart
        late = [(path, h, refused) for t, path, h, refused in ex.seen if t > revoked]
        assert (_hash("tok-A"), True) in {(h, r) for _, h, r in late}            # the 403...
        assert any(h == _hash("tok-B-rotated") and not r for _, h, r in late)    # ...then the new token
        assert "read again" in _log(tmp_path)
    finally:
        await _close(proc, (maker, reader), ex)


# ---- (4) Academy's heartbeat task, started again (#343) ----------------------------------------------------------------

async def test_academys_heartbeat_task_is_started_again_after_an_outage(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker = AcademyExchange(url, None)
    # Academy's heartbeat every 0.5 s (30 s), and one retry (6): two failed POSTs end its task, as a long outage would
    home, job = _home(tmp_path, url, {"EXCHANGE_HB_S = 30.0": "EXCHANGE_HB_S = 0.5", "RETRIES = 6 ": "RETRIES = 1 "})
    proc = None
    try:
        box = await maker.new_mailbox()
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        agent = await _up(tmp_path, proc, job)
        await _until(lambda: ex.hb_ok.get(agent, 0) >= 1, what="no heartbeat of Academy's")
        ex.hb_cut[agent] = 2                                                     # the POST and its one retry: 503
        await _until(lambda: ex.hb_cut[agent] == 0, what="the heartbeat never failed")
        n = ex.hb_ok[agent]
        await _until(lambda: ex.hb_ok[agent] > n, s=15, what="Academy's heartbeat never came back")
        assert "started again (hpc-bridge#343)" in _log(tmp_path)
        assert proc.poll() is None
    finally:
        await _close(proc, (maker,), ex)


# ---- (5) end() runs its own job's cancel -------------------------------------------------------------------------------

async def test_end_runs_its_own_jobs_cancel_and_the_sigterm_after_it_is_reported_as_end(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    bin_ = tmp_path / "bin"
    bin_.mkdir()
    stub = bin_ / "scancel"   # Slurm's part: it notes its arguments, then sends the job's processes SIGTERM
    stub.write_text(f'#!/bin/sh\nfor a in "$@"; do echo "$a"; done > "{tmp_path}/scancel.args"\nkill -TERM $PPID\n')
    stub.chmod(0o755)
    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url)
    proc = None
    try:
        box = await maker.new_mailbox()
        proc = _start(tmp_path, home, job, box, SLURM_JOB, path_first=bin_)
        agent = await _up(tmp_path, proc, job)
        answer = await reader.call(agent, "end", {}, timeout=20)
        assert (answer["cancelling"], answer["command"]) == ("4242", "scancel"), answer
        args = tmp_path / "scancel.args"
        await _until(args.exists, s=10, what="end() never ran its cancel")
        await _until(lambda: proc.poll() is not None, s=30, what="the steward did not end after the SIGTERM")
        assert args.read_text() == "4242\n"                                      # its own id, nothing else
        got = await _events(ex, reader, box)
        assert got[0]["kind"] == "started" and got[-1]["kind"] == "ending", [e["kind"] for e in got]
        assert (got[-1]["reason"], got[-1]["signal"]) == ("end", "TERM"), got[-1]
        assert set(got[-1]) == COMMON | {"reason", "signal", "t_signal"}
        assert got[-2] == got[-1]                                                # the ending twice, one seq
    finally:
        await _close(proc, (maker, reader), ex)


# ---- (7) no log line holds the credential (review round 1) -------------------------------------------------------------
# On a 5xx Academy raises aiohttp's ClientResponseError, whose repr carries the request's headers: the Bearer value.

VALUE = "xchg-SECRET-value-0123456789abcdef"


async def _bad_gateway() -> tuple[web.AppRunner, str]:
    """An exchange behind a load balancer that answers 502 to everything."""
    async def bad(request: web.Request) -> web.Response:
        return web.Response(status=502, text="Bad Gateway")

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", bad)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    return runner, f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"   # type: ignore[union-attr]


async def test_a_5xx_at_registration_never_puts_the_credential_in_the_stewards_log(tmp_path):
    runner, url = await _bad_gateway()
    proc = None
    try:
        home, job = _home(tmp_path, url, {"RETRIES = 6 ": "RETRIES = 0 "})   # Academy's backoff: ~63 s a try
        _credential(home, VALUE)
        proc = _start(tmp_path, home, job, str(uuid.uuid4()), SLURM_JOB)
        await _until(lambda: proc.poll() is not None, s=60, what="the steward did not stop")
        log = _log(tmp_path)
        assert VALUE not in log, log.replace(VALUE, "<<THE VALUE>>")[-3000:]
        assert log.count("did not reach the exchange (ClientResponseError 502 /mailbox)") == 2, log[-3000:]   # tries
        assert "the steward stops (no steward for this job from here): ClientResponseError 502 /mailbox" in log
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        await runner.cleanup()


async def test_a_5xx_once_up_never_puts_the_credential_in_the_stewards_log(tmp_path):
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker = AcademyExchange(url, None)
    home, job = _home(tmp_path, url, {"EXCHANGE_HB_S = 30.0": "EXCHANGE_HB_S = 0.5", "RETRIES = 6 ": "RETRIES = 0 "})
    proc = None
    try:
        box = await maker.new_mailbox()
        _credential(home, VALUE)
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        agent = await _up(tmp_path, proc, job)
        ex.hb_cut[agent] = 10**6                                                 # first Academy's heartbeat fails
        await _until(lambda: "Academy's heartbeat to the exchange had stopped" in _log(tmp_path), s=20,
                     what="Academy's heartbeat never failed")
        ex.down = True                                                           # then everything: 502
        ex.cut(agent)                                                            # its listen stream reopens: 502
        await _until(lambda: proc.poll() is not None, s=60, what="the steward did not stop")
        log = _log(tmp_path)
        assert VALUE not in log, log.replace(VALUE, "<<THE VALUE>>")[-3000:]
        assert "the steward stops (no steward for this job from here): ClientResponseError 502" in log, log[-3000:]
    finally:
        await _close(proc, (maker,), ex)


async def test_a_5xx_never_puts_the_credential_in_a_swarm_counterparts_log(tmp_path):
    runner, url = await _bad_gateway()
    proc = None
    try:
        home, job = _home(tmp_path, url, {"RETRIES = 6 ": "RETRIES = 0 "})
        _credential(home, VALUE)
        argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
                "--swarm", "swm-0123456789ab", "--job", "job-5xx", "--node", "0", "--dir", str(job),
                "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600), "--native", "9156633", "--lead"]
        proc = subprocess.Popen(argv, env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                                stdout=(tmp_path / "steward.log").open("w"), stderr=subprocess.STDOUT, cwd=str(job))
        await _until(lambda: proc.poll() is not None, s=60, what="the counterpart did not stop")
        log = _log(tmp_path)
        assert proc.returncode == 1 and VALUE not in log, log.replace(VALUE, "<<THE VALUE>>")[-3000:]
        assert "the swarm role stops: ClientResponseError 502 /mailbox" in log, log[-3000:]
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        await runner.cleanup()


# ---- (6) PR_SET_PDEATHSIG (Linux) --------------------------------------------------------------------------------------

def _alive(pid: int) -> bool:
    """A process that exists and is not a zombie (its new parent may be slow to reap it)."""
    try:
        with open(f"/proc/{pid}/stat") as fh:
            return fh.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="PR_SET_PDEATHSIG is Linux's (Linux CI runs it)")
def test_the_steward_dies_with_its_job_script_while_still_connecting(tmp_path):
    srv = socket.socket()   # an exchange that takes the connection and never answers: the steward stays registering
    srv.bind(("127.0.0.1", 0))
    srv.listen(16)
    pid = None
    try:
        home, job = _home(tmp_path, f"http://127.0.0.1:{srv.getsockname()[1]}")
        cp = home / ".hpc-bridge" / "counterpart" / "counterpart.py"
        line = (f'"{sys.executable}" -I "{cp}" --role steward --mailbox {uuid.uuid4()} --record job-0123456789ab '
                f'--payload --walltime-s 600 --dir "{job}" </dev/null >>"{tmp_path}/steward.log" 2>&1 & '
                f'echo $! > "{job}/pid"; sleep 3')   # the job script: the steward in the background, then it exits
        subprocess.run(["bash", "-c", line], env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                                                  "SLURM_JOB_ID": "4242"}, timeout=60, check=True)
        pid = int((job / "pid").read_text())
        end = time.monotonic() + 5
        while _alive(pid):
            assert time.monotonic() < end, f"the steward outlived its job script: {_log(tmp_path)[-2000:]}"
            time.sleep(0.05)
        assert not (job / "steward.up").exists()
    finally:
        srv.close()
        if pid is not None and _alive(pid):
            os.kill(pid, 9)
