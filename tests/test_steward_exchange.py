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
    heartbeats, Academy's, its listen stream), and not in a swarm counterpart's log either;
(8) one steward process per node for every job on it, through job.sh's own lines (step 6);
(9) the services its job names, and a swarm node's, said in the same mailbox once a change, with telemetry off.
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

from hpc_bridge import node_install
from tests.support import node_home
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


def _home(tmp_path: Path, url: str, lower: dict[str, str] | None = None,
          cfg: dict | None = None) -> tuple[Path, Path]:
    """The facility home as the install leaves it (the shipped counterpart.py, counterpart.json), and a job dir.
    `lower`: a constant's line in the copy, replaced (its process is not this one). `cfg`: more of counterpart.json
    (the telemetry's period)."""
    from hpc_bridge import counterpart

    home = tmp_path / "home"
    d = home / ".hpc-bridge" / "counterpart"
    d.mkdir(parents=True)
    text = Path(counterpart.__file__).read_text()
    for old, new in (lower or {}).items():
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    (d / "counterpart.py").write_text(text)
    (d / "counterpart.json").write_text(json.dumps({"exchange": url, **(cfg or {})}))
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
    """The steward, started as job.sh's line starts it (the shipped file, run by this test's own Python)."""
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

@pytest.mark.slow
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


@pytest.mark.slow
async def test_with_telemetry_its_samples_go_into_the_same_mailbox_between_its_events(tmp_path):
    """The telemetry role (vault `Planned/Node telemetry.md`): with counterpart.json's `telemetry_s` (its floor lowered
    in the copy), the shipped steward pushes a `sample` once a period into the record's mailbox — each taking the next
    seq, between its heartbeats, none after its exit — and each passes hpc-bridge's own check (telemetry.clean_sample).
    On Linux its node's numbers are read; elsewhere they are said unknown. Its other events are as without it. Its
    job's own numbers go with each: the file job.sh names (`HPCB_METRICS_FILE`), not one its environment names."""
    from hpc_bridge import telemetry
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, {"TELEMETRY_MIN_S = 30.0": "TELEMETRY_MIN_S = 0.2"}, cfg={"telemetry_s": 0.4})
    (job / "metrics").mkdir()
    (job / "metrics" / f"{os.uname().nodename}.json").write_text('{"loss": -0.25, "step": 1200, "bad name": 1}')
    (tmp_path / "another-job.json").write_text('{"loss": 99}')
    proc = None
    try:
        box = await maker.new_mailbox()
        proc = _start(tmp_path, home, job, box, SLURM_JOB | {"HPCB_METRICS_FILE": str(tmp_path / "another-job.json")})
        await _up(tmp_path, proc, job)
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: sum(e["kind"] == "sample" for e in g) >= 3,
                      what="no three samples")
        (job / "exit_code").write_text("0\n")
        await _until(lambda: proc.poll() is not None, s=15, what="it did not end after reporting the exit")
        got += await _events(ex, reader, box)
        samples = [e for e in got if e["kind"] == "sample"]
        kept = [telemetry.clean_sample(e) for e in samples]
        assert all(k is not None for k in kept), samples[:2]
        seqs = [e["seq"] for e in got if e["kind"] in ("sample", "heartbeat")]
        assert len(seqs) == len(set(seqs)), seqs                                # one seq per event, never reused
        exit_seq = next(e["seq"] for e in got if e["kind"] == "exit")
        assert all(e["seq"] < exit_seq for e in samples), [(e["kind"], e["seq"]) for e in got]
        first = samples[0]
        assert set(first) >= COMMON | {"period_s", "unknown"} and first["period_s"] == 0.4, first
        if sys.platform.startswith("linux"):
            assert "node" not in first["unknown"] and first["ncpu"] and first["mem_total_mb"], first
        else:
            assert "node" in first["unknown"], first
        for k in kept:
            assert k["custom"] == {"loss": -0.25, "step": 1200.0} and "custom" in k["unknown"], k   # (the bad name)
            assert 0 <= k["custom_age_s"] < 3600, k
        log = _log(tmp_path)
        assert "a sample:" not in log and "Traceback" not in log and "bad name" not in log, log[-3000:]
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
    """Refused: never sent, so no registration — and (step 6) the steward does not end on the exchange's 403: it waits,
    silent, for a credential it may use, and registers once one is in place."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-loose", "tok-private"})
    url = await ex.start()
    maker = AcademyExchange(url, "reader")
    home, job = _home(tmp_path, url)
    proc = None
    try:
        box = await maker.new_mailbox()
        _credential(home, "tok-loose", 0o644)
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        await _until(lambda: "the exchange refused its credential" in _log(tmp_path), s=60,
                     what="the steward did not wait")
        assert proc.poll() is None and not (job / "steward.up").exists()        # no registration: silence
        assert _hash("tok-loose") not in {h for _, _, h, _ in ex.seen}          # never sent
        assert any(refused for _, _, h, refused in ex.seen if h is None)         # it tried, with none
        assert "readable by others" in _log(tmp_path), _log(tmp_path)[-3000:]
        (home / ".hpc-bridge" / "counterpart" / "credential").unlink()
        _credential(home, "tok-private")                                         # a credential it may use
        await _up(tmp_path, proc, job)                                           # …and it registers
        assert _hash("tok-private") in {h for _, _, h, refused in ex.seen if not refused}
        assert _hash("tok-loose") not in {h for _, _, h, _ in ex.seen}
    finally:
        await _close(proc, (maker,), ex)


# ---- (3) a rewritten credential, after a 403 ---------------------------------------------------------------------------

@pytest.mark.slow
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


# ---- (3b) a 403 with no newer credential: it waits, then goes on as the same agent (step 6) ---------------------------

@pytest.mark.slow
async def test_a_refused_credential_waits_for_a_newer_one_then_goes_on_as_the_same_agent(tmp_path):
    """A7 ended the steward when its token was revoked with no new one in the file. Step 6: its Runtime ends on the
    403, it stays — silent, the job unharmed — until a newer credential is in place (present, 0600, not the refused
    one), then runs again as the SAME agent (its id and its mailbox kept, its seq going on): hpc-bridge reads one
    steward that was silent a while, never a new run's."""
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
        agent = await _up(tmp_path, proc, job)
        before: list[dict] = []
        await _gather(ex, reader, box, before, lambda g: any(e["kind"] == "heartbeat" for e in g))
        ex.allowed = {"reader"}                                                  # tok-A expired: no newer one
        ex.cut(agent)                                                            # its listen stream reopens: 403
        await _until(lambda: "the exchange refused its credential" in _log(tmp_path), s=60,
                     what="the steward never saw its credential refused")
        await asyncio.sleep(2.5)
        assert proc.poll() is None                                               # it waits: never ends on a 403
        before += await _events(ex, reader, box)
        _credential(home, "tok-B")                                               # the next rotation's
        os.utime(cred, (time.time() + 1, time.time() + 1))
        ex.allowed = {"reader", "tok-B"}
        await _until(lambda: f"agent {agent} goes on" in _log(tmp_path), s=30,
                     what="it never went on with the newer credential")
        after: list[dict] = []
        await _gather(ex, reader, box, after, lambda g: sum(e["kind"] == "heartbeat" for e in g) >= 2, s=30,
                      what="no heartbeat after the newer credential")
        assert {e["agent"] for e in after} == {agent}                            # the same agent
        assert min(e["seq"] for e in after) > max(e["seq"] for e in before)      # its seq goes on, never reused
        assert not any(e["kind"] == "started" for e in after)                    # no new run's `started`
        assert (await reader.call(agent, "status", {}, timeout=20))["agent"] == agent
        assert json.loads((job / "steward.up").read_text())["agent"] == agent
        assert any(h == _hash("tok-B") and not r for _, _, h, r in ex.seen)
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

@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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
        # a swarm's lead registers on while the exchange's answer may pass, until its dead-man time (RV2 finding 1):
        # 5 s here, so it gives up within the test's bound
        argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
                "--swarm", "swm-0123456789ab", "--job", "job-5xx", "--node", "0", "--dir", str(job),
                "--dead-man-s", "5", "--deadline", str(int(time.time()) + 600), "--native", "9156633", "--lead"]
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


def _named(got: list[dict]) -> list[list[str]]:
    """The names each services event in `got` lists."""
    return [[s["name"] for s in e["services"]] for e in got if e["kind"] == "services"]


@pytest.mark.slow
async def test_a_service_a_job_names_is_said_in_the_same_mailbox_with_telemetry_off(tmp_path):
    """The shipped steward with no period in counterpart.json: what its job writes in the file job.sh names for it
    comes as a `services` event, once a change, its seq between the heartbeats'; the port's listener is read from the
    kernel's tables on Linux and unknown elsewhere. The payload exits: `exit` is the last word, whatever the file
    then says."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, {"\nCRED_POLL_S = 2.0 ": "\nCRED_POLL_S = 0.2 "})
    (job / "services").mkdir()

    def name(*services: dict) -> None:
        (job / "services" / "next").write_text(json.dumps(services))
        os.replace(job / "services" / "next", job / "services" / f"{os.uname().nodename}.json")

    proc = None
    try:
        box = await maker.new_mailbox()
        proc = _start(tmp_path, home, job, box, SLURM_JOB)
        agent = await _up(tmp_path, proc, job)
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: sum(e["kind"] == "heartbeat" for e in g) >= 2, what="no heartbeats")
        assert _named(got) == []                                                 # never a file: nothing to say
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            s.listen(1)
            port = s.getsockname()[1]
            name({"name": "model", "port": port, "protocol": "http", "meta": {"queue": 0}})
            await _gather(ex, reader, box, got, lambda g: _named(g) == [["model"]], what="its service never came")
            got += await _events(ex, reader, box)
            assert _named(got) == [["model"]]                                    # said once, not at each look
        first = next(e for e in got if e["kind"] == "services")
        assert set(first) == COMMON | {"fabric_host", "services"} and first["agent"] == agent, first
        here = True if sys.platform.startswith("linux") else None
        assert first["services"] == [{"name": "model", "port": port, "protocol": "http", "ready": True,
                                      "listening": here, "loopback_only": bool(here), "meta": {"queue": 0}}], first
        name({"name": "model", "port": port}, {"name": "spoof", "port": 80, "host": "login1"})
        await _gather(ex, reader, box, got, lambda g: len(_named(g)) > 1 and "unread" in
                      [e for e in g if e["kind"] == "services"][-1], what="its change never came")
        assert _named(got)[-1] == ["model"]                                      # its own address is never its to say
        (job / "exit_code").write_text("0\n")
        name({"name": "late", "port": port})
        await _until(lambda: proc.poll() is not None, s=15, what="it did not end after reporting the exit")
        got += await _events(ex, reader, box)
        seqs = [e["seq"] for e in got if e["kind"] in ("services", "heartbeat")]
        assert len(seqs) == len(set(seqs)), seqs
        end = next(e["seq"] for e in got if e["kind"] == "exit")
        assert all(e["seq"] < end for e in got if e["kind"] == "services"), [(e["kind"], e["seq"]) for e in got]
        assert [e["kind"] for e in got[-2:]] == ["exit", "exit"]
        assert "Traceback" not in _log(tmp_path) and " WARNING " not in _log(tmp_path), _log(tmp_path)[-3000:]
    finally:
        await _close(proc, (maker, reader), ex)


@pytest.mark.slow
async def test_a_service_a_command_on_a_block_names_is_said_by_its_node(tmp_path):
    """The shipped node program of a personal block or a swarm: a command run on it, told where to name its service and
    which address others reach it by, is one event in the swarm's mailbox, and none comes after `end`."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, {"\nCRED_POLL_S = 2.0 ": "\nCRED_POLL_S = 0.2 "})
    proc = None
    try:
        box = await maker.new_mailbox()
        argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"),
                "--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "0", "--lead", "--dir", str(job),
                "--dead-man-s", "600", "--deadline", str(int(time.time()) + 600), "--mailbox", box, "--native", "4242"]
        with (tmp_path / "steward.log").open("w") as log:
            proc = subprocess.Popen(argv, env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                                    stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, cwd=str(job))
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: g != [], s=60, what="the node never started")
        agent = got[0]["counterpart"]
        name = ('echo "$HPCB_FABRIC_HOST" > told; printf \'[{"name": "store", "port": 6379}]\' > '
                '"$HPCB_SERVICES_FILE.new" && mv "$HPCB_SERVICES_FILE.new" "$HPCB_SERVICES_FILE"')
        await reader.call(agent, "run", {"session": "a", "command": f"cd '{job}' && {name}"}, timeout=20)
        await _gather(ex, reader, box, got, lambda g: _named(g) == [["store"]], what="its service never came")
        said = next(e for e in got if e["kind"] == "services")
        assert (said["agent"], said["swarm"], said["node"], said["job"]) == (agent, "swm-0123456789ab", 0, "4242"), said
        assert (job / "told").read_text() == said["fabric_host"] + "\n"           # the address its command was told
        assert (await reader.call(agent, "end", {}, timeout=20)).get("ending") is True   # (the lead's to do)
        await _until(lambda: proc.poll() is not None, s=30, what="it did not exit at end()")
        assert _named(await _events(ex, reader, box)) == []
        assert "store" not in _log(tmp_path) and "6379" not in _log(tmp_path), _log(tmp_path)[-3000:]
    finally:
        await _close(proc, (maker, reader), ex)


# ---- (8) one shared steward process per node, through job.sh's own lines (step 6) -------------------------------------

def _mini_job(tmp_path: Path, home: Path, name: str, box: str, payload: str, env: dict[str, str], *,
              host_ok: bool, bin_: Path) -> tuple[subprocess.Popen[bytes], Path]:
    """A job script made of job.sh's own steward lines (sched_jobs.steward_lines) around `payload`, run as the scheduler
    runs a job: a process group of its own (its "allocation": killing the group is the scheduler ending the job)."""
    from hpc_bridge import sched_jobs

    d = tmp_path / name
    d.mkdir()
    first, start, wait = sched_jobs.steward_lines("job-0123456789ab", box, 600, host_ok=host_ok, proxy=None)
    text = "\n".join(["#!/bin/bash", first, f'__hpcb_dir="{d}"', '__hpcb_task="${SLURM_ARRAY_TASK_ID:-}"', *start,
                      f"( {payload} )", "__hpcb_rc=$?",
                      'echo "$__hpcb_rc" > "$__hpcb_dir/exit_code${__hpcb_task:+.$__hpcb_task}"', *wait,
                      'exit "$__hpcb_rc"']) + "\n"
    (d / "job.sh").write_text(text)
    path = os.environ.get("PATH", "/usr/bin:/bin")
    proc = subprocess.Popen(["bash", str(d / "job.sh")], env={"HOME": str(home), "PATH": f"{bin_}{os.pathsep}{path}",
                                                              **env},
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    return proc, d


def _attaches(home: Path) -> list[int]:
    """The live processes running this test's node program's attach (a node process, or an attach still handing its
    request): its counterpart.py under `home` only, so another test run's never counts."""
    out = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "command="], capture_output=True, text=True).stdout
    me = str(home / ".hpc-bridge" / "counterpart" / "counterpart.py")
    return [int(ln.split()[0]) for ln in out.splitlines() if "--role steward --attach" in ln and me in ln]


@pytest.mark.slow
async def test_one_node_process_serves_every_jobs_steward_each_its_own_agent_and_end_and_hands_over(tmp_path):
    """Two array tasks and a small job on one node: ONE steward process (the first task's, which may carry it) serves
    all three, each its own agent — the array's tasks into their job's one mailbox, `task` set — and each `end()`
    cancels only its own job or task. A task's exit is reported (`exit` rc 4) and its job.sh goes on at once (the
    `steward.done` marker). Then the carrying task's job ends (its process group killed, as the scheduler kills what a
    job left): the other task's keeper starts the node's next process, which takes the agents over as the SAME agents,
    their seq going on. A service that task had named, and which went before the next process looked, is said to be
    gone: the one that said it can no longer."""
    from hpc_bridge import counterpart
    from hpc_bridge.exchange import AcademyExchange

    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "scancel").write_text(f'#!/bin/sh\necho "$*" >> "{tmp_path}/scancel.args"\n')   # notes, cancels nothing
    (bin_ / "scancel").chmod(0o755)
    ex = TapExchange()
    url = await ex.start()
    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, _ = _home(tmp_path, url, {"\nHB_S = 30.0 ": "\nHB_S = 0.5 "})
    node_home.program(node_home.root(home) / node_install.NODE_PYTHON, f'#!/bin/sh\nexec "{sys.executable}" -I "$@"\n')
    spool = home / ".hpc-bridge" / "counterpart" / "nodes" / socket.gethostname()
    procs: list[subprocess.Popen[bytes]] = []
    try:
        arr, own = await maker.new_mailbox(), await maker.new_mailbox()   # the array's record, the small job's
        a, da = _mini_job(tmp_path, home, "a", arr, "sleep 120", {"SLURM_JOB_ID": "6001", "SLURM_ARRAY_JOB_ID": "6000",
                                                                  "SLURM_ARRAY_TASK_ID": "1"}, host_ok=True, bin_=bin_)
        procs.append(a)
        await _until(lambda: (spool / "host.pid").exists(), s=60, what="the first task never started the node process")
        b, db = _mini_job(tmp_path, home, "b", arr, "sleep 120", {"SLURM_JOB_ID": "6002", "SLURM_ARRAY_JOB_ID": "6000",
                                                                  "SLURM_ARRAY_TASK_ID": "2"}, host_ok=True, bin_=bin_)
        # the small job's payload exits once its steward is up (at most 60 s): a steward made after the payload's exit
        # code was written takes that file for a requeued run's (`Steward._exit_before`) — a run job.sh never waits for
        # (no `steward.up` when its payload ended) and the scheduler reaps, its request dropped; here only the unreaped
        # job.sh would keep it "alive" (a fixed `sleep 4` lost that race under a loaded test run)
        c, dc = _mini_job(tmp_path, home, "c", own, 'for _ in $(seq 600); do [ -e "$__hpcb_dir/steward.up" ] && break; '
                          'sleep 0.1; done; exit 4', {"SLURM_JOB_ID": "5003"}, host_ok=False, bin_=bin_)
        procs += [b, c]
        await _until(lambda: all(p.exists() for p in (da / "steward.up.1", db / "steward.up.2", dc / "steward.up")),
                     s=60, what="not every job's steward registered")
        host = int((spool / "host.pid").read_text().split()[0])
        # ONE steward process on the node (the other jobs' attaches handed their requests in and left; under a loaded
        # test run one may take a moment to exit)
        await _until(lambda: _attaches(home) == [host], s=20,
                     what=f"not one steward process: {_attaches(home)} (host {host})")
        agents = {t: json.loads((d / f"steward.up{t}").read_text())["agent"]
                  for t, d in ((".1", da), (".2", db), ("", dc))}
        assert len(set(agents.values())) == 3                                    # each job its own agent
        got: list[dict] = []
        await _gather(ex, reader, arr, got, lambda g: {e["task"] for e in g if e["kind"] == "started"} == {"1", "2"},
                      what="the array's two tasks never both started")
        assert {(e["agent"], e["task"], e["job"]) for e in got if e["kind"] == "started"} == {
            (agents[".1"], "1", "6000"), (agents[".2"], "2", "6000")}
        # the small job's payload exits 4: its `exit`, and its job.sh goes on at once
        mine: list[dict] = []
        await _gather(ex, reader, own, mine, lambda g: any(e["kind"] == "exit" for e in g), s=30,
                      what="the small job's exit was never reported")
        assert next(e["rc"] for e in mine if e["kind"] == "exit") == 4
        c.wait(timeout=30)
        assert c.returncode == 4
        # end() of one task cancels that task only
        answer = await reader.call(agents[".2"], "end", {}, timeout=20)
        assert answer["cancelling"] == "6000_2", answer
        await _until(lambda: (tmp_path / "scancel.args").exists(), s=10, what="end() never ran its cancel")
        await asyncio.sleep(0.5)
        assert (tmp_path / "scancel.args").read_text() == "6000_2\n"             # its own task, nothing else
        (db / "services").mkdir()
        named = db / "services" / counterpart.metrics_name(os.uname().nodename, "2")
        named.with_name("next").write_text('[{"name": "model", "port": 8000}]')
        os.replace(named.with_name("next"), named)
        await _gather(ex, reader, arr, got, lambda g: _named(g) == [["model"]], what="task 2's service never came")
        # the carrying task's job ends: the scheduler kills what it left (its process group: keeper, node process)
        os.killpg(a.pid, 9)
        named.unlink()
        a.wait(timeout=10)
        await _until(lambda: (spool / "host.pid").exists() and int((spool / "host.pid").read_text().split()[0]) != host
                     and counterpart.pid_alive(int((spool / "host.pid").read_text().split()[0])), s=60,
                     what="no other job's keeper started the node's next process")
        # The mailbox still holds what the killed process sent after the reads above (the first read stopped once both
        # tasks had started): the second copy of each `started` (TWICE_GAP_S later, its seq) and its heartbeats. Only
        # a seq past the last one it kept (`steward.state.2`, written before each send; read once the next process
        # holds the node's lock, which the killed one let go only by exiting) is the next process's.
        kept = json.loads((db / "steward.state.2").read_text())
        assert kept["agent"] == agents[".2"] and kept["started"] is True, kept
        after: list[dict] = []
        await _gather(ex, reader, arr, after,
                      lambda g: any(e["agent"] == agents[".2"] and e["seq"] > kept["seq"] for e in g), s=60,
                      what="task 2's steward never went on under the next process")
        await _gather(ex, reader, arr, after, lambda g: _named(g)[-1:] == [[]],
                      what="its service was never said to be gone")
        # the same agent, never started again: a `started` read now is the copy of the one read before (its seq, which
        # hpc-bridge drops), never a new one
        first_start = {e["seq"] for e in got if e["agent"] == agents[".2"] and e["kind"] == "started"}
        again = [e["seq"] for e in after if e["agent"] == agents[".2"] and e["kind"] == "started"]
        assert set(again) <= first_start, (first_start, [(e["kind"], e["seq"]) for e in after
                                                         if e["agent"] == agents[".2"]])
        # it answers calls again — once the exchange has let go of the killed process's listen stream, which takes
        # (and loses) what reaches the mailbox until its listen timeout (guard_listen's caveat): a call is tried again
        answered = None
        for _ in range(12):
            with contextlib.suppress(Exception):
                answered = await reader.call(agents[".2"], "status", {}, timeout=10)
                break
        assert answered is not None and answered["cancel_id"] == "6000_2", answered
        await _until(lambda: len(_attaches(home)) == 1, s=20, what=f"not one steward process after the handover: "
                     f"{_attaches(home)}")
    finally:
        for p in procs:
            if p.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(p.pid, 9)
        for pid in _attaches(home):
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, 9)
        await _close(None, (maker, reader), ex)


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
