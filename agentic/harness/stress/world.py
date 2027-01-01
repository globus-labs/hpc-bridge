"""The machine a stress run happens on: one directory that holds a user's laptop (its state directory, its daemon's
sockets), a facility's login node (its home, its fake PBS) and Academy's exchange server, each program a real process
of this machine.

The PBS is the unit tests' own (tests/fake_sched.py), with a lock around each command, because many run at once here.
`World.schedule` is its other half: it starts a queued job by running the job script hpc-bridge submitted, and ends the
processes of a job that is deleted, as PBS does.

`World.close` ends everything and says what was still there (`left_over`): a run that leaves a process behind failed."""
from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psutil

from tests.fake_sched import FakeSched

REPO = Path(__file__).resolve().parents[3]
SITE = Path(__file__).resolve().parent / "site"
CORES = 4            # of each node
SCHEDULE_S = 0.1     # how often the scheduler looks at its queue
SHIM = "from hpc_bridge.daemon import main; main()"   # the console script `hpc-bridge`

# one fake PBS command at a time: each reads its state, changes it and writes it back
_LOCKED = ("import fcntl, os, runpy, sys; f = open(os.environ['HPCB_FAKE_SCHED'] + '.lock', 'w'); "
           "fcntl.flock(f, fcntl.LOCK_EX); sys.argv = sys.argv[1:]; runpy.run_path(sys.argv[0], run_name='__main__')")

# a login's environment and home, none of the job's; back once the command's output closes, as ssh is
_SSH = """#!/bin/sh
while [ $# -gt 0 ]; do case "$1" in -o) shift 2;; -*) shift;; *) break;; esac; done
shift
cd "$HOME" && env -i HOME="$HOME" USER=u PATH=/usr/bin:/bin TMPDIR="$TMPDIR" sh -c "$*" < /dev/null 2>&1 | cat
"""


class World:
    """One run's directory and the programs in it. `async with World() as w` starts it and ends it."""

    def __init__(self) -> None:
        # short, and not under TMPDIR: a socket's address holds about 100 bytes
        self.root = Path(os.path.realpath(tempfile.mkdtemp(prefix="hpcb-stress-", dir="/tmp")))
        self.state = self.root / "state"
        self.probe = self.root / "probe"
        self.home = self.root / "home"      # the facility's
        self.tmp = self.root / "tmp"        # the nodes'
        self.sched = FakeSched(self.root / "sched", scheduler="pbs", user="u", cores_per_node=CORES)
        for d in (self.state, self.probe, self.home, self.tmp, self.root / "laptop", self.root / "stubs"):
            d.mkdir(mode=0o700)
        # the Python a node program runs with, where the machine has none of its own (macOS's is 3.9): this one's base, as
        # `uv python find` would name one it keeps
        self.python = os.path.realpath(getattr(sys, "_base_executable", None) or sys.executable)
        self._jobs: dict[str, subprocess.Popen[bytes]] = {}
        self._ended: set[str] = set()       # the jobs whose processes were told to end
        self._exchange: subprocess.Popen[bytes] | None = None
        self._port = 0
        self._scheduling: asyncio.Task[None] | None = None

    async def __aenter__(self) -> World:
        try:
            self._lay_down()
            await self._start_exchange()
            self._scheduling = asyncio.create_task(self.schedule())
        except BaseException:
            await self.close()
            raise
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    # ---- the login node ----------------------------------------------------------------------------------------------

    def _lay_down(self) -> None:
        fake = shlex.quote(str(REPO / "tests" / "fake_sched.py"))
        for command in self.sched.bin.iterdir():
            _script(command, f"#!/bin/sh\nexec {shlex.quote(sys.executable)} -S -c {shlex.quote(_LOCKED)} {fake} "
                             f"{command.name} \"$@\"\n")
        _script(self.root / "stubs" / "uv",
                f"#!/bin/sh\n[ \"$1 $2\" = 'python find' ] && echo {shlex.quote(self.python)}\nexit 0\n")
        _script(self.root / "stubs" / "ssh", _SSH)
        (self.root / "world.json").write_text(json.dumps({
            "login_env": self.login_env(), "scratch": str(self.root / "scratch"), "cores": CORES,
            "probe": str(self.probe)}))

    def login_env(self) -> dict[str, str]:
        return {**self.sched.env(), "HOME": str(self.home), "TMPDIR": str(self.tmp),
                "PATH": f"{self.root / 'stubs'}:{self.sched.bin}:/usr/bin:/bin"}

    # ---- the user's machine ------------------------------------------------------------------------------------------

    def client_env(self, **own: str) -> dict[str, str]:
        """What an MCP host on the user's machine starts hpc-bridge with here (`own`: this client's settings). Nothing
        of the real user's: no HPC_BRIDGE_* or Globus setting, no proxy, no home."""
        env = {k: v for k, v in os.environ.items()
               if not re.match(r"(?i)(HPC_?B|GLOBUS|SSH_|.*_proxy$|PYTHON|KRB5)", k)}
        return {**env, "HOME": str(self.root / "laptop"), "TMPDIR": str(self.tmp),
                "PYTHONPATH": os.pathsep.join(map(str, (SITE, REPO / "src", REPO))),
                "HPC_BRIDGE_DAEMON": "1", "HPC_BRIDGE_DAEMON_DIR": str(self.root / "d"),
                "HPC_BRIDGE_STATE_DIR": str(self.state), "HPC_BRIDGE_REACH": "1",
                "HPC_BRIDGE_EXCHANGE_URL": f"http://127.0.0.1:{self._port}",
                "HPCB_STRESS_WORLD": str(self.root / "world.json"), **own}

    async def hpc_bridge(self, *argv: str, module: str | None = None) -> str:
        """`hpc-bridge <argv>` (or `python -m <module> <argv>`) as the user runs it in a terminal: its stdout."""
        how = ("-m", module) if module else ("-c", SHIM)
        p = await asyncio.create_subprocess_exec(
            sys.executable, *how, *argv, env=self.client_env(), stdin=subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await p.communicate()
        if p.returncode:
            raise RuntimeError(f"{module or 'hpc-bridge'} {' '.join(argv[:3])}: exit {p.returncode}: "
                               f"{err.decode(errors='replace')[-2000:]}")
        return out.decode().strip()

    def daemons(self) -> list[int]:
        """The pid of every daemon that began to serve, in order, from their log."""
        log = self.state / "daemon.log"
        return [int(p) for p in re.findall(r"daemon (\d+): serves ", log.read_text())] if log.exists() else []

    # ---- the exchange ------------------------------------------------------------------------------------------------

    async def _start_exchange(self) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self._port = s.getsockname()[1]
        config = self.root / "exchange.toml"
        config.write_text(f'host = "127.0.0.1"\nport = {self._port}\n\n[backend]\nkind = "python"\n')
        with open(self.root / "exchange.log", "wb") as log:
            self._exchange = subprocess.Popen(
                [sys.executable, "-m", "academy.exchange.cloud", "--config", str(config)], stdin=subprocess.DEVNULL,
                stdout=log, stderr=log, env={**self.client_env(), "PYTHONPATH": ""})
        end = time.monotonic() + 30
        while True:
            with contextlib.suppress(OSError):
                socket.create_connection(("127.0.0.1", self._port), 0.5).close()
                return
            if self._exchange.poll() is not None or time.monotonic() > end:
                raise RuntimeError(f"the exchange server did not start: {(self.root / 'exchange.log').read_text()}")
            await asyncio.sleep(0.05)

    # ---- the scheduler -----------------------------------------------------------------------------------------------

    @contextlib.contextmanager
    def _queue(self) -> Iterator[FakeSched]:
        with open(f"{self.sched.path}.lock", "w") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            yield self.sched

    async def schedule(self) -> None:
        while True:
            await asyncio.to_thread(self._look)
            await asyncio.sleep(SCHEDULE_S)

    def _look(self) -> None:
        with self._queue() as q:
            for jid, job in q.jobs().items():
                p = self._jobs.get(jid)
                if job["state"] == "PENDING" and p is None and job.get("via") == "qsub":
                    q.set(jid, state="RUNNING", reason="", start_time=time.time())
                    self._jobs[jid] = self._start(jid, job)
                elif p is not None and job["state"] == "CANCELLED" and jid not in self._ended:
                    self._ended.add(jid)
                    self.end(self.of_job(job), signal.SIGTERM)
                elif p is not None and job["state"] == "RUNNING" and p.poll() is not None:
                    self._ended.add(jid)
                    self.end(self.of_job(job), signal.SIGTERM)   # (a job's end is the end of what runs on its nodes)
                    q.set(jid, state="COMPLETED" if p.returncode == 0 else "FAILED", end_time=time.time())

    def _start(self, jid: str, job: dict[str, Any]) -> subprocess.Popen[bytes]:
        script = Path(job["script_path"])
        nodefile = self.root / f"nodefile.{jid}"
        nodefile.write_text("".join(f"n{jid}-{i:03}\n" for i in range(int(job["nodes"]))))
        with open(self.root / f"job.{jid}.out", "wb") as out:
            return subprocess.Popen(
                ["bash", str(script)], cwd=script.parent, stdin=subprocess.DEVNULL, stdout=out, stderr=out,
                start_new_session=True,
                env={**self.login_env(), "PBS_JOBID": f"{jid}.pbsserver", "PBS_NODEFILE": str(nodefile)})

    # ---- its processes -----------------------------------------------------------------------------------------------

    def processes(self) -> list[psutil.Process]:
        """Every process of this user that has the run's directory in its command line, its directory or its
        environment, but for this one."""
        root, found = str(self.root), []
        for p in psutil.process_iter():
            with contextlib.suppress(psutil.Error, OSError):
                if p.pid == os.getpid() or p.uids().real != os.getuid() or p.status() == psutil.STATUS_ZOMBIE:
                    continue
                if any(root in a for a in p.cmdline()) or root in _quietly(p.cwd) or root in str(_quietly(p.environ)):
                    found.append(p)
        return found

    def _others(self) -> list[psutil.Process]:
        return [p for p in self.processes() if self._exchange is None or p.pid != self._exchange.pid]

    def of_job(self, job: dict[str, Any]) -> list[psutil.Process]:
        """The node programs of a job, by the job directory their command line names, and what they run."""
        at = str(Path(job["script_path"]).parent)
        there = []
        for p in self.processes():
            with contextlib.suppress(psutil.Error):
                if any(a == at or a.startswith(f"{at}/") for a in p.cmdline()):
                    there += [p, *p.children(recursive=True)]
        return there

    @staticmethod
    def end(processes: list[psutil.Process], sig: int) -> None:
        for p in processes:
            with contextlib.suppress(psutil.Error):
                p.send_signal(sig)

    async def left_over(self, wait_s: float) -> list[str]:
        """What still runs of this run once `wait_s` has gone by for it to end by itself, each as its command line. Not
        the exchange server, which `close` ends."""
        end = time.monotonic() + wait_s
        while (there := await asyncio.to_thread(self._others)) and time.monotonic() < end:
            await asyncio.sleep(0.2)
        return [f"{p.pid} {' '.join(_quietly(p.cmdline) or ['?'])[:200]}" for p in there]

    async def close(self) -> None:
        """Everything of the run ended, by force where it did not end by itself, and its directory removed."""
        if self._scheduling is not None:
            self._scheduling.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._scheduling
        for _ in range(50):
            if not (there := await asyncio.to_thread(self.processes)):
                break
            self.end(there, signal.SIGKILL)
            await asyncio.sleep(0.1)
        for p in (self._exchange, *self._jobs.values()):
            if p is not None:
                p.wait()
        shutil.rmtree(self.root, ignore_errors=True)


def _script(path: Path, text: str) -> None:
    path.write_text(text)
    path.chmod(0o755)


def _quietly(read: Any) -> Any:
    """What `read` gives of a process, or nothing where the system does not say (it ended; it is another's)."""
    try:
        return read() or ""
    except (psutil.Error, OSError):
        return ""
