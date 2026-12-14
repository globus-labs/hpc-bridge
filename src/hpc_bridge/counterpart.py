"""The counterpart: the node program, one small program per node of a job hpc-bridge starts, run in a ROLE (vault
`Modules/counterpart.md`; `Planned/Agent swarms.md` §10).

Roles: a launch may name one on its command line (`--role`); none named reads as `swarm` (a swarm's job script names
none), and a role this build does not have refuses to start (`role_of`). The role is never in counterpart.json: that
file is one per facility home, shared by every job there. There is one role so far, `swarm`. The shared core is every
role's: the exchange client (its credential, its proxy, its bounded and guarded listen stream: `connect`,
`client_timeout`, `guard_listen`), one agent registered and run under a JSON-only Runtime (`run_agent`), each call off
the event loop (`serve`), and a message pushed to a mailbox (`push_event`).

The swarm role (swarm phase 3): the swarm's job script starts one counterpart on each of its nodes (the first one, the
lead, in the script's foreground). It is the node's shell for the agent that holds the node: it runs the agent's
commands in sessions that keep their working directory and environment, reports how they end, and keeps nothing else.
It hears a lease renewal from hpc-bridge every minute or so; when none has come for the swarm's dead-man time (or the
swarm's deadline passes), it sends its commands TERM, waits a grace, kills them and stops. The lead stopping ends the
job (the job script exits), so no command of the scheduler's runs on a compute node.

This file is shipped as it is to the facility (hpc_bridge.node_install) and run with its own venv's Python: the
standard library only at import, Academy (the exchange client) only in the functions that run on the node. `Node` is
the whole of the swarm role's behaviour and is what the tests drive; `main()` only wires it to the exchange (JSON only:
a pickled call is refused before it is read). Each call runs off the event loop (`serve`), so a long poll never holds
up a renewal. It answers calls, and pushes ONE message: at its start, its id, to the swarm's mailbox on the exchange
(`started`), so its lease is renewed without the login shape.

Commands run under bash, as run_shell's do. On a node the job reached over ssh (a login's environment), a command
still sees the job's own scheduler variables ($PBS_JOBID, $PBS_NODEFILE; Slurm's), from the job's `job.env`, so the
agent's own mpiexec works from any node. At start each counterpart writes its id into the job's directory
(`counterparts/node<i>.json`): hpc-bridge's second path, over the login shape (`swarm_nodes._discover`). Either way it
takes the id once that counterpart answers, itself, that it is that node.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any

SOCK_READ_S = 60.0       # an exchange stream silent this long is dead (the hosted exchange pings every 15 s)

# ---- the swarm role's ----
GRACE_S = 120.0           # between the TERM of a wind-down and the kill
TAIL_CHARS = 8000         # a command's output is returned cut to its last this many characters
WORK_MARKER = "HPCB_SWARM_WORK"   # every command runs with it: "<counterpart id>/<session>"
SESSION = re.compile(r"^[A-Za-z0-9_-]{1,64}$")   # a session id: a plain name (run_shell's own rule)
_OWN_VARS = ("HPCB_COUNTERPART_",)   # the counterpart's own settings: never a command's
_SIGNALS = {"TERM": signal.SIGTERM, "INT": signal.SIGINT, "USR1": signal.SIGUSR1, "USR2": signal.SIGUSR2,
            "HUP": signal.SIGHUP, "CONT": signal.SIGCONT, "KILL": signal.SIGKILL}
# never kept in a session's env file: the shell's own, and the marker (set afresh for each command)
_SKIP_ENV = "PWD|OLDPWD|SHLVL|_|SHELLOPTS|BASHOPTS|BASH_*|" + WORK_MARKER
# the job's own scheduler variables (job.env, written by the job script): the only names read from that file
JOB_VARS = ("PBS_JOBID", "PBS_NODEFILE", "SLURM_JOB_ID", "SLURM_JOBID", "SLURM_JOB_NODELIST", "SLURM_NODELIST",
            "SLURM_JOB_NUM_NODES", "SLURM_NNODES")


# ================================================================================================================
# The swarm role: the node's shell for the agent that holds it, under a lease (`Node`)
# ================================================================================================================


class _Command:
    def __init__(self, ticket: str, session: str, request: str | None, proc: subprocess.Popen[bytes], out: str):
        self.ticket, self.session, self.request, self.proc, self.out = ticket, session, request, proc, out
        self.killed = False
        self.gone = False     # its process group was seen gone: never probed or signalled again (a pid is reused)


class Node:
    """One node's counterpart. `act(action, args)` is every call the exchange delivers (JSON in, JSON out);
    `tick()` is its own timer (the deadline, the dead-man switch)."""

    def __init__(self, *, swarm_id: str, job_id: str, node: int, dir: str, dead_man_s: float,  # noqa: A002
                 deadline: float, native: str, scheduler: str = "pbs", lead: bool = False, host: str = "",
                 proxy: str | None = None, clock: Callable[[], float] = time.time, grace_s: float = GRACE_S,
                 mailbox: str | None = None) -> None:
        self.id = str(uuid.uuid4())
        self.mailbox = mailbox   # the swarm's own, on the exchange: its one "started" message goes there (`started`)
        self.swarm_id, self.job_id, self.node, self.dir = swarm_id, job_id, int(node), dir
        self.dead_man_s, self.deadline = float(dead_man_s), float(deadline)
        self.native, self.scheduler, self.lead, self.host = native, scheduler, bool(lead), host
        self.proxy = proxy   # for the counterpart's own traffic to the exchange only
        self.own_env_keys: set[str] = set()   # variables main() set for its own client: never a command's
        self.clock = clock
        self.grace_s = float(grace_s)
        self.last_heard = clock()
        self.began = self.last_heard   # when it came up, seconds into its job: the start hpc-bridge bills from until
        #                                it reads the scheduler's own (`started`)
        self.stopped = False
        self.winding: tuple[str, float] | None = None   # (why, when the TERM went out)
        self.started_late = self.last_heard >= self.deadline   # it came up past the swarm's deadline
        self.commands: dict[str, _Command] = {}
        self.requests: dict[str, str] = {}
        self.n = 0
        self._lock = threading.RLock()   # calls run in threads (serve), the timer too: one at a time on the state

    # ---- its start ------------------------------------------------------------------------------------------------
    def announce(self) -> None:
        """Up: its id written where hpc-bridge reads it (`_record`); one started past the deadline stops at once."""
        self._record()
        if self.started_late:
            with self._lock:
                self._stop()

    def started(self) -> dict[str, Any]:
        """Its one message to the swarm's mailbox: who it is, so hpc-bridge renews its lease with no login shape. In
        the shape of an earlier build's `started` event, so an earlier server's collector reads it too."""
        return {"kind": "started", "swarm": self.swarm_id, "job": self.job_id, "node": self.node, "host": self.host,
                "counterpart": self.id, "lead": self.lead, "seq": 1, "began": self.began}

    def _record(self) -> None:
        """This counterpart's id in the job's directory (counterparts/node<i>.json): how hpc-bridge learns it."""
        try:
            d = os.path.join(self.dir, "counterparts")
            os.makedirs(d, exist_ok=True)
            path = os.path.join(d, f"node{self.node}.json")
            with open(path + ".new", "w") as fh:
                fh.write(json.dumps({"node": self.node, "host": self.host, "counterpart": self.id,
                                     "lead": self.lead, "began": self.began}) + "\n")
            os.replace(path + ".new", path)
        except OSError:
            pass

    # ---- the session shell --------------------------------------------------------------------------------------
    def _session_dir(self, session: str) -> str:
        d = os.path.join(self.dir, f"node{self.node}", session)
        os.makedirs(d, exist_ok=True)
        return d

    def _job_vars(self) -> dict[str, str]:
        """The job's own scheduler variables, from the job script's job.env (only the names in JOB_VARS)."""
        got: dict[str, str] = {}
        try:
            with open(os.path.join(self.dir, "job.env")) as fh:
                for line in fh:
                    k, eq, v = line.rstrip("\n").partition("=")
                    if eq and k in JOB_VARS and v:
                        got[k] = v
        except OSError:
            pass
        return got

    def _env(self, session: str) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(_OWN_VARS) and k not in self.own_env_keys}
        env.update(self._job_vars())
        env[WORK_MARKER] = f"{self.id}/{session}"
        return env

    def _run(self, session: str, command: str, request: str | None) -> dict[str, Any]:
        if request and request in self.requests:
            return {"ticket": self.requests[request]}
        busy = next((c.ticket for c in self.commands.values() if c.session == session and c.proc.poll() is None), None)
        if busy is not None:   # one command at a time in a session: two would race on its cwd and env files
            return {"refused": "busy", "ticket": busy}
        sd = self._session_dir(session)
        self.n += 1
        ticket = str(self.n)
        cmd_file = os.path.join(sd, f"{ticket}.sh")
        with open(cmd_file, "w") as fh:
            fh.write(command + "\n")
        out = os.path.join(sd, f"{ticket}.out")
        # under bash, as run_shell's commands; the session's env kept one `export NAME=<%q>` line per variable (a
        # multi-line value stays one line), in a known shell state whatever the command left (IFS, set -eu)
        wrapper = (
            f'cd "$(cat {_q(sd)}/cwd 2>/dev/null || echo {_q(self.dir)})" 2>/dev/null || cd {_q(self.dir)}; '
            f'[ -f {_q(sd)}/env ] && . {_q(sd)}/env; '
            f'. {_q(cmd_file)}; __hpcb_rc=$?; '
            "set +eu; IFS=$' \\t\\n'; "
            f'pwd > {_q(sd)}/cwd.new && mv {_q(sd)}/cwd.new {_q(sd)}/cwd; '
            f'for __hpcb_n in $(compgen -A export); do case "$__hpcb_n" in {_SKIP_ENV}) continue;; esac; '
            f'printf "export %s=%q\\n" "$__hpcb_n" "${{!__hpcb_n}}"; done > {_q(sd)}/env.new && '
            f'mv {_q(sd)}/env.new {_q(sd)}/env; '
            'exit $__hpcb_rc')
        with open(out, "wb") as fh:
            proc = subprocess.Popen([shutil.which("bash") or "/bin/bash", "-c", wrapper], stdin=subprocess.DEVNULL,
                                    stdout=fh, stderr=subprocess.STDOUT, env=self._env(session),
                                    start_new_session=True)
        self.commands[ticket] = _Command(ticket, session, request, proc, out)
        if request:
            self.requests[request] = ticket
        return {"ticket": ticket}

    def _tail(self, c: _Command) -> tuple[str, bool]:
        try:
            size = os.path.getsize(c.out)
            with open(c.out, "rb") as fh:
                if size > TAIL_CHARS:
                    fh.seek(size - TAIL_CHARS)
                data = fh.read()
        except OSError:
            return "", False
        return data.decode("utf-8", "replace"), size > TAIL_CHARS

    def _poll(self, ticket: str, wait_s: float) -> dict[str, Any]:
        """A command's state, waiting up to `wait_s` for its exit — the wait OUTSIDE the lock, so a renewal or the
        timer is never held up by it."""
        with self._lock:
            c = self.commands.get(str(ticket))
        if c is None:
            return {"refused": f"no command {ticket!r} on this node"}
        try:
            c.proc.wait(timeout=max(0.0, min(float(wait_s or 0), 60.0)))
        except subprocess.TimeoutExpired:
            pass
        with self._lock:
            rc = c.proc.poll()
            tail, cut = self._tail(c)
            state = "running" if rc is None else ("killed" if c.killed else "exited")
            running = self.running()   # the node's own count (every session's): never this one command's end
        return {"ticket": c.ticket, "session": c.session, "request": c.request, "state": state, "rc": rc,
                "tail": tail, "truncated": cut, "running": running}

    # ---- the node's work: its commands' process groups, and what they detached (Linux: by the marker) ------------
    def _groups(self, session: str | None = None) -> list[_Command]:
        """The commands (of `session`, or every one) whose process group still has a process. A group once seen gone
        is never probed again: its pid may since be another process's."""
        live = []
        for c in self.commands.values():
            if c.gone or (session is not None and c.session != session):
                continue
            c.proc.poll()
            try:
                os.killpg(c.proc.pid, 0)
            except (ProcessLookupError, PermissionError):
                c.gone = True
                continue
            live.append(c)
        return live

    def _marked(self, session: str | None = None) -> list[int]:
        """The processes carrying this counterpart's marker (of `session`) outside its commands' live groups: what a
        command detached with setsid. Read through /proc (Linux); none elsewhere. Never anything by uid alone."""
        prefix = f"{WORK_MARKER}={self.id}/".encode()
        exact = f"{WORK_MARKER}={self.id}/{session}".encode() if session is not None else None
        groups = {c.proc.pid for c in self._groups()}
        try:
            pids = [int(p) for p in os.listdir("/proc") if p.isdigit()]
        except OSError:
            return []
        found = []
        for pid in pids:
            if pid == os.getpid():
                continue
            try:
                with open(f"/proc/{pid}/environ", "rb") as fh:
                    env = fh.read().split(b"\0")
                pgid = os.getpgid(pid)
            except OSError:
                continue
            if any((e == exact) if exact is not None else e.startswith(prefix) for e in env) and pgid not in groups:
                found.append(pid)
        return found

    def _signal(self, sig: int, session: str | None = None) -> int:
        n = 0
        for c in self._groups(session):
            try:
                os.killpg(c.proc.pid, sig)
                n += 1
            except OSError:
                pass
            if sig == signal.SIGKILL:
                c.killed = c.killed or c.proc.poll() is None
        for pid in self._marked(session):
            try:
                os.kill(pid, sig)
                n += 1
            except OSError:
                pass
        return n

    def _reset(self, session: str | None) -> dict[str, Any]:
        live = [c for c in self.commands.values() if (session is None or c.session == session)
                and c.proc.poll() is None]
        killed = self._signal(signal.SIGKILL, session)
        for c in live:
            c.killed = True
            try:
                c.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        sessions = {c.session for c in self.commands.values()} if session is None else {session}
        for s in sessions:
            for name in ("cwd", "env"):
                try:
                    os.remove(os.path.join(self.dir, f"node{self.node}", s, name))
                except OSError:
                    pass
        return {"reset": sorted(sessions), "killed": killed}

    def running(self) -> int:
        return len(self._groups()) + len(self._marked())

    # ---- the lease, the deadline, the dead-man switch -------------------------------------------------------------
    def _wind_down(self, why: str, now: float) -> None:
        if self.winding is None:
            self.winding = (why, now)
            self._signal(signal.SIGTERM)
        elif now - self.winding[1] >= self.grace_s:
            self._stop()

    def _stop(self) -> None:
        """Its commands killed, and it stops (`main()` exits; the lead's exit ends the job)."""
        if self.stopped:
            return
        self._reset(None)
        self.stopped = True

    def tick(self, now: float | None = None) -> None:
        with self._lock:
            self._tick(now)

    def _tick(self, now: float | None) -> None:
        if self.stopped:
            return
        t = self.clock() if now is None else now
        if self.started_late:
            self._stop()
            return
        if self.winding is not None:
            self._wind_down(self.winding[0], t)
        elif t >= self.deadline:
            self._wind_down("deadline", t)
        elif t - self.last_heard >= self.dead_man_s:
            self._wind_down("dead_man", t)

    # ---- the actions --------------------------------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        now = self.clock()
        sessions: dict[str, dict[str, list[str]]] = {}
        for c in self.commands.values():
            s = sessions.setdefault(c.session, {"running": []})
            if c.proc.poll() is None:
                s["running"].append(c.ticket)
        return {"node": self.node, "host": self.host, "lead": self.lead, "swarm": self.swarm_id,
                "lease_left_s": round(self.last_heard + self.dead_man_s - now, 3), "running": self.running(),
                "sessions": sessions, "stopped": self.stopped, "winding": self.winding[0] if self.winding else None}

    def act(self, action: Any, args: Any) -> dict[str, Any]:
        """Every call the exchange delivers: JSON in, JSON out. An unknown action, or arguments that are not an
        object, are refused."""
        if not isinstance(args, dict):
            return {"refused": "arguments must be a JSON object"}
        try:
            if action == "poll":       # waits outside the lock (_poll)
                return self._poll(str(args.get("ticket")), float(args.get("wait_s") or 0))
            with self._lock:
                return self._act(str(action), args)
        except (TypeError, ValueError, KeyError) as exc:
            return {"refused": f"{type(exc).__name__}: {exc}"[:300]}

    @staticmethod
    def _session_of(a: dict[str, Any]) -> str | None:
        """The call's session: None when it names none; ValueError when it is not a plain name (never a path)."""
        s = a.get("session")
        if s is None or s == "":
            return None
        if not isinstance(s, str) or not SESSION.match(s):
            raise ValueError(f"session {s!r} is not a plain name (letters, digits, - and _; at most 64)")
        return s

    def _act(self, action: str, a: dict[str, Any]) -> dict[str, Any]:
        if action == "status":
            return self.status()
        if action == "renew":
            if self.stopped or self.winding is not None:
                return {"refused": "this counterpart is stopping", "stopped": self.stopped}
            self.last_heard = self.clock()          # its own clock: never the caller's times
            return {"lease_until": self.last_heard + self.dead_man_s, "running": self.running()}
        if action == "run":
            if self.stopped or self.winding is not None:
                return {"refused": "this counterpart is stopping: no new command"}
            session, command = self._session_of(a), a.get("command")
            if session is None or not isinstance(command, str) or not command.strip():
                return {"refused": "run needs a session and a command"}
            request = a.get("request")
            return self._run(session, command, str(request) if request else None)
        if action == "signal":
            sig = _SIGNALS.get(str(a.get("sig") or "TERM").upper().removeprefix("SIG"))
            if sig is None:
                return {"refused": f"signal {a.get('sig')!r} is not one of {sorted(_SIGNALS)}"}
            return {"signalled": self._signal(sig, self._session_of(a))}
        if action == "reset":
            return self._reset(self._session_of(a))
        if action == "end":
            if not self.lead:
                return {"refused": "only the lead counterpart (node 0) ends the job"}
            self._stop()
            return {"ending": True, "job": self.native}
        return {"refused": f"no action {action!r}"}


def _q(s: str) -> str:
    return "'" + s.replace("'", "'\\''") + "'"


def parse_args(argv: list[str]) -> dict[str, Any]:
    """The swarm role's settings, as its job script passes them (after the role: `role_of`): `Node`'s arguments."""
    p = argparse.ArgumentParser(prog="counterpart.py")
    p.add_argument("--swarm", required=True)
    p.add_argument("--job", required=True)
    p.add_argument("--node", type=int, required=True)
    p.add_argument("--dir", required=True)
    p.add_argument("--dead-man-s", type=float, required=True)
    p.add_argument("--deadline", type=float, required=True)
    p.add_argument("--mailbox")   # the swarm's own; every build's job.sh passes it (an earlier counterpart requires it)
    p.add_argument("--native", required=True)
    p.add_argument("--scheduler", default="pbs")
    p.add_argument("--lead", action="store_true")
    a = p.parse_args(argv)
    return {"swarm_id": a.swarm, "job_id": a.job, "node": a.node, "dir": a.dir, "dead_man_s": a.dead_man_s,
            "deadline": a.deadline, "native": a.native, "scheduler": a.scheduler, "lead": a.lead,
            "mailbox": a.mailbox}


# ================================================================================================================
# The shared core: every role's
# ================================================================================================================

async def serve(node: Node, action: Any, args: Any) -> dict[str, Any]:
    """One call the exchange delivered, run in a thread off the event loop: a poll that waits 20 s never holds up a
    renewal or the timer (the node's state is under its lock)."""
    return await asyncio.to_thread(node.act, action, args)


# ---- the credential (A7): a private file, never an environment variable or an argument -----------------------------

def read_credential(path: str) -> str | None:
    """The exchange token in a 0600 file of the user's own; None when it is missing, or anyone else could read it."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO) or st.st_uid != os.getuid():
        return None
    with open(path) as fh:
        return fh.read().strip() or None


def write_secret(rel: str, text: str) -> dict[str, str]:
    """Write `text` to ~/`rel`: its directory 0700, the file 0600 (sent to the login node as a function task, so the
    text is in no shell's command line). Returns where, never the text. Self-contained — its import inside — because
    it is sent as its SOURCE (hpc_bridge.runner.GlobusRunner.submit_function), the text as its argument: the endpoint
    has no hpc_bridge to import it from."""
    import os

    path = os.path.join(os.path.expanduser("~"), rel)
    d = os.path.dirname(path)
    os.makedirs(d, mode=0o700, exist_ok=True)
    os.chmod(d, 0o700)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, (text.strip() + "\n").encode())
    finally:
        os.close(fd)
    return {"path": path, "mode": "0600"}


# ---- the exchange's listen stream, guarded against a cut or a stall (both ends: here and hpc_bridge.exchange) -------

def client_timeout() -> Any:
    """The exchange client's timeout: Academy's own default (no total, 30 s to connect) plus a bound on each read
    (SOCK_READ_S). Without it a half-open stream — a laptop's sleep, a proxy or NAT dropping its state silently —
    sends nothing more and raises nothing, and Academy's listen waits forever; the hosted exchange pings every 15 s, so
    a live stream never trips it, and Academy's other calls answer promptly. Passed to HttpExchangeFactory (public since
    academy#403; kept when its session is rebuilt after re-authentication). Read at call time: a test lowers it."""
    import aiohttp

    return aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=SOCK_READ_S)


def guard_listen() -> None:
    """A STOPGAP for academy-agents/academy#421: drop it once Academy reconnects a cut or stalled stream itself.

    Two ways the hosted exchange's listen stream (SSE) dies under a live client, and Academy 1.0.0's
    `HttpExchangeTransport.listen` lets either escape (its #449 retries only OPENING the request), so the client's
    listener dies and a Runtime shuts its agent down — live on Aurora (2026-12-03) the lead counterpart exited after
    92 s and its job ended:
    - a CUT mid-body (a reset or an early close: on Aurora direct, on Crux through the ALCF proxy, from a laptop):
      `aiohttp.ClientPayloadError`, which aiohttp raises for every cut while a body is read;
    - a STALL (a half-open stream: open, silent, no error): `aiohttp.SocketTimeoutError` once a read waits past
      `client_timeout()`'s SOCK_READ_S (with no read bound, Academy's own default, it waited forever).
    Guarded, either logs one line and Academy's own listen starts again after the stream's reconnect delay
    (`_retry_time_ms`, the wait its listen already makes when a stream ends cleanly). Only those two aiohttp types (not
    TimeoutError at large, nor ServerTimeoutError, which a connect timeout is too): what goes wrong while OPENING the
    stream (a connection lost before the response, a connect timeout) is Academy's own to retry. Anything else still
    propagates.

    It keeps the listener alive; it cannot bring back what the cut took. When a proxy cuts the stream, the exchange's
    end of the old one can go on taking messages until its listen timeout (60 s), and those are lost: a call then
    times out (and is sent again), a renewal repeats on the next tick.

    No retry count: an exchange that only ever cuts brings a counterpart no renewals, and its dead-man time ends the
    job; hpc-bridge stops renewing a swarm it has not heard for that long. Patched once per process."""
    import contextlib
    import logging

    import aiohttp
    from academy.exchange.cloud.client import HttpExchangeTransport

    listen = HttpExchangeTransport.listen
    if getattr(listen, "hpcb_guarded", False):
        return
    log = logging.getLogger("hpc_bridge.exchange")

    async def guarded(self: Any, timeout: float | None = None) -> Any:
        while True:
            try:
                async with contextlib.aclosing(listen(self, timeout)) as stream:
                    async for message in stream:
                        yield message
                return
            except (aiohttp.ClientPayloadError, aiohttp.SocketTimeoutError) as exc:
                how = "stalled" if isinstance(exc, aiohttp.SocketTimeoutError) else "was cut"
                log.warning("hpc-bridge: the exchange's listen stream of %s %s (%s); listening again (academy#421)",
                            self.mailbox_id, how, exc)
                await asyncio.sleep(self._retry_time_ms / 1000)

    guarded.hpcb_guarded = True   # type: ignore[attr-defined]
    HttpExchangeTransport.listen = guarded   # type: ignore[method-assign]


# ---- on the node: the Academy wiring (every role's) -----------------------------------------------------------------
# These run on the facility, with academy installed (the tests run them only through the shipped file: `main()`).

HOME = os.path.join(os.path.expanduser("~"), ".hpc-bridge", "counterpart")


def read_config() -> dict[str, Any]:   # pragma: no cover
    """counterpart.json, as the install wrote it (hpc_bridge.node_install): the exchange, and the facility's proxy."""
    with open(os.path.join(HOME, "counterpart.json")) as fh:
        cfg: dict[str, Any] = json.load(fh)
    return cfg


def connect(cfg: dict[str, Any]) -> tuple[Any, set[str]]:   # pragma: no cover
    """The exchange client's factory for counterpart.json's exchange: the credential its bearer token (none: an
    exchange with no auth), each read bounded (`client_timeout`). The facility's proxy is set for the counterpart's
    own traffic (A8): returned are the variables it set, which a command never gets (`Node.own_env_keys`)."""
    from academy.exchange.cloud.client import HttpExchangeFactory

    headers: dict[str, str] = {}
    cred = os.environ.get("HPCB_COUNTERPART_CRED") or os.path.join(HOME, "credential")
    if (tok := read_credential(cred)) is not None:
        headers["Authorization"] = f"Bearer {tok}"
    added = set()
    for k in ("HTTPS_PROXY", "https_proxy"):   # the counterpart's own traffic (A8); commands never get it
        if cfg.get("proxy") and k not in os.environ:
            os.environ[k] = cfg["proxy"]
            added.add(k)
    return HttpExchangeFactory(cfg["exchange"], additional_headers=headers, client_timeout=client_timeout()), added


async def push_event(agent: Any, mailbox: str, event: dict[str, Any]) -> None:   # pragma: no cover
    """One message from `agent` (a running Academy agent) to `mailbox` on the exchange: `event`, as an `event` action,
    sent and waited on at most 10 s, its answer never read. One that fails is dropped (the swarm role's one `started`:
    hpc-bridge reads the job's directory as the second path)."""
    from academy.identifier import AgentId
    from academy.message import ActionRequest, Message
    from academy.serialize import SerializationStrategy

    try:
        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        hello = ActionRequest(action="event", pargs=(event,), serialization=SerializationStrategy.JSON,
                              kind="action-request")
        sent = agent.agent_exchange_client.send(Message.create(agent.agent_id, box, hello))
        await asyncio.wait_for(sent, 10)
    except Exception:  # noqa: BLE001 - not heard this way: hpc-bridge reads the job's directory
        pass


def run_agent(factory: Any, agent: Any, name: str) -> None:   # pragma: no cover
    """Register `agent` (an Academy Agent class) on the exchange as `name` and run it until it shuts down: JSON only
    (A1: a pickled call is refused before it is read), its listen stream guarded (`guard_listen`)."""
    from academy.runtime import Runtime, RuntimeConfig
    from academy.serialize import SerializationStrategy

    JSON = SerializationStrategy.JSON

    async def run() -> None:
        uc = await factory.create_user_client(start_listener=False)
        try:
            reg = await uc.register_agent(agent, name=name)
        finally:
            await uc.close()
        cfg_rt = RuntimeConfig(allowed_deserializers={JSON}, default_serializer=JSON)
        await Runtime(agent(), exchange_factory=factory, registration=reg, config=cfg_rt).run_until_complete()

    guard_listen()
    asyncio.run(run())


# ---- on the node: the swarm role's agent ----------------------------------------------------------------------------

def swarm_agent(node: Node) -> Any:   # pragma: no cover
    """The swarm role's Academy agent class: every call goes to `node` (`serve`); its clock takes the agent's id,
    announces it, pushes its one `started` message to the swarm's mailbox, then ticks every second (in a thread) until
    the node stops."""
    from academy.agent import Agent, action, loop

    class Counterpart(Agent):
        @action
        async def call(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
            return await serve(node, name, args)

        @loop
        async def clock(self, shutdown: asyncio.Event) -> None:
            node.id = str(self.agent_id.uid)
            node.announce()
            if node.mailbox:   # ONE message, sent and not waited on; the job's directory is the second path
                await push_event(self, node.mailbox, node.started())
            while not shutdown.is_set() and not node.stopped:
                await asyncio.to_thread(node.tick)
                try:
                    await asyncio.wait_for(shutdown.wait(), 1.0)
                except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                    pass
            self.agent_shutdown()

    return Counterpart


def run_swarm(argv: list[str]) -> None:   # pragma: no cover
    """The swarm role: its settings (`parse_args`), its exchange client, its `Node`, run as `hpcb-<swarm>-<node>`."""
    import socket

    kw = parse_args(argv)
    cfg = read_config()
    factory, added = connect(cfg)
    node = Node(**kw, host=socket.gethostname(), proxy=cfg.get("proxy"))
    node.own_env_keys = added
    run_agent(factory, swarm_agent(node), f"hpcb-{kw['swarm_id']}-{kw['node']}")


# ---- the role, and main --------------------------------------------------------------------------------------------

ROLES = {"swarm": run_swarm}   # each role this build has, and how it starts


def role_of(argv: list[str]) -> tuple[str, list[str]]:
    """The role this launch names (`--role`), and the rest of its arguments: the role's own, ids and paths, for its
    parser. None named reads as `swarm` (a swarm's job script names none). A role this build does not have refuses to
    start: argparse's error, saying so, and exit status 2 — before counterpart.json or the credential is read."""
    p = argparse.ArgumentParser(prog="counterpart.py", add_help=False, allow_abbrev=False)
    p.add_argument("--role", default="swarm")
    a, rest = p.parse_known_args(argv)
    if a.role not in ROLES:
        p.error(f"no role {a.role!r} in this counterpart (its roles: {', '.join(ROLES)}): it does not start")
    return str(a.role), rest


def main(argv: list[str] | None = None) -> int:   # pragma: no cover - runs on the facility, with academy installed
    role, rest = role_of(list(argv) if argv is not None else __import__("sys").argv[1:])
    ROLES[role](rest)
    return 0


if __name__ == "__main__":   # pragma: no cover
    raise SystemExit(main())
