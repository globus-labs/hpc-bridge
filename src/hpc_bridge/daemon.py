"""The local daemon: one hpc-bridge session for every client of this user on this machine, and the shim each client
starts in place of a server of its own (vault `Modules/daemon.md`).

What it is: an MCP host starts `hpc-bridge` once per client. That process is now a shim (`shim`): it finds the daemon
or starts it, says who it is in one line (`hello`), and from then on passes the host's MCP messages through as they
are. The daemon (`Daemon`) owns one `core.Core` and serves each shim as a client of its own (`server.build_server` on
the shared Core): its own tools, ceiling, proposals and yeses.

How they meet: at `<base>/<state>-<settings>/d.sock` (`Place`), a directory only this user can enter. Two locks order
their lives. `daemon.lock` in the state dir is held by the one shim that starts a daemon, so many shims at once start
one. The lock on the socket's directory is the daemon's for as long as its process runs, however it ends, so a socket
that does not answer is only ever cleared away once its daemon is known to be gone.

When it ends: with no client and nothing left to look after (`Core.obligations`) for IDLE_EXIT_S; at once then if a
client of another version has connected meanwhile; on `hpc-bridge daemon stop`; on SIGTERM. Never because a client left.

Where no daemon can serve (Windows, HPC_BRIDGE_DAEMON=0, a state dir on a network filesystem, …: `NoDaemon`), the
client's process is the server itself, as it was before there was a daemon. This module imports the standard library,
`config` and `state` alone until it serves: a hundred shims at once must be light.
"""
from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import json
import logging
import os
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from . import config, state

if TYPE_CHECKING:
    from anyio import AsyncFile

    from .core import Core

WIRE_VERSION = 1       # of what follows the hello and its answer; the two lines themselves only ever gain fields
START_S = 20.0         # the most a shim waits for a daemon; then it is a server itself, still within a host's 30 s
BIRTH_S = 60.0         # …and for one it has started, which first binds the facility HPC_BRIDGE_MACHINE names
STARTS = 2             # the most it starts: one that ends as soon as it listens would do so again
HELLO_S = 10.0         # what the daemon gives a connection to say its hello
IDLE_EXIT_S = 300.0    # a daemon with no client and nothing to look after goes on this long (HPC_BRIDGE_DAEMON_IDLE_S)
LOOK_S = 5.0           # how often it asks itself whether it may end…
BLOCKS_LOOK_S = 60.0   # …and, with no client, the scheduler about the session's own blocks (`Core.look_at_blocks`)
POLL_S = 0.05          # between two tries of a shim that waits
LEAVE_S = 5.0          # what a leaving client's calls, and a leaving daemon's clients, are given to unwind
PATH_MAX = 96          # bytes of the socket's path: macOS takes 103, Linux 107
LINE_MAX = 64 * 2**20  # bytes of one MCP message
LOG_MAX = 2**20        # bytes of daemon.log at which the next daemon starts a new one


class NoDaemon(Exception):
    """No daemon can serve this client, and why: its process is the server itself."""


class Refused(Exception):
    """The daemon that runs cannot serve this client, and why. A second server beside it would share its state and not
    its session, so there is none: the client is told."""


# ---- where they meet -------------------------------------------------------------------------------------------------

def _digest(value: str, length: int) -> str:
    return hashlib.sha256(value.encode("utf-8", "surrogateescape")).hexdigest()[:length]


def _base() -> Path:
    """The directory of this user's daemons: `hpcb-<uid>` in /tmp, short enough for a socket and the same for every
    client (XDG_RUNTIME_DIR and TMPDIR are not). HPC_BRIDGE_DAEMON_DIR names another."""
    base = Path(config.daemon_dir() or f"/tmp/hpcb-{os.getuid()}")  # noqa: S108 - checked: `Place.check`
    return Path(os.path.realpath(base.parent)) / base.name


@dataclass(frozen=True)
class Place:
    """Where the daemon of one state dir and one set of settings is met: `dir`, named by a digest of each."""

    dir: Path

    @classmethod
    def here(cls) -> Place:
        return cls(_base() / f"{cls.state_key()}-{_digest(json.dumps(config.session_settings(), sort_keys=True), 12)}")

    @staticmethod
    def state_key() -> str:
        return _digest(os.path.realpath(state._state_dir()), 8)

    @classmethod
    def all(cls) -> list[Place]:
        """Every one of this state dir, whatever the settings of the clients that started it."""
        return [cls(d) for d in sorted(_base().glob(f"{cls.state_key()}-*"))]

    @property
    def sock(self) -> Path:
        return self.dir / "d.sock"

    def make(self) -> None:
        """The directory of all daemons, then this one's in it, each this user's alone from the start. Raises NoDaemon
        where something else is there, before anything is made in it: a link that another user planted leads away."""
        for d in (self.dir.parent, self.dir):
            with contextlib.suppress(FileExistsError):
                d.mkdir(mode=0o700)
            _only_ours(d, stat.S_ISDIR, "directory")

    def check(self) -> None:
        """Raise NoDaemon unless both directories are this user's alone, with no parent another user could swap them
        under, and the path fits a socket address. Before every bind and connect."""
        if len(os.fsencode(self.sock)) > PATH_MAX:
            raise NoDaemon(f"{self.sock} is too long for a socket's path (at most {PATH_MAX} bytes)")
        for d in (self.dir.parent, self.dir):
            _only_ours(d, stat.S_ISDIR, "directory")
        if (why := config._unsafe_parent(str(self.dir))) is not None:
            raise NoDaemon(f"{self.dir} {why}")

    def alive(self) -> bool:
        """Whether a daemon's process still runs here, answering or not: it holds the directory's lock to its end."""
        try:
            fd = os.open(self.dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError:   # no such directory of ours
            return False
        try:
            state._try_lock(fd, shared=True)   # (another that looks is no daemon)
            return False
        except BlockingIOError:
            return True
        finally:
            os.close(fd)

    def held_by(self, fd: int) -> bool:
        """Whether the directory is still the one `fd` is open on: neither removed, nor another daemon's by now."""
        try:
            return os.path.samestat(os.lstat(self.dir), os.fstat(fd))
        except OSError:
            return False


def _only_ours(path: Path, is_kind: Any, kind: str) -> None:
    """Raise NoDaemon unless `path` itself — never what a link there leads to — is a `kind` of this user's that nobody
    else can use."""
    st = os.lstat(path)
    if stat.S_ISLNK(st.st_mode):
        raise NoDaemon(f"{path} is a symlink")
    if not is_kind(st.st_mode):
        raise NoDaemon(f"{path} is not a {kind}")
    if st.st_uid != os.getuid():
        raise NoDaemon(f"{path} belongs to another user")
    if st.st_mode & 0o077:
        raise NoDaemon(f"{path} is open to other users (mode {stat.S_IMODE(st.st_mode):04o}): remove it, or take their "
                       "access away")


# ---- the two lines before MCP ----------------------------------------------------------------------------------------

@functools.cache
def code_hash() -> str:
    """This installation's code: a digest of every file of the package, its scripts and its catalog too."""
    root, digest = Path(__file__).resolve().parent, hashlib.sha256()
    for path in sorted(p for p in root.rglob("*") if "__pycache__" not in p.parts and p.is_file()):
        digest.update(str(path.relative_to(root)).encode() + b"\0" + path.read_bytes() + b"\0")
    return digest.hexdigest()[:16]


def _hello(**more: Any) -> dict[str, Any]:
    """The first line on every connection: who connects. `token` is kept for the tokens to come."""
    try:
        cwd = os.getcwd()
    except OSError:   # (the directory was removed)
        cwd = ""
    return {"wire_version": WIRE_VERSION, "code_hash": code_hash(), "reach": config.reach(),
            "envelope_max": config.env("HPC_BRIDGE_ENVELOPE_MAX"), "instructions": not config.omit_instructions(),
            "cwd": cwd, "token": None, **more}


def _line(said: Mapping[str, Any]) -> bytes:
    return json.dumps(said).encode() + b"\n"


@dataclass
class Link:
    """A connection the daemon has answered: `ack` its answer, `rest` what came behind it."""

    sock: socket.socket
    ack: dict[str, Any]
    rest: bytes


def _ask(place: Place, hello: Mapping[str, Any], until: float) -> Link | None:
    """Connect and say `hello`: the daemon's answer, or None where none came by `until` (time.monotonic). Raises
    NoDaemon where the socket is not one to trust."""
    try:
        place.check()
        _only_ours(place.sock, stat.S_ISSOCK, "socket")
    except FileNotFoundError:
        return None
    sock, got = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM), b""
    try:
        sock.settimeout(max(POLL_S, until - time.monotonic()))
        sock.connect(str(place.sock))
        sock.sendall(_line(hello))
        while b"\n" not in got:
            part = sock.recv(65536)
            if not part:
                raise ConnectionResetError("it hung up before it answered")
            got += part
        first, _, rest = got.partition(b"\n")
        ack = json.loads(first)
        sock.settimeout(None)
        return Link(sock, ack if isinstance(ack, dict) else {}, rest)
    except (OSError, ValueError):   # nobody listens there, or whoever did is ending
        sock.close()
        return None


# ---- the shim --------------------------------------------------------------------------------------------------------

@contextlib.contextmanager
def _start_lock(state_dir: Path) -> Iterator[int | None]:
    """`daemon.lock`, which whoever starts a daemon holds, and writes into which: the file while it is ours, None where
    another holds it now. Never waited for in the kernel, where a lock service that hangs would freeze the client."""
    fd = os.open(state_dir / "daemon.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            state._try_lock(fd)
        except BlockingIOError:
            yield None
            return
        except OSError as exc:
            raise NoDaemon(f"{state_dir} has no file locks ({exc.strerror})") from exc
        os.ftruncate(fd, 0)
        yield fd
    finally:
        os.close(fd)   # (and the lock with it)


def _attach(place: Place, state_dir: Path) -> Link:
    """The daemon's yes to this client, from the one that runs or one started now. One that another shim is starting is
    waited for as long as that may take (`_start`). However it goes, a client waits START_S + BIRTH_S at the longest,
    and starts STARTS daemons at the most. Raises Refused or NoDaemon."""
    until = time.monotonic() + START_S
    longest = until + BIRTH_S
    hello, starts, log = _hello(), 0, state_dir / "daemon.log"
    while True:
        if (link := _greeted(place, hello, until)) is not None:
            return link
        if time.monotonic() >= until:
            raise NoDaemon(f"none answered in time (its log: {log})")
        with _start_lock(state_dir) as lock:
            if lock is None:
                if (state_dir / "daemon.lock").read_text() == place.dir.name:   # another shim is starting this one
                    until = min(longest, time.monotonic() + START_S)
            elif not place.alive():
                if starts == STARTS:
                    raise NoDaemon(f"the daemon it started ended at once, twice (its log: {log})")
                os.write(lock, place.dir.name.encode())
                _start(place, state_dir, longest)
                starts += 1
                until = min(longest, time.monotonic() + START_S)
                continue
            # else one runs: another shim has started it since, or it is ending. It is asked, or waited for, without the
            # lock, which clients with other settings need for their own
        time.sleep(POLL_S)


def _greeted(place: Place, hello: Mapping[str, Any], until: float) -> Link | None:
    """The daemon's yes; None where nobody answers, or the one that does is ending. Raises Refused on its no."""
    link = _ask(place, hello, until)
    if link is None or link.ack.get("ok") is True:
        return link
    link.sock.close()
    if link.ack.get("leaving"):
        return None
    raise Refused(str(link.ack.get("notice") or "the hpc-bridge daemon refused this client without a reason"))


def _start(place: Place, state_dir: Path, longest: float) -> None:
    """Start the daemon, and wait until it listens: BIRTH_S, and never past `longest` (time.monotonic). Only under
    `_start_lock`, with none alive."""
    from . import ledger  # (only the one shim that starts a daemon pays for it)

    for path in (state_dir, place.dir.parent):   # (it need not be there yet: what it would be made on is what counts)
        if ledger._network(kind := ledger.fs_type(path)):
            raise NoDaemon(f"{path} is on a network filesystem ({kind})")
    place.make()
    place.check()
    place.sock.unlink(missing_ok=True)   # a dead daemon's
    log = state_dir / "daemon.log"
    with contextlib.suppress(FileNotFoundError):
        if log.stat().st_size > LOG_MAX:
            log.replace(log.with_name("daemon.log.1"))
    out = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    try:
        # in a session of its own, so nothing that ends this client's processes ends it; -P: never a module of the
        # directory it starts in
        child = subprocess.Popen([sys.executable, "-P", "-m", "hpc_bridge.daemon", str(place.dir)], cwd=state_dir,
                                 env=config.daemons_environment(state_dir), stdin=subprocess.DEVNULL, stdout=out,
                                 stderr=out, start_new_session=True)
    finally:
        os.close(out)
    began = time.monotonic()
    while not place.sock.exists():
        if (code := child.poll()) is not None:
            raise NoDaemon(f"it ended as it started (exit {code}; its log: {log})")
        if time.monotonic() >= min(longest, began + BIRTH_S):
            raise NoDaemon(f"it did not listen within {time.monotonic() - began:.0f} s (its log: {log})")
        time.sleep(POLL_S)


def _pump(link: Link) -> int:
    """The host's stdio and the daemon's connection joined, bytes as they are, until either ends. The exit code: 0 once
    the host has closed an end of its own, 1 where the daemon went first."""
    ended = threading.Event()

    def up() -> None:
        with contextlib.suppress(OSError):   # (the daemon went: the other direction says so)
            while part := os.read(0, 65536):
                link.sock.sendall(part)
            ended.set()
            link.sock.shutdown(socket.SHUT_WR)   # the daemon ends this client's calls, then hangs up…
            time.sleep(LEAVE_S)
            os._exit(0)                          # …or is not waited for

    threading.Thread(target=up, daemon=True).start()
    part = link.rest
    while True:
        try:
            while part:
                part = part[os.write(1, part):]
        except OSError:   # the host stopped reading
            return 0
        try:
            part = link.sock.recv(65536)
        except OSError:   # the daemon was killed
            part = b""
        if not part:
            break
    if ended.is_set():
        return 0
    print(f"hpc-bridge: the daemon (pid {link.ack.get('pid')}) ended while this client was connected. Its blocks, jobs "
          "and swarms run on: start hpc-bridge again to go on with them.", file=sys.stderr)
    return 1


def _tell_the_host(notice: str) -> int:
    """Answer the host's first request with an error that says why there is no server: most hosts show that, and few
    show what a server wrote to stderr."""
    print(f"hpc-bridge: {notice}", file=sys.stderr, flush=True)
    try:
        asked = json.loads(sys.stdin.buffer.readline() or b"{}")
        said = {"jsonrpc": "2.0", "id": asked["id"], "error": {"code": -32000, "message": notice}}
    except (ValueError, KeyError, TypeError):
        return 1
    with contextlib.suppress(OSError):   # (it is gone. Not through sys.stdout, which would try once more at the exit)
        os.write(1, _line(said))
    return 1


def shim() -> int:
    """Serve this process's MCP host from the daemon; the exit code. Raises NoDaemon, with nothing read of the host's
    yet, where there can be none."""
    try:
        state_dir = Path(os.path.abspath(state._state_dir()))
        state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        link = _attach(Place.here(), state_dir)
    except Refused as exc:
        return _tell_the_host(str(exc))
    except OSError as exc:
        raise NoDaemon(f"{type(exc).__name__}: {exc}") from exc
    if link.ack.get("upgrade_pending"):
        print(f"hpc-bridge: the daemon (pid {link.ack.get('pid')}) runs another version of hpc-bridge, and has work to "
              "look after. This version starts once that work and its clients are gone: "
              f"`{config.daemon_command('status')}`.", file=sys.stderr)
    signal.signal(signal.SIGINT, signal.SIG_DFL)   # a host's interrupt ends the shim, with no traceback
    return _pump(link)


def main() -> None:
    """The console script `hpc-bridge`. As an MCP host starts it, with no argument, it is a shim to the daemon, or the
    server itself where no daemon can serve or none is wanted (HPC_BRIDGE_DAEMON=0, `--no-daemon`). With one, it is
    `server.main`."""
    if not sys.argv[1:] and config.daemon():
        try:
            sys.exit(shim())
        except NoDaemon as exc:
            print(f"hpc-bridge: no shared daemon for this client, which gets a server of its own: {exc}",
                  file=sys.stderr)
    from . import server

    server.main()


# ---- the daemon ------------------------------------------------------------------------------------------------------

def _log(said: str) -> None:
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} hpc-bridge daemon {os.getpid()}: {said}", file=sys.stderr,
          flush=True)


class _Lines:
    """A connection as the text file `mcp.server.stdio.stdio_server` reads lines from and writes them to. A client that
    is gone reads as the end of its lines; what is written to it then is dropped."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader, self._writer = reader, writer

    def __aiter__(self) -> _Lines:
        return self

    async def __anext__(self) -> str:
        try:
            line = await self._reader.readline()
        except ConnectionError:
            line = b""
        if not line:
            raise StopAsyncIteration
        return line.decode("utf-8", "replace")

    async def write(self, text: str) -> None:
        self._writer.write(text.encode())

    async def flush(self) -> None:
        with contextlib.suppress(ConnectionError):
            await self._writer.drain()


class Daemon:
    """The one process that serves every client met at `place`. All of it runs on one event loop: what decides that it
    ends, and what counts a client in, never wait in between."""

    def __init__(self, place: Place, core: Core, *, held: int, idle_exit_s: float) -> None:
        self.place, self.core, self.idle_exit_s = place, core, idle_exit_s
        self.held = held   # the place's directory, locked to the end of this process
        self.clients: set[asyncio.Task[Any]] = set()   # the connections being served…
        self.strangers: set[asyncio.Task[Any]] = set()   # …and those that have not said who they are, or only asked
        self.upgrade_pending = False   # a client of another version came while there was work or another client
        self.unmet = False   # its directory was removed: the next client starts another daemon, in a new one
        self.leaving: str | None = None   # why it ends: no client is taken any more
        self._began = self._quiet_since = time.monotonic()
        self._changed = asyncio.Event()
        self._server: asyncio.Server | None = None

    async def run(self) -> None:
        """Serve until there is nothing to stay for, or it is told to end."""
        await self._listen()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._leave, f"it was sent {sig.name}")
        _log(f"serves {self.place.sock} (code {code_hash()})")
        try:
            await self._stay()
        finally:
            self._leave("it failed")
            await self._see_off()

    async def _listen(self) -> None:
        """Take clients at the place's socket, which nothing is at yet."""
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        # this user's alone from its first moment. The mask is the whole process's: one that took the owner's x as well
        # would take it from a directory that another thread makes just then
        umask = os.umask(0o077)
        try:
            sock.bind(str(self.place.sock))
            os.chmod(self.place.sock, 0o600)
        except OSError:
            sock.close()
            raise
        finally:
            os.umask(umask)
        if self._server is not None:
            self._server.close()
        self._server = await asyncio.start_unix_server(self._connected, sock=sock, limit=LINE_MAX, backlog=1024)

    async def _stay(self) -> None:
        """Until it is `leaving`. A client counts as something to stay for, and so does all that `Core.obligations`
        names; without either it goes on for `idle_exit_s`, or not at all where the next client is not for it."""
        looked = -BLOCKS_LOOK_S
        while self.leaving is None:
            self._changed.clear()
            if not self.place.held_by(self.held):
                if not self.unmet:
                    _log("its directory was removed: it ends once its clients and its work are gone")
                self.unmet = True
            elif not self.place.sock.exists():   # what cleans /tmp took it: no client would meet this daemon again
                with contextlib.suppress(OSError):
                    await self._listen()
                    _log("its socket was gone; it is there again")
            now, work = time.monotonic(), self.core.obligations()
            if self.clients or work:
                self._quiet_since = now
                if not self.clients and now - looked >= BLOCKS_LOOK_S:
                    self.core.look_at_blocks()
                    looked = now
            elif self.upgrade_pending:
                self._leave("a client of another version of hpc-bridge waits for its own")
            elif self.unmet:
                self._leave("no client can meet it any more")
            elif now - self._quiet_since >= self.idle_exit_s:
                self._leave(f"no client and no work for {self.idle_exit_s:.0f} s")
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(max(POLL_S, min(LOOK_S, self.idle_exit_s / 4))):
                    await self._changed.wait()

    def _leave(self, why: str) -> None:
        """Take no client from now on: the next one starts another daemon, once this one's process is gone."""
        if self.leaving is not None:
            return
        self.leaving = why
        _log(f"ends: {why}")
        if self._server is not None:
            self._server.close()
        if self.place.held_by(self.held):   # (never another daemon's)
            self.place.sock.unlink(missing_ok=True)
        self._changed.set()

    async def _see_off(self) -> None:
        """The connections' end: whoever only asked gets its answer first."""
        if self.strangers:
            await asyncio.wait(self.strangers, timeout=1.0)
        left = self.clients | self.strangers
        for task in left:
            task.cancel()
        if left:
            await asyncio.wait(left, timeout=LEAVE_S)

    # -- a connection --

    async def _connected(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        me = cast("asyncio.Task[Any]", asyncio.current_task())
        self.strangers.add(me)
        try:
            async with asyncio.timeout(HELLO_S):
                hello = json.loads(await reader.readline())
            if not isinstance(hello, dict):
                return
            ack = self._asked(hello) if hello.get("control") else self._greet(hello)
            serve = ack["ok"] and not hello.get("control")
            if serve:   # counted before anything is waited for
                self.strangers.discard(me)
                self.clients.add(me)
            writer.write(_line(ack))
            await writer.drain()
            if serve:
                _log(f"a client connected from {hello.get('cwd')!r} ({len(self.clients)} now)")
                await self._serve(hello, reader, writer)
        except (OSError, ValueError):   # it hung up, or said no hello (TimeoutError is an OSError)
            pass
        except Exception as exc:  # noqa: BLE001 - one connection's failure ends that connection
            _log(f"a client's connection failed: {type(exc).__name__}: {exc}")
        finally:
            self.strangers.discard(me)
            if me in self.clients:
                self.clients.discard(me)
                _log(f"a client left ({len(self.clients)} now)")
            self._changed.set()
            writer.close()

    def _greet(self, hello: Mapping[str, Any]) -> dict[str, Any]:
        """The answer to a client's hello. A daemon of another version makes room for the client's own at once where
        nothing would be lost by it; else it goes on, and ends when its work and its clients are gone. It never serves a
        client whose messages it might take for something else."""
        ack = {"ok": False, "leaving": True, "wire_version": WIRE_VERSION, "code_hash": code_hash(),
               "pid": os.getpid()}
        same_wire = hello.get("wire_version") == WIRE_VERSION
        if self.leaving is None and not (same_wire and hello.get("code_hash") == ack["code_hash"]):
            self.upgrade_pending = True
            if not self.clients and not self.core.obligations():
                self._leave("a client of another version of hpc-bridge connected")
        if self.leaving is not None:
            return {**ack, "reason": "leaving", "notice": f"this daemon is ending: {self.leaving}"}
        ack["leaving"] = False
        if not same_wire:
            return {**ack, "reason": "wire_version", "notice": (
                f"the hpc-bridge daemon that runs here (pid {os.getpid()}) is of a version this one cannot talk to, "
                f"and it is in use ({self._in_use()}). Close its other clients and let its work end, or end it in a "
                f"terminal: `{config.daemon_command('stop', '--force')}`. Then start hpc-bridge again.")}
        ceiling = hello.get("envelope_max")
        if not isinstance(hello.get("reach"), bool) or not (ceiling is None or isinstance(ceiling, str)):
            return {**ack, "reason": "hello", "notice": "the client's hello was not one hpc-bridge writes"}
        return {**ack, "ok": True, "upgrade_pending": self.upgrade_pending}

    async def _serve(self, hello: Mapping[str, Any], reader: asyncio.StreamReader, writer: asyncio.StreamWriter
                     ) -> None:
        """MCP with one client until it hangs up. Its calls still running then are cancelled, and only its own; then the
        session lets go of it (`Core.release_client`)."""
        from mcp.server.stdio import stdio_server

        from . import server

        mcp = server.build_server(self.core, reach=hello["reach"], envelope_max=hello.get("envelope_max") or "",
                                  instructions=bool(hello.get("instructions", True)))._mcp_server
        lines = cast("AsyncFile[str]", _Lines(reader, writer))
        async with stdio_server(lines, lines) as (incoming, outgoing):
            await mcp.run(incoming, outgoing, mcp.create_initialization_options())

    # -- `hpc-bridge daemon` --

    def _asked(self, hello: Mapping[str, Any]) -> dict[str, Any]:
        """The answer to `hpc-bridge daemon status` or `stop`."""
        what, work = hello["control"], self.core.obligations()
        about = {"ok": True, "pid": os.getpid(), "socket": str(self.place.sock), "clients": len(self.clients),
                 "obligations": work, "code_hash": code_hash(), "wire_version": WIRE_VERSION,
                 "upgrade_pending": self.upgrade_pending, "uptime_s": round(time.monotonic() - self._began, 1)}
        if what == "status":
            return about
        if what != "stop":
            return {**about, "ok": False, "notice": f"this daemon does not know {what!r}"}
        if (self.clients or work) and not hello.get("force"):
            return {**about, "ok": False, "notice": (
                f"it is in use ({self._in_use()}). Close its clients and let the work end, or pass --force: the "
                "clients then lose their server, and what runs on a facility runs on with nobody to look after it "
                "until hpc-bridge starts again.")}
        self._leave("`hpc-bridge daemon stop`")
        return about

    def _in_use(self) -> str:
        return in_use(len(self.clients), self.core.obligations())


def in_use(clients: int, work: Mapping[str, int]) -> str:
    """What a daemon stays for, in words."""
    said = [f"{clients} client{'' if clients == 1 else 's'}"] if clients else []
    return ", ".join([*said, *(f"{kind}: {many}" for kind, many in work.items())]) or "nothing"


def _load_all() -> None:
    """Load every module, and every script a node is sent, while the files are this version's. An update in place
    changes them under a daemon that may have work to look after for days."""
    import importlib
    import pkgutil

    import hpc_bridge

    from . import node_install, row_engine, server

    for module in pkgutil.walk_packages(hpc_bridge.__path__, "hpc_bridge."):
        with contextlib.suppress(ImportError):   # (one whose own requirements are not installed fails where it is used)
            importlib.import_module(module.name)
    node_install.shipped()
    server._guidance_text()
    server._reach_guidance_text()
    for script in Path(__file__).parent.glob("*.sh"):
        row_engine.read_wrapper(name=script.name)


async def _serve_all(place: Place, held: int) -> None:
    """The daemon's life on its event loop, and the end of its process. `asyncio.run` would first wait for every thread,
    and the next client for this process: one may still wait minutes for nobody (a client that left while the user was
    signing in)."""
    from . import live_work, server, swarm_nodes
    from .core import Core

    code = 1
    try:
        _load_all()
        server._spare_the_collector()
        logging.getLogger("mcp").setLevel(logging.WARNING)   # else every request of every client is a line of the log
        core = await Core.start(reach=True, stewards=server.STEWARDS, telemetry=server.TELEMETRY)
        try:
            if live_work.seen(core.app).swarms:   # an earlier server's: looked after from now on, before anyone calls
                swarm_nodes.ensure_loop(core.app)
            await Daemon(place, core, held=held,
                         idle_exit_s=config._env_float("HPC_BRIDGE_DAEMON_IDLE_S", IDLE_EXIT_S)).run()
        finally:
            await core.close()
        code = 0
    except Exception:  # noqa: BLE001 - said in the log, as a crash would be
        traceback.print_exc()
    finally:
        if place.held_by(held):
            with contextlib.suppress(OSError):
                place.dir.rmdir()
        sys.stderr.flush()
        os._exit(code)


def run(directory: str) -> int:
    """`python -m hpc_bridge.daemon <directory>`: the daemon met there, as `_start` starts it. Returns only where
    another serves there."""
    place = Place(Path(directory))
    place.check()
    held = os.open(place.dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)   # to the end of this process
    for _ in range(20):
        try:
            state._try_lock(held)
            break
        except BlockingIOError:   # `Place.alive` holds it for a moment to look
            time.sleep(POLL_S)
    else:
        _log(f"another daemon serves {place.dir}")
        return 1
    code_hash()   # of the code as it starts: a file changed later is another version's
    config.IN_DAEMON = True
    asyncio.run(_serve_all(place, held))
    raise AssertionError("_serve_all ends the process")


# ---- `hpc-bridge daemon status|stop` ---------------------------------------------------------------------------------

def cli(argv: list[str]) -> int:
    """`hpc-bridge daemon status|stop [--force] [--state-dir DIR]`: about every daemon of the state dir (one for each
    set of settings its clients have). 0: running, or stopped; 1: none runs, or one did not stop."""
    import argparse

    from .confirm import _put, _result

    p = argparse.ArgumentParser(prog="hpc-bridge daemon", description=(
        "Show or end the process that serves this machine's hpc-bridge clients."))
    p.add_argument("action", choices=("status", "stop"))
    p.add_argument("--force", action="store_true", help="stop it though it has clients or work to look after")
    p.add_argument("--state-dir", default=None, help="hpc-bridge's state directory (its HPC_BRIDGE_STATE_DIR)")
    args = p.parse_args(argv)
    if args.state_dir:
        os.environ["HPC_BRIDGE_STATE_DIR"] = args.state_dir
    if sys.platform == "win32":
        print("hpc-bridge runs no daemon on Windows: each client has a server of its own.", file=sys.stdout)
        return 1
    places = [p for p in Place.all() if p.alive()]
    if not places:
        print("No hpc-bridge daemon is running.", file=sys.stdout)
        return 0 if args.action == "stop" else 1
    well = True
    for place in places:
        try:
            link = _ask(place, _hello(control=args.action, force=args.force), time.monotonic() + LEAVE_S)
            why = "it may be starting or ending"
        except NoDaemon as exc:
            link, why = None, str(exc)
        if link is None:
            _put(_result(False, "A daemon runs, but it does not answer",
                         f" at {place.sock}: {why}. Its log: {state._state_dir() / 'daemon.log'}"), None)
            well = False
            continue
        link.sock.close()
        if args.action == "status":
            _put(_status(link.ack), None)
            continue
        ended = bool(link.ack.get("ok")) and _gone_by(place, time.monotonic() + 2 * LEAVE_S)
        why = link.ack.get("notice") or "it was told to end, and is still ending"
        _put(_result(ended, f"The daemon (pid {link.ack.get('pid')}) {'stopped' if ended else 'did not stop'}",
                     "" if ended else f": {why}"), None)
        well = well and ended
    return 0 if well else 1


def _gone_by(place: Place, until: float) -> bool:
    while place.alive():
        if time.monotonic() >= until:
            return False
        time.sleep(POLL_S)
    return True


def _status(ack: Mapping[str, Any]) -> Any:
    """What `status` shows of one daemon."""
    from rich import box
    from rich.panel import Panel
    from rich.table import Table
    from rich.text import Text

    from .display import ago

    ours = ack.get("code_hash") == code_hash()
    rows = {"pid": ack.get("pid"), "socket": ack.get("socket"), "clients": ack.get("clients"),
            "work": in_use(0, ack.get("obligations") or {}),
            "code": f"{ack.get('code_hash')} ({'this version' if ours else 'another version than this command'})",
            "upgrade": "pending: it ends once its clients and its work are gone" if ack.get("upgrade_pending")
            else "none pending", "up for": ago(float(ack.get("uptime_s") or 0.0))}
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="dim")
    grid.add_column(overflow="fold")
    for name, value in rows.items():
        grid.add_row(name, Text(str(value)))
    return Panel(grid, title=Text("hpc-bridge daemon"), box=box.ROUNDED, expand=False, border_style="blue")


if __name__ == "__main__":
    from hpc_bridge import daemon  # as the module every other one imports, not a second copy of it

    sys.exit(daemon.run(sys.argv[1]))
