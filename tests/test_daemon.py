"""The local daemon and its shim (hpc_bridge.daemon; vault `Modules/daemon.md`).

Three kinds of test: what decides where a client and a daemon meet, and whether they may (no process at all); the daemon
in the test's own event loop, met over its real socket, by hand or through a real shim (`served`, `Peer`); and real
shims with the real daemon they start (`Real`), where what is tested is who starts, who ends and what a kill leaves.

Every test has a directory of daemons and a state dir of its own, and ends whatever it started (`home`)."""
import asyncio
import contextlib
import errno
import fcntl
import json
import math
import os
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

from hpc_bridge import config, core, counterpart_driver, daemon, ledger, server, state, swarm_nodes, warmth
from hpc_bridge.block_runner import Gone
from hpc_bridge.core import Core
from hpc_bridge.daemon import NoDaemon, Place
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.models import ShellOutcome, SwarmTerms
from hpc_bridge.notices import phrases
from tests.support.sessions import _facilities, _unbound_app

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="Windows has no daemon: each client's server is its own")

SRC = Path(daemon.__file__).resolve().parents[1]
SHIM = "from hpc_bridge.daemon import main; main()"   # the console script `hpc-bridge`
WAIT_S = 30.0


@pytest.fixture
def home(monkeypatch, tmp_path):
    """A user's machine: no daemon yet, a state dir deep enough that no socket could lie in it, and nothing of the
    network to reach. Every daemon started in the test has ended when it is over."""
    short = Path(tempfile.mkdtemp(prefix="hpcb-t-", dir="/tmp"))
    deep = tmp_path / "a-state-dir-that-is-far-too-deep-for-the-address-of-a-socket" / "hpc-bridge"
    for name, value in {
            "HPC_BRIDGE_DAEMON": "1", "HPC_BRIDGE_DAEMON_DIR": str(short / "d"), "HPC_BRIDGE_STATE_DIR": str(deep),
            "HPC_BRIDGE_DAEMON_IDLE_S": "60", "HPC_BRIDGE_STEWARDS": "0", "HPC_BRIDGE_TELEMETRY": "0",
            "HPC_BRIDGE_EXCHANGE_URL": "http://127.0.0.1:9", "HOME": str(tmp_path), "PYTHONPATH": str(SRC)}.items():
        monkeypatch.setenv(name, value)
    for name in ("HPC_BRIDGE_REACH", "HPC_BRIDGE_ENVELOPE_MAX", "HPC_BRIDGE_OMIT_INSTRUCTIONS", "HPC_BRIDGE_MACHINE",
                 "SSH_TTY", "SSH_CONNECTION"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(daemon, "START_S", WAIT_S)
    deep.mkdir(parents=True, mode=0o700)
    yield deep
    pids = started(deep)
    for pid in pids:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
    until(lambda: not any(map(running, pids)), "the test's daemons are gone")
    shutil.rmtree(short)


def started(state_dir: Path) -> list[int]:
    """The pid of every daemon that began to serve this state dir, from their log."""
    log = state_dir / "daemon.log"
    return [int(pid) for pid in re.findall(r"daemon (\d+): serves ", log.read_text())] if log.exists() else []


def running(pid: int) -> bool:
    """Whether the process runs (a zombie, which this test's own dead child is until it is waited for, does not)."""
    with contextlib.suppress(ChildProcessError):
        os.waitpid(pid, os.WNOHANG)
    said = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False).stdout
    return bool(said.strip()) and not said.strip().startswith("Z")


def until(true, what: str, wait_s: float = WAIT_S) -> None:
    end = time.monotonic() + wait_s
    while not true():
        assert time.monotonic() < end, f"not within {wait_s:.0f} s: {what}"
        time.sleep(0.02)


async def soon(true, what: str, wait_s: float = WAIT_S) -> None:
    async with asyncio.timeout(wait_s):
        while not true():
            await asyncio.sleep(0.01)
    assert true(), what


class Peer:
    """An MCP client by hand, line by line, over a daemon's socket or a shim's stdio."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, process=None) -> None:
        self.reader, self.writer, self.process = reader, writer, process
        self.heard: list[dict] = []   # the notifications so far
        self._n = 0

    @classmethod
    async def direct(cls, **hello) -> tuple["Peer", dict]:
        """On the daemon's socket, with this hello: the client, and the daemon's answer ({}: it hung up)."""
        reader, writer = await asyncio.open_unix_connection(str(Place.here().sock), limit=2**24)
        me = cls(reader, writer)
        writer.write(daemon._line({**daemon._hello(), **hello}))
        line = await asyncio.wait_for(reader.readline(), WAIT_S)
        return me, json.loads(line) if line else {}

    @classmethod
    async def shim(cls, **env: str) -> "Peer":
        """Through a real shim, as an MCP host starts one, with these settings."""
        p = await asyncio.create_subprocess_exec(
            sys.executable, "-c", SHIM, env={**os.environ, **env}, limit=2**24, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        assert p.stdin is not None and p.stdout is not None
        return cls(p.stdout, p.stdin, p)

    def tell(self, method: str, **params) -> None:
        self.writer.write(daemon._line({"jsonrpc": "2.0", "method": method, "params": params}))

    def ask(self, method: str, **params) -> int:
        self._n += 1
        self.writer.write(daemon._line({"jsonrpc": "2.0", "id": self._n, "method": method, "params": params}))
        return self._n

    async def answer(self, n: int) -> dict:
        async with asyncio.timeout(WAIT_S):
            while line := await self.reader.readline():
                said = json.loads(line)
                if said.get("id") == n:
                    return said
                self.heard.append(said)
        raise AssertionError(f"the connection ended before {n} was answered: {await self.said()}")

    async def begin(self) -> dict:
        got = await self.answer(self.ask("initialize", protocolVersion="2025-06-18", capabilities={},
                                         clientInfo={"name": "test", "version": "1"}))
        self.tell("notifications/initialized")
        return got["result"]

    async def tools(self) -> set[str]:
        return {t["name"] for t in (await self.answer(self.ask("tools/list")))["result"]["tools"]}

    def call(self, name: str, meta: dict | None = None, **arguments) -> int:
        return self.ask("tools/call", name=name, arguments=arguments, **({"_meta": meta} if meta else {}))

    async def said(self) -> str:
        """What a shim wrote to stderr, once it has ended."""
        if self.process is None:
            return ""
        return (await asyncio.wait_for(self.process.stderr.read(), WAIT_S)).decode()

    async def leave(self) -> int | None:
        """The host closes its end; a shim's exit code."""
        self.writer.close()
        return None if self.process is None else await asyncio.wait_for(self.process.wait(), WAIT_S)


@contextlib.asynccontextmanager
async def served(session: Core | None = None, *, idle_exit_s: float = 60.0):
    """The daemon on `session` (default: one with no facility yet), in this event loop, holding its directory's lock as
    its process would."""
    place = Place.here()
    place.make()
    held = os.open(place.dir, os.O_RDONLY)
    state._try_lock(held)
    d = daemon.Daemon(place, session or Core(_unbound_app()), held=held, idle_exit_s=idle_exit_s)
    serving = asyncio.create_task(d.run())
    try:
        await soon(lambda: place.sock.exists() or serving.done(), "it serves")
        yield d
    finally:
        d._leave("the test is over")
        await serving
        await d.core.close()
        os.close(held)


def slow_polls(monkeypatch) -> dict[str, str]:
    """poll_task goes on until it is cancelled. What became of each, by the task it asked about."""
    fate: dict[str, str] = {}

    async def poll_task(self, task_id: str, wait: float = 0.0) -> ShellOutcome:
        if task_id == "quick":
            return ShellOutcome(phase="complete", block_state="cold", stdout="at once")
        fate[task_id] = "running"
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            fate[task_id] = "cancelled"
            raise

    monkeypatch.setattr(core.ToolCall, "poll_task", poll_task)
    return fate


# ---- where they meet -------------------------------------------------------------------------------------------------

def test_the_sockets_path_is_short_however_deep_the_state_dir(home, monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_DAEMON_DIR")
    place = Place.here()
    assert len(os.fsencode(home)) > 100 and len(os.fsencode(place.sock)) <= 96 and place.sock.name == "d.sock"
    assert place.dir.parent == Path(os.path.realpath("/tmp")) / f"hpcb-{os.getuid()}"
    monkeypatch.setenv("HPC_BRIDGE_DAEMON_DIR", "/tmp/" + "x" * 80)
    with pytest.raises(NoDaemon, match="too long"):
        Place.here().check()


@pytest.mark.parametrize("said", ["~/d", "d", "./x/../d"])
def test_the_daemons_directory_is_the_same_from_wherever_a_client_starts(home, monkeypatch, tmp_path, said):
    """`~` is the user's home, and a relative path is made absolute before the daemon, which runs elsewhere, has it."""
    monkeypatch.chdir(tmp_path)   # (which is HOME here too)
    monkeypatch.setenv("HPC_BRIDGE_DAEMON_DIR", said)
    there = Path(os.path.realpath(tmp_path)) / "d"
    assert Place.here().dir.parent == there
    assert re.search("HPC_BRIDGE_DAEMON_DIR=/.*/d ", config.daemon_command("status"))
    monkeypatch.setenv("HPC_BRIDGE_DAEMON_DIR", config.daemons_environment(home)["HPC_BRIDGE_DAEMON_DIR"])
    monkeypatch.chdir("/")
    assert Place.here().dir.parent == there


SECRET = "acct-nobody-else-may-read"


@pytest.mark.parametrize(("change", "same"), [
    ({"HPC_BRIDGE_REACH": "1"}, True), ({"HPC_BRIDGE_ENVELOPE_MAX": "5"}, True),
    ({"HPC_BRIDGE_OMIT_INSTRUCTIONS": "1"}, True), ({"HPC_BRIDGE_USER_DIR": "/elsewhere"}, True),
    ({"HPC_BRIDGE_DAEMON_IDLE_S": "7"}, True), ({"HPC_BRIDGE_STEWARDS": "no"}, True), ({"PATH": "/bin"}, True),
    ({"HPC_BRIDGE_ACCOUNT": "  "}, True),
    ({"HPC_BRIDGE_STEWARDS": "1"}, False), ({"HPC_BRIDGE_TELEMETRY": "1"}, False),
    ({"HPC_BRIDGE_EXCHANGE_URL": "http://127.0.0.1:10"}, False), ({"HPC_BRIDGE_ACCOUNT": SECRET}, False),
    ({"HPC_BRIDGE_MACHINE": "anvil"}, False), ({"HPC_BRIDGE_JOURNAL": "/tmp/j"}, False),
    ({"GLOBUS_COMPUTE_USER_DIR": "/elsewhere"}, False), ({"HOME": "/elsewhere"}, False),
    ({"HTTPS_PROXY": "http://proxy:3128"}, False), ({"no_proxy": "example.org"}, False),
    ({"SSL_CERT_FILE": "/etc/a-site.pem"}, False), ({"KRB5CCNAME": "FILE:/tmp/krb5cc_x"}, False),
    ({"SSH_AUTH_SOCK": "/an/agent"}, False), ({"SSH_CONNECTION": "1.2.3.4 5 6.7.8.9 22"}, False)], ids=str)
def test_clients_share_a_daemon_where_its_one_session_serves_them_alike(home, monkeypatch, change, same):
    """What each client keeps to itself does not part them. What the session takes from its environment does: another
    account must never bill to the first client's."""
    one = Place.here()
    for name, value in change.items():
        monkeypatch.setenv(name, value)
    other = Place.here()
    assert (one == other) is same and SECRET not in str(other)
    assert other.dir.name.split("-")[0] == one.dir.name.split("-")[0]   # so `daemon status` finds it


def test_a_path_relative_to_the_clients_directory_is_that_clients_file(home, monkeypatch, tmp_path):
    """The daemon runs in the state dir, and a client in another directory means another file by the same words."""
    monkeypatch.setenv("HPC_BRIDGE_CATALOG_FILE", "seeds/mine.yaml")
    monkeypatch.setenv("HPC_BRIDGE_SSH_KEY", "~/.ssh/k")
    monkeypatch.setenv("PYTHONPATH", f"src{os.pathsep}/abs")
    met = []
    for name in ("a", "b"):
        (tmp_path / name).mkdir()
        monkeypatch.chdir(tmp_path / name)
        said = config.daemons_environment(home)
        assert said["HPC_BRIDGE_CATALOG_FILE"] == str(tmp_path / name / "seeds/mine.yaml")
        assert said["PYTHONPATH"] == f"{tmp_path / name / 'src'}{os.pathsep}/abs"
        assert said["HPC_BRIDGE_SSH_KEY"] == "~/.ssh/k" and said["HPC_BRIDGE_STATE_DIR"] == str(home)
        met.append(Place.here())
    assert met[0] != met[1]


def test_the_daemon_finds_what_users_install_after_what_its_client_finds(home, monkeypatch):
    """An app that macOS starts has the system's directories alone in its PATH, and its daemon serves every client."""
    monkeypatch.setenv("PATH", "/usr/bin:/usr/local/bin:/bin")
    said = config.daemons_environment(home)["PATH"].split(":")
    assert said == ["/usr/bin", "/usr/local/bin", "/bin", f"{os.environ['HOME']}/.local/bin", "/opt/homebrew/bin"]


def test_the_daemon_is_not_started_with_what_is_one_clients_own(home, monkeypatch):
    own = ("HPC_BRIDGE_REACH", "HPC_BRIDGE_ENVELOPE_MAX", "HPC_BRIDGE_OMIT_INSTRUCTIONS")
    for name in own:
        monkeypatch.setenv(name, "1")
    assert not {*own} & {*config.daemons_environment(home)} and daemon._hello()["envelope_max"] == "1"


def test_a_command_the_user_is_given_can_be_run_as_it_stands(home, monkeypatch):
    base = os.environ["HPC_BRIDGE_DAEMON_DIR"]
    said = config.daemon_command("stop", "--force")
    assert said.startswith(f"HPC_BRIDGE_DAEMON_DIR={base} ") and said.endswith(f"stop --force --state-dir {home}")
    monkeypatch.setattr(config, "IN_DAEMON", True)
    assert said in phrases.unread_advice() and said in swarm_nodes.CommandUnread("it is too long").advice
    monkeypatch.setattr(config, "IN_DAEMON", False)   # a client's own server: the daemon is the other sessions'
    assert "daemon" not in phrases.unread_advice() and "a new session" in phrases.unread_advice()
    monkeypatch.delenv("HPC_BRIDGE_DAEMON_DIR")
    monkeypatch.delenv("HPC_BRIDGE_STATE_DIR")
    assert config.daemon_command("status").endswith("hpc-bridge daemon status")


def test_a_state_dir_is_the_same_by_any_name_and_another_is_another(home, monkeypatch, tmp_path):
    one = Place.here()
    (tmp_path / "link").symlink_to(home)
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "link"))
    assert Place.here() == one
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "other"))
    assert Place.state_key() != one.dir.name.split("-")[0]


def _symlinked(path: Path) -> None:
    path.rename(path.with_name("moved"))
    path.symlink_to(path.with_name("moved"))


@pytest.mark.parametrize(("spoil", "why"), [
    (lambda p: _symlinked(p.dir), "is a symlink"), (lambda p: _symlinked(p.dir.parent), "is a symlink"),
    (lambda p: p.dir.chmod(0o750), "open to other users"), (lambda p: p.dir.parent.chmod(0o711), "open to other users"),
    (lambda p: p.dir.parent.parent.chmod(0o777), "writable by others"),
    (lambda p: (p.dir.rmdir(), p.dir.write_text("")), "not a directory"),
    (lambda p: p.sock.write_text(""), "not a socket"), (lambda p: p.sock.symlink_to("/dev/null"), "is a symlink")],
    ids=["dir-symlink", "base-symlink", "dir-0750", "base-0711", "parent-0777", "dir-a-file", "sock-a-file",
         "sock-symlink"])
def test_a_place_another_user_could_have_made_is_neither_met_nor_used(home, monkeypatch, spoil, why):
    place = Place.here()
    place.make()
    spoil(place)
    monkeypatch.setattr(socket.socket, "connect", lambda *_: pytest.fail("it connected"))
    monkeypatch.setattr(subprocess, "Popen", lambda *_a, **_kw: pytest.fail("it started a daemon"))
    with pytest.raises(NoDaemon, match=why):
        daemon.shim()


def test_a_link_planted_where_the_daemons_meet_is_not_followed(home, tmp_path):
    """Another user can make one in /tmp before this user's first daemon: nothing may be made where it leads."""
    theirs = tmp_path / "theirs"
    theirs.mkdir(mode=0o700)
    place = Place.here()
    place.dir.parent.symlink_to(theirs)
    with pytest.raises(NoDaemon, match="is a symlink"):
        place.make()
    assert not list(theirs.iterdir())


def test_a_directory_of_daemons_that_is_a_network_mount_is_not_used(home, monkeypatch):
    """HPC_BRIDGE_DAEMON_DIR may be the mount point itself, on a local parent."""
    base = Place.here().dir.parent
    monkeypatch.setattr(ledger, "fs_type", lambda p: "nfs4" if Path(p) == base else "apfs")
    monkeypatch.setattr(subprocess, "Popen", lambda *_a, **_kw: pytest.fail("it started a daemon"))
    with pytest.raises(NoDaemon, match=f"{re.escape(str(base))} is on a network filesystem"):
        daemon.shim()
    assert not base.exists()


def test_who_only_looks_whether_a_daemon_runs_is_not_taken_for_one(home):
    """Two `hpc-bridge daemon status` at once."""
    place = Place.here()
    place.make()
    looking = os.open(place.dir, os.O_RDONLY)
    fcntl.flock(looking, fcntl.LOCK_SH | fcntl.LOCK_NB)
    assert not place.alive()
    os.close(looking)
    held = os.open(place.dir, os.O_RDONLY)
    state._try_lock(held)
    assert place.alive()
    os.close(held)


def test_another_users_directory_is_refused(home, monkeypatch):
    place = Place.here()
    place.make()
    uid = os.getuid()
    monkeypatch.setattr(os, "getuid", lambda: uid + 1)
    with pytest.raises(NoDaemon, match="belongs to another user"):
        place.check()


def _no_locks(monkeypatch) -> None:
    def refused(_fd: int, **_kw) -> None:
        raise OSError(errno.ENOLCK, "No locks available")

    monkeypatch.setattr(state, "_try_lock", refused)


@pytest.mark.parametrize(("make_so", "said"), [
    (lambda m: m.setenv("HPC_BRIDGE_DAEMON", "0"), None), (lambda m: m.setattr(sys, "platform", "win32"), None),
    (lambda m: m.setattr(sys, "argv", ["hpc-bridge", "--no-daemon"]), None),
    (lambda m: m.setattr(ledger, "fs_type", lambda _p: "nfs4"), "network filesystem \\(nfs4\\)"),
    (lambda m: m.setattr(ledger, "fs_type", lambda _p: "fuse.sshfs"), "network filesystem"),
    (_no_locks, "has no file locks"),
    (lambda m: m.setattr(sys, "executable", shutil.which("false")), "ended as it started \\(exit 1"),
    (lambda m: m.setattr(sys, "executable", "/nonexistent/python"), "FileNotFoundError")],
    ids=["off", "windows", "no-daemon", "nfs", "fuse", "no-locks", "daemon-fails", "daemon-unstartable"])
def test_a_client_no_daemon_can_serve_has_a_server_of_its_own(home, monkeypatch, capsys, make_so, said):
    """…and is told why, unless that is what was asked for."""
    ran = []
    monkeypatch.setattr(sys, "argv", ["hpc-bridge"])
    monkeypatch.setattr(server, "main", lambda: ran.append(1))
    with monkeypatch.context() as m:
        make_so(m)
        daemon.main()
    err = capsys.readouterr().err
    assert ran == [1] and not Place.here().sock.exists()
    assert re.search(f"a server of its own: .*{said}", err) if said else not err, err


def test_every_file_of_the_package_makes_its_version(tmp_path, monkeypatch):
    monkeypatch.setattr(daemon, "__file__", str(tmp_path / "daemon.py"))
    said = [daemon.code_hash.__wrapped__()]
    for name in ("a.py", "wrapper.sh", "seed/anvil.yaml"):
        (tmp_path / name).parent.mkdir(exist_ok=True)
        (tmp_path / name).write_text("x")
        said.append(daemon.code_hash.__wrapped__())
    assert len(set(said)) == 4
    (tmp_path / "__pycache__").mkdir()
    (tmp_path / "__pycache__" / "a.pyc").write_text("x")
    assert daemon.code_hash.__wrapped__() == said[-1]


def test_the_shim_loads_nothing_heavy():
    """A hundred of them start at once."""
    code = ("import sys, hpc_bridge.daemon; "
            "print(sorted({m.split('.')[0] for m in sys.modules} & {'mcp', 'pydantic', 'psutil', 'globus_sdk', 'yaml', "
            "'rich'}), sorted(m for m in sys.modules if m.startswith('hpc_bridge.')))")
    got = subprocess.run([sys.executable, "-c", code], env={**os.environ, "PYTHONPATH": str(SRC)}, capture_output=True,
                         text=True, check=True).stdout
    assert got.strip() == "[] ['hpc_bridge.config', 'hpc_bridge.daemon', 'hpc_bridge.state']"


# ---- one daemon, several clients -------------------------------------------------------------------------------------

async def test_each_client_has_its_own_tools_ceiling_and_guidance_on_one_session(home):
    async with served() as d:
        plain, yes = await Peer.direct(cwd="/one")
        assert yes == {"ok": True, "leaving": False, "wire_version": 1, "code_hash": daemon.code_hash(),
                       "pid": os.getpid(), "upgrade_pending": False}
        reach, yes = await Peer.direct(reach=True, envelope_max="5 node-hours", instructions=False)
        assert yes["ok"] is True
        assert (await plain.begin())["instructions"] and "instructions" not in await reach.begin()
        few, all_ = await plain.tools(), await reach.tools()
        assert "submit_job" not in few and all_ > few and "submit_job" in all_
        own, a, b = d.core.app.clients
        assert own is d.core.app.client and (a.reach, a.envelope_max) == (False, "")
        assert (b.reach, b.envelope_max) == (True, "5 node-hours")
        assert stat.S_IMODE(os.stat(d.place.sock).st_mode) == 0o600
        await plain.leave()
        await soon(lambda: d.core.app.clients == [own, b], "the session let go of the client that left")
        assert await reach.tools() == all_


def test_what_is_done_to_a_tool_of_one_server_is_not_done_to_the_others(home):
    one, other = server.build_server(), server.build_server()
    one._tool_manager.get_tool("status").fn = None
    assert other._tool_manager.get_tool("status").fn is server.build_server()._tool_manager.get_tool("status").fn


async def test_a_client_without_a_ceiling_has_none_whatever_the_daemon_was_started_with(home, monkeypatch):
    async with served() as d:
        monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "1")
        client, _yes = await Peer.direct(envelope_max=None)
        await client.begin()
        assert d.core.app.clients[1].envelope_max == ""


@pytest.mark.slow
async def test_a_host_that_goes_ends_its_own_calls_and_no_other_clients(home, monkeypatch):
    """Two real shims. One host closes its stdin; the other's call runs on, and answers when it is ended."""
    fate = slow_polls(monkeypatch)
    async with served() as d:
        a, b = await asyncio.gather(Peer.shim(), Peer.shim())
        for who, name in ((a, "a"), (b, "b")):
            await who.begin()
            who.call("poll_task", task_id=name)
        await soon(lambda: fate == {"a": "running", "b": "running"}, "both calls run")
        assert await a.leave() == 0 and await a.said() == ""
        await soon(lambda: fate["a"] == "cancelled" and len(d.clients) == 1, "the first client's call has ended")
        assert fate["b"] == "running" and len(d.core.app.clients) == 2
        got = await b.answer(b.call("poll_task", task_id="quick"))
        assert got["result"]["structuredContent"]["stdout"] == "at once", got
        assert await b.leave() == 0


@pytest.mark.slow
async def test_progress_and_a_cancel_pass_through_the_shim(home, monkeypatch):
    monkeypatch.setattr(server, "_HEARTBEAT_S", 0.05)
    fate = slow_polls(monkeypatch)
    async with served():
        client = await Peer.shim()
        await client.begin()
        long = client.call("poll_task", meta={"progressToken": "p1"}, task_id="long")
        await client.answer(client.call("poll_task", task_id="quick"))
        await soon(lambda: fate == {"long": "running"}, "the call runs")
        async with asyncio.timeout(WAIT_S):
            while len(client.heard) < 3:
                client.heard.append(json.loads(await client.reader.readline()))
        assert [(h["method"], h["params"]["progressToken"], h["params"]["progress"]) for h in client.heard[:3]] == [
            ("notifications/progress", "p1", n) for n in (1, 2, 3)]
        assert "poll_task" in client.heard[0]["params"]["message"]
        client.tell("notifications/cancelled", requestId=long, reason="Esc")
        await soon(lambda: fate == {"long": "cancelled"}, "the cancel reached the call")
        got = await client.answer(client.call("poll_task", task_id="quick"))   # and the connection is as good as before
        assert got["result"].get("structuredContent", {}).get("stdout") == "at once", got
        assert await client.leave() == 0


@pytest.mark.slow
async def test_a_message_of_megabytes_passes_both_ways(home, monkeypatch):
    big = "é" * 3_000_000

    async def poll_task(self, task_id: str, wait: float = 0.0) -> ShellOutcome:
        assert task_id == big
        return ShellOutcome(phase="complete", block_state="cold", stdout=task_id)

    monkeypatch.setattr(core.ToolCall, "poll_task", poll_task)
    async with served():
        client = await Peer.shim()
        await client.begin()
        got = await client.answer(client.call("poll_task", task_id=big))
        assert got["result"].get("structuredContent", {}).get("stdout") == big, str(got)[:3000]
        assert await client.leave() == 0


@pytest.mark.parametrize("line", [b"\n", b"GET / HTTP/1.1\n", b"[1]\n", b'"x"\n', b"", b'{"wire_version": 1'])
async def test_what_says_no_hello_is_hung_up_on(home, line):
    async with served() as d:
        reader, writer = await asyncio.open_unix_connection(str(d.place.sock))
        writer.write(line)
        writer.write_eof()
        assert await asyncio.wait_for(reader.read(), WAIT_S) == b""
        assert not d.clients and d.leaving is None
        client, yes = await Peer.direct()
        assert yes["ok"] and await client.begin()


@pytest.mark.parametrize("wrong", [{"reach": "yes"}, {"reach": None}, {"envelope_max": 5}])
async def test_a_hello_with_a_setting_it_cannot_read_is_refused(home, wrong):
    async with served() as d:
        _client, no = await Peer.direct(**wrong)
        assert no["ok"] is False and no["reason"] == "hello" and not d.clients and d.leaving is None


async def test_who_connects_and_says_nothing_is_hung_up_on(home, monkeypatch):
    monkeypatch.setattr(daemon, "HELLO_S", 0.05)
    async with served() as d:
        reader, _writer = await asyncio.open_unix_connection(str(d.place.sock))
        assert await asyncio.wait_for(reader.read(), WAIT_S) == b"" and not d.strangers


# ---- when it ends ----------------------------------------------------------------------------------------------------

async def test_it_ends_once_nobody_and_nothing_needs_it_and_not_before(home):
    async with served(idle_exit_s=0.3) as d:
        client, _yes = await Peer.direct()
        await client.begin()
        await asyncio.sleep(0.6)
        assert d.leaving is None                      # a client that says nothing is one
        d.core.app.jobs_admitting.add("job-1")
        await client.leave()
        await soon(lambda: not d.clients, "the client has left")
        await asyncio.sleep(0.6)
        assert d.leaving is None                      # work is still under way, though nobody is connected
        d.core.app.jobs_admitting.clear()
        gone = time.monotonic()
        await soon(lambda: d.leaving is not None, "it ends")
        assert time.monotonic() - gone >= 0.2 and "no client and no work" in d.leaving
        assert not d.place.sock.exists()


async def test_another_versions_client_is_served_and_the_daemon_ends_when_it_is_free(home):
    """No client and no work is dropped for an upgrade; and none waits out the idle time either."""
    async with served(idle_exit_s=3600) as d:
        first, yes = await Peer.direct()
        assert yes["upgrade_pending"] is False
        newer, yes = await Peer.direct(code_hash="another")
        assert yes["ok"] is True and yes["upgrade_pending"] is True and yes["code_hash"] == daemon.code_hash()
        for client in (first, newer):
            await client.begin()
        _cli, about = await Peer.direct(control="status")
        assert (about["upgrade_pending"], about["clients"]) == (True, 2)
        d.core.app.jobs_admitting.add("job-1")
        await first.leave()
        await newer.leave()
        await soon(lambda: not d.clients, "both have left")
        third, yes = await Peer.direct(code_hash="another")   # work alone keeps it, and it takes clients meanwhile
        assert yes["ok"] is True
        await third.leave()
        await asyncio.sleep(0.2)
        assert d.leaving is None
        d.core.app.jobs_admitting.clear()
        began = time.monotonic()
        d._changed.set()
        await soon(lambda: d.leaving is not None, "it ends", 5.0)
        assert "another version" in d.leaving
    assert time.monotonic() - began < 2.0   # …and then it goes: the next client waits for its end


async def test_a_socket_that_a_cleaner_of_tmp_took_is_there_again(home, monkeypatch):
    monkeypatch.setattr(daemon, "LOOK_S", 0.1)
    async with served() as d:
        first, _yes = await Peer.direct()
        await first.begin()
        d.place.sock.unlink()
        await soon(d.place.sock.exists, "the socket is back")
        assert stat.S_IMODE(os.stat(d.place.sock).st_mode) == 0o600
        _second, yes = await Peer.direct()
        assert yes["ok"] is True and await first.tools() and len(d.clients) == 2


async def test_a_daemon_whose_directory_was_removed_ends_when_it_is_free_and_leaves_the_next_ones_alone(home, monkeypatch):
    monkeypatch.setattr(daemon, "LOOK_S", 0.1)
    async with served(idle_exit_s=3600) as d:
        client, _yes = await Peer.direct()
        await client.begin()
        shutil.rmtree(d.place.dir)
        await soon(lambda: d.unmet, "it knows that nobody can meet it")
        d.place.make()                    # another daemon's, by now
        d.place.sock.write_text("its socket")
        assert await client.tools() and d.leaving is None
        client.writer.close()
        await soon(lambda: d.leaving, "it ends once its client is gone, idle time or not")
        assert d.place.sock.read_text() == "its socket"
    d.place.sock.unlink()


@pytest.mark.parametrize("other", [{"code_hash": "another"}, {"wire_version": 2}, {"wire_version": None}], ids=str)
async def test_a_free_daemon_makes_room_for_another_version_at_once(home, other):
    async with served(idle_exit_s=3600) as d:
        client, no = await Peer.direct(**other)
        assert (no["ok"], no["leaving"], no["reason"]) == (False, True, "leaving")
        assert d.leaving is not None and not d.place.sock.exists() and not d.clients
        assert await client.reader.read() == b""


async def test_a_wire_it_does_not_speak_is_refused_while_it_is_in_use(home):
    async with served() as d:
        first, _yes = await Peer.direct()
        await first.begin()
        other, no = await Peer.direct(wire_version=2)
        assert (no["ok"], no["leaving"], no["reason"], no["wire_version"]) == (False, False, "wire_version", 1)
        assert "1 client" in no["notice"]
        assert f"hpc-bridge daemon stop --force --state-dir {state._state_dir()}`" in no["notice"]   # as it can be run
        assert await other.reader.read() == b"" and len(d.clients) == 1 and d.leaving is None
        assert await first.tools()


@pytest.mark.slow
async def test_a_shim_that_is_refused_tells_its_host_why(home, monkeypatch):
    """The host's first request gets an error with the reason; no second server starts beside the daemon."""
    async with served() as d:
        first, _yes = await Peer.direct()
        await first.begin()
        monkeypatch.setattr(daemon, "WIRE_VERSION", 2)   # the daemon's: the shim speaks 1
        client = await Peer.shim()
        no = await client.answer(client.ask("initialize"))
        assert "cannot talk to" in no["error"]["message"] and "--force" in no["error"]["message"]
        assert await client.process.wait() == 1 and "cannot talk to" in await client.said()
        assert len(d.clients) == 1


def test_a_host_that_is_gone_before_it_is_told_why_leaves_no_traceback():
    code = "import sys; from hpc_bridge import daemon; sys.exit(daemon._tell_the_host('there is none'))"
    out, gone = os.pipe()
    os.close(out)   # nobody reads what the shim writes
    got = subprocess.run([sys.executable, "-c", code], input='{"id": 1}\n', stdout=gone, stderr=subprocess.PIPE,
                         text=True, env={**os.environ, "PYTHONPATH": str(SRC)}, check=False)
    os.close(gone)
    assert (got.returncode, got.stderr) == (1, "hpc-bridge: there is none\n")


async def test_the_socket_is_the_users_alone_and_no_other_thread_pays_for_it(home, monkeypatch):
    """The umask is the whole process's: a directory another thread makes meanwhile must stay one its owner can enter."""
    masks, real = [], os.umask
    monkeypatch.setattr(os, "umask", lambda mask: (masks.append(mask), real(mask))[1])
    async with served() as d:
        assert stat.S_IMODE(os.stat(d.place.sock).st_mode) == 0o600
    assert 0o077 in masks and not any(mask & 0o700 for mask in masks), masks


@pytest.mark.slow
async def test_status_and_stop_say_what_it_is_there_for(home, capsys):
    async def cli(*argv: str) -> tuple[int, str]:
        code = await asyncio.to_thread(daemon.cli, list(argv))
        return code, capsys.readouterr().out

    assert await cli("status") == (1, "No hpc-bridge daemon is running.\n")
    assert await cli("stop") == (0, "No hpc-bridge daemon is running.\n")
    session = Core(_unbound_app())
    session.app.jobs_admitting |= {"job-1", "job-2"}
    async with served(session) as d:
        client, _yes = await Peer.direct(code_hash="another")
        await client.begin()
        code, said = await cli("status")
        assert code == 0
        for word in (str(os.getpid()), str(d.place.sock), "clients  1", "job being submitted: 2", daemon.code_hash(),
                     "this version", "pending", "up for"):
            assert word in said, said
        code, said = await cli("stop")
        assert code == 1 and "did not stop" in said and "1 client, job being submitted: 2" in said and "--force" in said
        assert d.leaving is None and await client.tools()
        stopping = asyncio.create_task(cli("stop", "--force"))
        await soon(lambda: d.leaving is not None, "it was told to end")
        assert await client.reader.read() == b""   # its client is hung up on, once
    code, said = await stopping
    assert code == 0 and f"(pid {os.getpid()}) stopped" in said, said


async def test_a_daemon_that_does_not_answer_is_said_to_run(home, capsys):
    place = Place.here()
    place.make()
    held = os.open(place.dir, os.O_RDONLY)
    state._try_lock(held)
    try:
        assert daemon.cli(["status"]) == 1 and daemon.cli(["stop", "--force"]) == 1
    finally:
        os.close(held)
    assert capsys.readouterr().out.count("it does not answer") == 2


# ---- what it stays for -----------------------------------------------------------------------------------------------

class _Driver:
    """A job of hpc-bridge's own that is a block."""

    def __init__(self, asked: bool = True, over: bool = False) -> None:
        self.asked, self.over, self.late = asked, over, False
        self.looks: list[bool] = []   # whether each might have submitted a job

    def gone(self):
        return Gone("it ended") if self.over else None

    def outlived(self) -> bool:
        return self.late

    async def advance(self, *, force: bool = False, submit: bool = True) -> None:
        self.looks.append(submit)
        self.over = True


async def test_a_block_nobody_can_ask_about_counts_until_its_time_is_over(home):
    """The sign-in expired, or the endpoint is gone: no look ever says that the job ended."""
    session, bound = _facilities("anvil")
    app = session.app.on(bound["anvil"])
    warmth._shape_runtime(app, "compute").block.driver = driver = _Driver()
    assert session.obligations() == {"compute block": 1}
    driver.late = True
    assert session.obligations() == {}
    await session.close()


async def test_a_block_let_go_of_counts_until_its_time_is_over_and_the_loop_that_ends_it_does_not(home, monkeypatch):
    """After a switch of terms the old block's job is ended in the background: nobody can, once the sign-in expired."""
    async def refused(_app):
        raise RuntimeError("no channel to the scheduler")

    monkeypatch.setattr(counterpart_driver, "LEAVING_EVERY_S", 0.01)
    monkeypatch.setattr(counterpart_driver, "end_switched", refused)
    session, bound = _facilities("anvil")
    app = session.app.on(bound["anvil"])
    app.leaving.append(driver := _Driver())
    counterpart_driver.watch_leaving(app)
    assert app.reconciler.running("session-block-leaving") and session.obligations() == {"block being given up": 1}
    driver.late = True
    await asyncio.sleep(0.05)
    assert app.reconciler.running("session-block-leaving") and session.obligations() == {}
    await session.close()


async def test_what_waits_for_an_answer_from_a_block_counts_an_hour_longer_than_the_block(home):
    """A command is out and the sign-in expired: its task waits for good, for a block that is long over."""
    session, bound = _facilities("anvil")
    app = session.app.on(bound["anvil"])

    def later(hours: float) -> None:
        session._ran_at -= hours * 3600
        for task in app.reconciler._began:
            app.reconciler._began[task] -= hours * 3600

    for kind in ("batch", "batch-row", "session-block-command"):
        app.reconciler.start(kind, asyncio.sleep(3600))
    waiting = {"batch": 1, "batch-row": 1, "session-block-command": 1}
    assert session.obligations() == waiting   # with no block yet
    warmth._shape_runtime(app, "compute").block.driver = driver = _Driver()
    later(5)
    assert session.obligations() == {"compute block": 1, **waiting}   # however long they take, while it can run
    driver.late = True
    later(0.9)
    assert session.obligations() == waiting   # their last answers may still be read…
    later(0.2)
    assert session.obligations() == {}   # …but not for good
    await session.close()


async def test_a_look_at_the_blocks_goes_on_while_the_ledger_is_in_use(home):
    session, bound = _facilities("anvil")
    driver = _Driver()
    warmth._shape_runtime(session.app.on(bound["anvil"]), "compute").block.driver = driver

    def busy() -> bool:
        raise ledger.LedgerBusy("another process writes")

    driver.outlived = busy
    assert session.obligations() == {"compute block": 1}
    session.look_at_blocks()
    await soon(lambda: driver.looks, "it looked all the same")
    await session.close()


async def test_a_block_of_its_own_counts_until_the_scheduler_said_it_ended(home):
    """Nobody calls once the clients are gone, so the session itself looks."""
    session, bound = _facilities("anvil")
    app = session.app.on(bound["anvil"])
    rt = warmth._shape_runtime(app, "compute")
    assert session.obligations() == {}
    rt.block.driver = driver = _Driver(asked=False)
    assert session.obligations() == {}   # nothing was submitted
    session.look_at_blocks()
    assert not driver.looks and not app.reconciler.running()
    driver.asked = True
    assert session.obligations() == {"compute block": 1}
    session.look_at_blocks()
    session.look_at_blocks()   # (one at a time)
    assert session.obligations() == {"compute block": 1}   # the look itself is nothing to stay for
    await soon(lambda: driver.looks, "it looked")
    assert driver.looks == [False] and session.obligations() == {}   # once, and a look never submits
    await session.close()


@pytest.mark.parametrize(("since", "cold_since", "proof", "stands"), [
    (None, None, None, False),        # never asked for
    (None, 100, None, True),          # asked for, and in the queue
    (None, 3600 + 90, None, True),    # …for longer than it can run: it may start yet
    (None, 25 * 3600 + 90, None, False),   # …for a day longer: nobody will say what became of it
    (1800, None, 10, True),           # up, and in use a moment ago
    (1800, None, 700, False),         # up, idle past its window: its endpoint released it
    (3600 + 90, None, 10, False)],    # past its walltime
    ids=["none", "queued", "queued-long", "queued-for-good", "up", "idle", "past-walltime"])
async def test_a_block_behind_globus_compute_counts_as_long_as_the_clock_gives_it(home, since, cold_since, proof, stands):
    session, bound = _facilities("anvil")
    app = session.app.on(bound["anvil"])
    rt = warmth._shape_runtime(app, "compute")
    rt.user_endpoint_config["walltime"] = "01:00:00"
    now = time.monotonic()
    rt.block.since, rt.block.cold_since, rt.block.warm_confirmed_at = (
        None if t is None else now - t for t in (since, cold_since, proof))
    idle = warmth._idle_window(app)
    assert idle and idle + warmth._IDLE_GRACE_S < 700
    assert warmth.block_stands(app, "compute", rt) is stands
    assert session.obligations() == ({"compute block": 1} if stands else {})
    await session.close()


async def test_work_with_an_end_counts_and_a_standing_loop_does_not(home):
    session = Core(_unbound_app())
    keep = session.app.reconciler
    keep.start("swarm loop", asyncio.sleep(3600), standing=True)
    assert session.obligations() == {}
    ends = [keep.start("batch", asyncio.sleep(3600), key=str(n)) for n in (1, 2)]
    assert session.obligations() == {"batch": 2}
    for task in ends:
        task.cancel()
    await asyncio.wait(ends)
    assert session.obligations() == {}
    await session.close()


def _swarm(led: Ledger, owner: Owner, sid: str = "swm-00000000000a", *, signed: bool = True, **row) -> str:
    """An open swarm that `owner`'s process runs, its job submitted: 1 h of walltime, and 3 h until its deadline."""
    now = time.time()
    terms = SwarmTerms(coordinator="agent-1", agents=1, jobs=1, nodes_per_job=1, walltime="01:00:00", request="qsub",
                       hours_per_agent=1.0, deadline_hours=3.0, cap=1.0, rate=1.0, worst_case=1.0, max_nodes=1,
                       max_jobs=1)
    led.ask_swarm(sid, facility="crux", endpoint_id="ep-crux", root_id="r", coordinator="agent-1", identity="u@x",
                  terms=terms.model_dump(), digest=sid, owner=owner)
    if signed:
        led.add_swarm_confirm(sid, digest=sid, identity="u@x", nonce=None, id_token="x", iat=now)
    led.update_swarm(sid, **{"state": "open", "job_id": "job-00000000000a", "heartbeat": now, "opened_at": now,
                             "coordinator_call": now, **row})
    return sid


async def test_the_swarms_this_process_runs_count_and_no_others(home):
    led = Ledger.open(home)
    session = Core(_unbound_app())
    _swarm(led, Owner.here(), "swm-00000000000b", job_id=None)            # not submitted
    _swarm(led, Owner(Owner.here().host, 1), "swm-00000000000c")          # another process's
    assert session.obligations() == {}
    sid = _swarm(led, Owner.here())
    assert session.obligations() == {"swarm": 1}
    led.update_swarm(sid, state="closing")
    assert session.obligations() == {"swarm": 1}
    led.update_swarm(sid, state="closed")
    assert session.obligations() == {}
    await session.close()
    led.close()


@pytest.mark.parametrize("row", [{"state": "closing", "job_id": "submitting"}, {"state": "open"}],
                         ids=["closing", "open"])
@pytest.mark.parametrize(("signed", "hours"), [(True, 4), (False, 48)], ids=["signed", "no-sign-in-on-record"])
async def test_a_swarm_nobody_closes_counts_until_its_job_can_run_no_more(home, monkeypatch, row, signed, hours):
    """Its loop is what closes it, and that may have stopped, or may get no answer from the facility for good."""
    led = Ledger.open(home)
    session = Core(_unbound_app())
    sid = _swarm(led, Owner.here(), signed=signed, **row)
    real = time.time
    for later, there in ((hours - 0.1, {"swarm": 1}), (hours + 0.1, {})):   # its deadline, and its walltime
        with monkeypatch.context() as m:
            m.setattr(time, "time", lambda later=later: real() + later * 3600)
            assert session.obligations() == there
    led.update_swarm(sid, terms='{"agents": "as no version here writes it"}')
    assert session.obligations() == {}   # nothing here could look after it
    await session.close()
    led.close()


async def test_a_ledger_in_use_is_not_taken_for_no_work_and_a_damaged_one_keeps_nothing(home, monkeypatch):
    session = Core(_unbound_app())
    with monkeypatch.context() as m:
        def busy(_app):
            raise ledger.LedgerBusy("another process writes")

        m.setattr(core.ledger_session, "ledger_if_any", busy)
        assert session.obligations() == {"swarm": 1}
    (home / "ledger.sqlite3").write_bytes(b"not a database" * 100)
    with pytest.raises(ledger.LedgerError):
        core.ledger_session.ledger_if_any(session.app)
    assert session.obligations() == {}   # nothing in it could be looked after, and the daemon would never end for it
    await session.close()


# ---- real shims and the daemon they start ----------------------------------------------------------------------------

def _console(*argv: str, **env: str) -> subprocess.CompletedProcess[str]:
    """`hpc-bridge …` in the user's terminal."""
    code = f"import sys; sys.argv = ['hpc-bridge', *{argv!r}]; {SHIM}"
    return subprocess.run([sys.executable, "-c", code], env={**os.environ, **env}, capture_output=True, text=True,
                          timeout=60, check=False)


@pytest.mark.slow
async def test_a_hundred_cold_starts_make_one_daemon(home):
    """A hundred hosts start hpc-bridge at the same moment, with no daemon there."""
    shims = await asyncio.gather(*(Peer.shim() for _ in range(100)))

    async def round_trip(client: Peer) -> int:
        await client.begin()
        got = await client.answer(client.call("status"))
        assert not got["result"].get("isError"), got
        return len(await client.tools())

    assert await asyncio.gather(*map(round_trip, shims)) == [18] * 100
    pid, = started(home)
    _cli, about = await Peer.direct(control="status")
    assert (about["pid"], about["clients"]) == (pid, 100)
    assert await asyncio.gather(*(c.leave() for c in shims)) == [0] * 100
    assert set(await asyncio.gather(*(c.said() for c in shims))) == {""}
    assert started(home) == [pid] and running(pid)


@pytest.mark.slow
async def test_a_thread_that_waits_for_nobody_does_not_hold_up_the_end(home):
    """A client that left while the user was signing in leaves a thread that waits for the browser."""
    place = Place.here()
    place.make()
    code = f"""
import asyncio, time
from hpc_bridge import core, daemon
real = core.Core.start
async def start(**kw):
    asyncio.get_running_loop().run_in_executor(None, time.sleep, 60)
    return await real(**kw)
core.Core.start = start
daemon.run({str(place.dir)!r})
"""
    with open(home / "daemon.log", "w") as log:
        child = subprocess.Popen([sys.executable, "-c", code], stdout=log, stderr=log)
    await soon(place.sock.exists, "it serves")
    said = await asyncio.to_thread(_console, "daemon", "stop")
    assert said.returncode == 0 and "stopped" in said.stdout, said
    assert await asyncio.to_thread(child.wait, 5.0) == 0 and not place.dir.exists()


@pytest.mark.slow
def test_a_daemon_that_is_slow_to_start_is_waited_for(home, monkeypatch):
    """It is a server like any other: one of this client's own would be no quicker."""
    monkeypatch.setattr(daemon, "START_S", 0.2)
    link = daemon._attach(Place.here(), home)
    link.sock.close()
    assert link.ack["ok"] is True and len(started(home)) == 1
    monkeypatch.setattr(daemon, "BIRTH_S", 0.2)
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "another")
    with pytest.raises(NoDaemon, match="did not listen within"):
        daemon._attach(Place.here(), home)
    until(lambda: len(started(home)) == 2, "the second one came all the same")   # (so the fixture ends it)


def test_a_daemon_that_ends_as_soon_as_it_is_met_is_not_started_for_ever(home, monkeypatch):
    """One that fails once it listens."""
    monkeypatch.setattr(daemon, "_greeted", lambda *_: None)
    longest, by = time.monotonic() + daemon.START_S + daemon.BIRTH_S, []

    def start(_place, _state_dir, *until):
        by.append(*until or [math.inf])
        assert len(by) < 10, "one after another"

    monkeypatch.setattr(daemon, "_start", start)
    with pytest.raises(NoDaemon, match="ended at once, twice"):
        daemon._attach(Place.here(), home)
    assert len(by) == 2 and max(by) < longest + 1


@pytest.mark.slow
def test_a_client_whose_code_is_not_the_installed_one_starts_two_daemons_at_most(home, monkeypatch):
    """Run from a checkout, its daemon (`-P`) is the installation's: each is of another version, and makes room."""
    monkeypatch.setattr(daemon, "code_hash", lambda: "of-the-checkout")
    real, starts = daemon._start, []

    def start(*args):
        starts.append(1)
        assert len(starts) < 4, "one after another"
        real(*args)

    monkeypatch.setattr(daemon, "_start", start)
    with pytest.raises(NoDaemon, match="ended at once, twice"):
        daemon._attach(Place.here(), home)
    assert len(started(home)) == 2


def test_a_client_that_waits_for_a_daemon_does_not_keep_the_others_from_starting_one(home, monkeypatch):
    """`daemon.lock` is the whole state dir's, clients with other settings among them. One that runs and answers late
    is waited for without it."""
    monkeypatch.setattr(daemon, "START_S", 0.3)
    monkeypatch.setattr(Place, "alive", lambda _self: True)
    free = []

    def greeted(*_):
        with daemon._start_lock(home) as lock:
            free.append(lock is not None)

    monkeypatch.setattr(daemon, "_greeted", greeted)
    with pytest.raises(NoDaemon, match="none answered in time"):
        daemon._attach(Place.here(), home)
    assert len(free) > 1 and all(free)


def test_a_daemon_that_another_client_starts_is_waited_for_as_long(home, monkeypatch):
    """Else a slow start gives every client but one a server of its own, which is no quicker."""
    monkeypatch.setattr(daemon, "START_S", 0.2)
    monkeypatch.setattr(daemon, "BIRTH_S", 1.0)
    monkeypatch.setattr(daemon, "_greeted", lambda *_: "the daemon" if time.monotonic() > up else None)
    monkeypatch.setattr(daemon, "_start", lambda *_: pytest.fail("the other client is starting one"))
    with daemon._start_lock(home) as lock:
        os.write(lock, Place.here().dir.name.encode())
        up = time.monotonic() + 0.6
        assert daemon._attach(Place.here(), home) == "the daemon"
        up, began = math.inf, time.monotonic()
        with pytest.raises(NoDaemon, match="none answered in time"):
            daemon._attach(Place.here(), home)
        assert 0.8 < time.monotonic() - began < 3   # never for good


@pytest.mark.parametrize("holds", ["", "0000-another-daemon"])
def test_a_lock_that_starts_no_daemon_for_this_client_is_not_waited_for_longer(home, monkeypatch, holds):
    """Another client that waits too holds it for a moment, and one with other settings starts a daemon of its own."""
    monkeypatch.setattr(daemon, "START_S", 0.2)
    with daemon._start_lock(home) as lock:
        os.write(lock, holds.encode())
        began = time.monotonic()
        with pytest.raises(NoDaemon, match="none answered in time"):
            daemon._attach(Place.here(), home)
        assert time.monotonic() - began < 1
    with daemon._start_lock(home):
        assert (home / "daemon.lock").read_text() == ""   # what a killed client left there says nothing any more


async def test_clients_that_wait_together_for_a_hung_daemon_wait_no_longer_than_one(home, monkeypatch):
    monkeypatch.setattr(daemon, "START_S", 0.5)
    place = Place.here()
    place.make()
    with socket.socket(socket.AF_UNIX) as hung:   # it takes connections, and answers none
        hung.bind(str(place.sock))
        hung.listen(16)
        os.chmod(place.sock, 0o600)
        held = os.open(place.dir, os.O_RDONLY)
        state._try_lock(held)
        began = time.monotonic()
        said = await asyncio.gather(*(asyncio.to_thread(daemon._attach, place, home) for _ in range(6)),
                                    return_exceptions=True)
        assert all(isinstance(exc, NoDaemon) for exc in said) and time.monotonic() - began < 2
        os.close(held)
    place.sock.unlink()


@pytest.mark.slow
def test_a_daemon_loads_all_of_its_version_before_it_serves(home):
    """An update in place changes the files under one that has work to look after for days."""
    code = """
import pathlib, sys
from hpc_bridge import daemon, node_install, row_engine, server
daemon._load_all()
root = pathlib.Path(daemon.__file__).parent
names = {".".join(("hpc_bridge", *p.relative_to(root).with_suffix("").parts)).removesuffix(".__init__")
         for p in root.rglob("*.py")}
print(sorted(names - set(sys.modules)))
pathlib.Path.read_bytes = pathlib.Path.read_text = row_engine.resources.files = None   # nothing is read from here on
print(len(node_install.shipped()) > 10_000 and len(row_engine.wrapper_code()) > 1000
      and len(row_engine.read_wrapper(name="chunk_slots.sh")) > 1000
      and min(len(server._guidance_text()), len(server._reach_guidance_text())) > 1000)
"""
    said = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert said.split("\n")[:2] == ["[]", "True"], said


@pytest.mark.slow
async def test_a_killed_daemon_is_replaced_at_once_and_its_swarm_goes_on(home, monkeypatch):
    """SIGKILL: its client is told, and the next one finds a new daemon that already runs the dead one's swarm. That
    daemon outlives its idle time for the swarm alone, and ends once the swarm has."""
    client = await Peer.shim()
    await client.begin()
    dead, = started(home)
    led = Ledger.open(home)
    sid = _swarm(led, Owner(Owner.here().host, dead, ledger.proc_start(dead)))
    place = Place.here()
    assert [stat.S_IMODE(os.stat(p).st_mode) for p in (place.dir, place.sock, home / "daemon.log",
                                                       home / "daemon.lock")] == [0o700, 0o600, 0o600, 0o600]
    os.kill(dead, signal.SIGKILL)
    assert await asyncio.wait_for(client.process.wait(), WAIT_S) == 1
    assert f"the daemon (pid {dead}) ended while this client was connected" in await client.said()
    assert place.sock.exists() and not place.alive()   # what a kill leaves

    client = await Peer.shim(HPC_BRIDGE_DAEMON_IDLE_S="0.5")
    await client.begin()
    assert started(home)[0] == dead and len(started(home)) == 2
    new = started(home)[1]
    await soon(lambda: led.swarm(sid)["owner_pid"] == new, "the new daemon took the swarm over", 5.0)
    assert await client.leave() == 0
    await asyncio.sleep(2.0)
    assert running(new)
    said = await asyncio.to_thread(_console, "daemon", "status")
    assert said.returncode == 0 and "swarm: 1" in said.stdout and "clients  0" in said.stdout, said
    led.update_swarm(sid, state="closed", job_id=None)
    await soon(lambda: not running(new), "it ended")
    assert not place.dir.exists() and "no client and no work" in (home / "daemon.log").read_text()
    led.close()


@pytest.mark.slow
async def test_an_upgrade_waits_for_the_old_versions_clients_and_starts_the_new_one_after(home, tmp_path):
    """Two installations of hpc-bridge that differ by one file."""
    newer = tmp_path / "newer"
    shutil.copytree(SRC / "hpc_bridge", newer / "hpc_bridge", ignore=shutil.ignore_patterns("__pycache__"))
    (newer / "hpc_bridge" / "one_more.py").write_text("")
    old = await Peer.shim()
    await old.begin()
    first, = started(home)
    new = await Peer.shim(PYTHONPATH=str(newer))
    await new.begin()
    assert started(home) == [first] and await new.leave() == 0
    assert "runs another version of hpc-bridge" in await new.said()
    assert await old.tools() and await old.leave() == 0
    await soon(lambda: not running(first), "the old daemon ended, with nobody left")
    new = await Peer.shim(PYTHONPATH=str(newer))
    await new.begin()
    assert started(home)[0] == first and len(started(home)) == 2 and await new.leave() == 0
    old = await Peer.shim()   # and back: a free daemon of another version is replaced in the same start
    await old.begin()
    assert len(started(home)) == 3 and await old.leave() == 0 and await old.said() == ""


@pytest.mark.slow
async def test_the_users_stop_ends_the_real_daemon_and_the_next_client_starts_another(home):
    client = await Peer.shim()
    await client.begin()
    pid, = started(home)
    said = await asyncio.to_thread(_console, "daemon", "stop")
    assert said.returncode == 1 and "1 client" in said.stdout and running(pid), said
    said = await asyncio.to_thread(_console, "daemon", "stop", "--force", "--state-dir", str(home),
                                   HPC_BRIDGE_STATE_DIR="", HPC_BRIDGE_ACCOUNT="not-the-clients")
    assert said.returncode == 0 and f"(pid {pid}) stopped" in said.stdout and not running(pid), said
    assert await asyncio.wait_for(client.process.wait(), WAIT_S) == 1
    again = await Peer.shim()
    await again.begin()
    assert len(started(home)) == 2 and await again.leave() == 0
    os.kill(started(home)[1], signal.SIGTERM)
    await soon(lambda: not running(started(home)[1]), "a SIGTERM ends it")
    assert "it was sent SIGTERM" in (home / "daemon.log").read_text() and not Place.here().dir.exists()


@pytest.mark.slow
async def test_with_the_daemon_off_a_client_is_served_as_before_and_none_is_started(home):
    client = await Peer.shim(HPC_BRIDGE_DAEMON="0")
    assert (await client.begin())["serverInfo"]["name"] == "endpoint" and len(await client.tools()) == 18
    assert await client.leave() == 0
    assert started(home) == [] and not Path(os.environ["HPC_BRIDGE_DAEMON_DIR"]).exists()
    assert not (home / "daemon.lock").exists()


def test_the_setting_is_on_unless_it_is_turned_off(home, monkeypatch, capsys):
    for value, on in ((None, True), ("", True), ("1", True), ("on", True), ("0", False), ("off", False), ("NO", False)):
        if value is None:
            monkeypatch.delenv("HPC_BRIDGE_DAEMON")
        else:
            monkeypatch.setenv("HPC_BRIDGE_DAEMON", value)
        assert config.daemon() is on
    assert capsys.readouterr().err == ""
    monkeypatch.setenv("HPC_BRIDGE_DAEMON", "maybe")
    assert config.daemon() is True and "HPC_BRIDGE_DAEMON='maybe'" in capsys.readouterr().err
