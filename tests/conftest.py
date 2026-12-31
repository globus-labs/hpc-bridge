"""Shared test fixtures."""
import asyncio.base_events
import atexit
import contextlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
import types
from pathlib import Path

import pytest

# The developer's own Globus Compute dir — its storage.db holds their tokens — as it is before any test moves HOME.
# Nothing in the unit tier may open, list, create or change anything under it. PREVENTED: from this module's import
# on — so collection-time module code and session fixtures too — the SDK (GLOBUS_COMPUTE_USER_DIR, which
# globus-compute-sdk 4.18 reads at every call) and hpc-bridge's endpoint CLI dir (HPC_BRIDGE_USER_DIR) point at a
# scratch dir, the guard is on, and each test then gets a dir of its own (`_isolate_hpc_bridge_state`). DETECTED: this
# audit hook records any path under the real dir that is touched anyway — opened, listed, created, removed, renamed,
# its mode or times changed; a relative path resolved against the working directory — and the session fails at its
# end if one was (`_never_the_real_globus_compute_store`).
_REAL_GC = {str(Path.home() / ".globus_compute"), os.path.realpath(Path.home() / ".globus_compute")}
_GC_EVENTS = frozenset({"open", "sqlite3.connect", "os.mkdir", "os.rmdir", "os.listdir", "os.scandir", "os.remove",
                        "os.rename", "os.chmod", "os.utime", "os.truncate", "shutil.rmtree", "shutil.copyfile"})
_GC_TOUCHED: list[tuple[str, str]] = []
# ...and the fixed SSH control dirs the product falls back to when a state dir's path is too long for a socket
# (config._short_control_dir: ~/.hpc-bridge/cm, else /tmp/hpcb-cm-<uid>): the developer's own, which a live server's
# ControlMaster sockets use and every pytest-xdist worker would share. PREVENTED: `_isolate_hpc_bridge_state` keeps
# each test's control dir in its own state dir. DETECTED: the same audit hook, failing the session at its end
# (`_never_the_real_control_dir`; found 2026-12-08: 38 tests made and chmod-ed the real ~/.hpc-bridge/cm).
_REAL_CM = {str(Path.home() / ".hpc-bridge" / "cm"), os.path.realpath(Path.home() / ".hpc-bridge" / "cm")}
if hasattr(os, "getuid"):
    _REAL_CM |= {f"/tmp/hpcb-cm-{os.getuid()}", os.path.realpath(f"/tmp/hpcb-cm-{os.getuid()}")}
    # ...and the directory of the developer's own daemons (hpc_bridge.daemon), which a test never meets or stops
    _REAL_CM |= {f"/tmp/hpcb-{os.getuid()}", os.path.realpath(f"/tmp/hpcb-{os.getuid()}")}
_CM_TOUCHED: list[tuple[str, str]] = []

os.environ["HPC_BRIDGE_TEST_GUARD"] = "1"
# The run's own state dir, always: two runs at once never share one, even when both were given the same
# HPC_BRIDGE_STATE_DIR (a shell that exports it). Made by the process pytest started in (under pytest-xdist the
# controller, whose workers inherit it), which removes it as it ends. Inside a dir the caller gave, it is kept to be read.
if not os.environ.get("PYTEST_XDIST_WORKER"):
    if _given := os.environ.get("HPC_BRIDGE_STATE_DIR"):
        os.makedirs(_given, mode=0o700, exist_ok=True)
        os.environ["HPC_BRIDGE_STATE_DIR"] = tempfile.mkdtemp(prefix="run-", dir=_given)
    else:
        os.environ["HPC_BRIDGE_STATE_DIR"] = tempfile.mkdtemp(prefix="hpcb-test-state-")
        atexit.register(shutil.rmtree, os.environ["HPC_BRIDGE_STATE_DIR"], True)
# Under pytest-xdist (`-n auto`) every worker inherits the same HPC_BRIDGE_STATE_DIR: each takes a subdirectory of its
# own (gw0, gw1, ...), set here before anything opens the state dir, so no two workers share a file, a lock or a ledger.
if _worker := os.environ.get("PYTEST_XDIST_WORKER"):
    os.environ["HPC_BRIDGE_STATE_DIR"] = os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], _worker)
    os.makedirs(os.environ["HPC_BRIDGE_STATE_DIR"], mode=0o700, exist_ok=True)
# The reach tools are opt-in (config.reach, read once as hpc_bridge.server is imported): the unit tier's `server.mcp`
# registers every tool, since many tests call the reach tools through it. tests/test_reach_opt_in.py builds servers of
# its own to test the default, reach off. An AppCtx a test builds is reach off (its default) unless the test says so.
os.environ["HPC_BRIDGE_REACH"] = "1"
# A server a test starts as a process is one of its own, and ends with it: no daemon outlives a test. tests/test_daemon.py
# turns the daemon on, for a directory of its own, and ends what it started.
os.environ["HPC_BRIDGE_DAEMON"] = "0"
# Shared fixtures in tests/support/ (moved out of test files) keep pytest's assertion rewriting, as they had in a test
# module: registered before anything imports them.
pytest.register_assert_rewrite("tests.support")
_SCRATCH_GC = tempfile.mkdtemp(prefix="hpcb-test-gc-")
os.environ["GLOBUS_COMPUTE_USER_DIR"] = _SCRATCH_GC
os.environ["HPC_BRIDGE_USER_DIR"] = _SCRATCH_GC
atexit.register(shutil.rmtree, _SCRATCH_GC, True)


def _gc_hit(event: str, args: tuple, roots: set[str] = _REAL_GC) -> str | None:
    """The path under one of `roots` (the real Globus Compute dir unless told) that this audit event touches, or None
    (pure: records nothing)."""
    if event not in _GC_EVENTS or not args or not isinstance(args[0], str | bytes | os.PathLike):
        return None
    try:
        p = os.fsdecode(args[0])
        p = p if os.path.isabs(p) else os.path.abspath(p)
    except (TypeError, ValueError, OSError):
        return None
    return p if any(p == r or p.startswith(r + os.sep) for r in roots) else None


def _gc_audit(event: str, args: tuple) -> None:
    if event in _GC_EVENTS and (p := _gc_hit(event, args)) is not None:
        _GC_TOUCHED.append((event, p))
    if event in _GC_EVENTS and (p := _gc_hit(event, args, _REAL_CM)) is not None:
        _CM_TOUCHED.append((event, p))


sys.addaudithook(_gc_audit)

# The hosted services. Stewards and node telemetry are on by default (config.STEWARDS_DEFAULT, TELEMETRY_DEFAULT; the
# user's decision of 2026-12-16), so every AppCtx a test builds, and the unit tier's server, places stewards and reads
# their mailboxes — and the unit tier reaches neither the hosted Academy exchange (exchange.DEFAULT_URL) nor Globus (its
# Auth refreshes the exchange's token; Compute; Search), for them or for anything else. PREVENTED: a name lookup of one
# of them in this process is refused by the audit hook below with the resolver's own error (socket.gaierror), which
# every client reads as no network: a placement then answers "no steward" (`no_exchange_consent`, `mailbox`), the path vault
# `Planned/Stewards.md` R2 makes first-class. DETECTED: each refused lookup is recorded with its test, and the session
# fails at its end (`_never_the_hosted_services`). A test that needs an exchange serves Academy's own on 127.0.0.1
# (tests/test_steward_exchange.py), which is never refused.
_HOSTED = ("exchange.academy-agents.org", "globus.org", "globuscs.info", "globus.net")
_HOSTED_EVENTS = frozenset({"socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyname_ex"})
_HOSTED_LOOKED_UP: list[tuple[str, str]] = []
_CURRENT_TEST = [""]


def _hosted(host: object) -> str | None:
    """The hosted service `host` names (it or a subdomain of one of _HOSTED), or None (pure: records nothing)."""
    try:
        name = (os.fsdecode(host) if isinstance(host, bytes) else str(host)).lower().rstrip(".")
    except (TypeError, ValueError):
        return None
    return name if host is not None and any(name == h or name.endswith("." + h) for h in _HOSTED) else None


def _hosted_audit(event: str, args: tuple) -> None:
    if event in _HOSTED_EVENTS and args and (name := _hosted(args[0])) is not None:
        _HOSTED_LOOKED_UP.append((name, _CURRENT_TEST[0]))
        import socket

        raise socket.gaierror(socket.EAI_NONAME, f"the unit tier never reaches {name} (tests/conftest.py)")


sys.addaudithook(_hosted_audit)
# ...and no proxy to go around it: with HTTPS_PROXY set, a client asks the proxy for the hosted name and never looks it
# up here (the review of #390). Dropped before any test runs; a test that wants a proxy sets one itself.
for _k in [k for k in os.environ if k.lower() in ("http_proxy", "https_proxy", "all_proxy", "ftp_proxy")]:
    del os.environ[_k]


@pytest.fixture(autouse=True)
def _name_the_test_for_the_hosted_guard(request):
    _CURRENT_TEST[0] = request.node.nodeid
    yield
    _CURRENT_TEST[0] = ""


@pytest.fixture(autouse=True, scope="session")
def _never_the_hosted_services():
    from urllib.parse import urlsplit

    from hpc_bridge import exchange

    assert _hosted(urlsplit(exchange.DEFAULT_URL).hostname), exchange.DEFAULT_URL   # the guard covers the real one
    yield
    assert not _HOSTED_LOOKED_UP, f"tests looked up a hosted service: {sorted(set(_HOSTED_LOOKED_UP))[:10]}"


@pytest.fixture(autouse=True, scope="session")
def _never_the_real_globus_compute_store():
    yield
    assert not _GC_TOUCHED, f"tests touched the real Globus Compute dir: {sorted(set(_GC_TOUCHED))[:10]}"


@pytest.fixture(autouse=True, scope="session")
def _never_the_real_control_dir():
    yield
    assert not _CM_TOUCHED, f"tests touched the real SSH control dir, or daemons': {sorted(set(_CM_TOUCHED))[:10]}"


@pytest.fixture(autouse=True)
def _isolate_hpc_bridge_state(monkeypatch, tmp_path, request):
    """Point ALL of hpc-bridge's local state — the whole ~/.hpc-bridge tree: `endpoints.json`
    (login-node pins), `facilities.json` (the local-discovery cache), the ledger and the SSH
    control-socket dir — at a per-test tmp dir. So no test reads stale entries or WRITES into the developer's real
    state (a test once polluted the real facilities.json before this existed). Belt-and-suspenders:
    the code defaults to ~/.hpc-bridge; this just relocates it via HPC_BRIDGE_STATE_DIR (and, with
    HPC_BRIDGE_TEST_GUARD=1, state._state_dir refuses the default — a child process inherits both, so it never
    trips)."""
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "hpc-bridge-state"))
    monkeypatch.setenv("HPC_BRIDGE_TEST_GUARD", "1")  # state._state_dir refuses the real one while it is set
    # a developer's shared socket dir (the live runner's ~/.hpc-bridge/cm) never reaches a test: the state's own
    monkeypatch.delenv("HPC_BRIDGE_SSH_CONTROL_DIR", raising=False)
    # ...and the Globus Compute SDK's own dir (its token store, storage.db): globus-compute-sdk 4.18 reads
    # GLOBUS_COMPUTE_USER_DIR at every call (sdk/compute_dir.py); hpc-bridge's endpoint CLI dir follows it
    gc = str(tmp_path / "globus-compute")
    monkeypatch.setenv("GLOBUS_COMPUTE_USER_DIR", gc)
    monkeypatch.setenv("HPC_BRIDGE_USER_DIR", gc)
    # ...and the SSH control dir with the state: every tmp_path is too long for a socket's path, so the product would
    # take its fixed fallback (~/.hpc-bridge/cm, else /tmp/hpcb-cm-<uid>; `_REAL_CM` above). With the length budget
    # lifted the control dir stays this test's own; a test of the fallback itself is marked `real_control_budget`.
    if not request.node.get_closest_marker("real_control_budget"):
        from hpc_bridge import config

        monkeypatch.setattr(config, "_CONTROL_PATH_BUDGET", 10_000)
    # ...and this machine's own Pythons never run the node program: a test's node has those the test gives it (the
    # stand-ins of tests/support/node_home.py)
    from hpc_bridge import node_install

    monkeypatch.setattr(node_install, "SYSTEM_PYTHONS", "/nonexistent/python3")
    yield


@pytest.fixture(autouse=True)
def _no_live_registry(monkeypatch, tmp_path, request):
    """The unit tier is HERMETIC: no test may reach the live Globus Search registry, nor write the developer's
    real catalog cache (~/.hpc-bridge/catalog-cache). Found 2026-09-05: 13 tests patched `server.make_catalog`
    — a dead re-export (the callers use `binding.make_catalog`) — so the fakes were never consulted, the live
    index answered, and the tier went red the day the registry changed (#92). Two guards: the catalog cache is
    relocated (`CLAUDE_PLUGIN_DATA`), and `binding.make_catalog` raises unless the test patches it itself or
    opts in with `@pytest.mark.real_catalog`."""
    monkeypatch.setenv("CLAUDE_PLUGIN_DATA", str(tmp_path / "plugin-data"))
    if request.node.get_closest_marker("real_catalog"):
        return
    from hpc_bridge import binding

    def _unpatched():
        raise AssertionError("unit tests must patch binding.make_catalog (the live registry is off-limits here); "
                             "mark the test @pytest.mark.real_catalog if it really needs it")

    monkeypatch.setattr(binding, "make_catalog", _unpatched)


@pytest.fixture(autouse=True)
def _no_dns_in_unit_tests(monkeypatch):
    """The login-node pin asks the client's resolver whether a `hostname -f` is routable (0.1.12). Unit tests must not
    depend on the test host's DNS: every name "resolves" here, so the suffix/label heuristics are what is under test;
    `_routable_pin(..., resolves=...)` injects a resolver where a test wants the unresolvable case."""
    from hpc_bridge.facility import remote

    monkeypatch.setattr(remote, "_resolves_from_here", lambda host: True)


@pytest.fixture(autouse=True)
def _no_client_view_in_unit_tests(monkeypatch, request):
    """The login-node pin reads the CLIENT's view: its ssh config (`ssh -G`, `remote._ssh_config`) and which hosts take
    a TCP connection on the alias's port (`remote._tcp_answers`, 2026-11-03). Unit tests must depend on neither the
    developer's ~/.ssh/config nor the network: no host has an ssh-config block (a name is its own HostName, port 22) and
    every host answers, so the pin's other rules are what is under test. A test that models the client itself (a fake
    `ssh` on PATH, a fake `socket.create_connection`) is marked `client_view`."""
    from hpc_bridge.facility import remote

    monkeypatch.setattr(remote, "_SSH_SEEN", {})   # what `ssh -G` answered: each test starts with none
    if request.node.get_closest_marker("client_view"):
        return

    monkeypatch.setattr(remote, "_ssh_config", lambda host: {})
    monkeypatch.setattr(remote, "_tcp_answers", lambda host, port, timeout_s=3.0: True)


@pytest.fixture(autouse=True)
def _a_known_machine_identity(monkeypatch):
    """This machine's identity (`earlier._machine_id`) is the same known one in every test, wherever it runs (the
    project's Linux image has no /etc/machine-id). A test of the unknown path opts out by setting `earlier._MACHINE`
    itself ("" = read, and unknown): tests/test_restart_block_record_r3.py does, for every reader-unknown case."""
    from hpc_bridge import earlier

    monkeypatch.setattr(earlier, "_MACHINE", "this-test-machine", raising=False)


_REAL_MONOTONIC = time.monotonic   # read at import, before any test replaces it


@pytest.fixture(autouse=not os.path.isdir("/proc"))
def _a_nodes_sessions_on_a_mac(monkeypatch):
    """A node program runs on Linux and reads what is left of a command's session in /proc. A Mac has none: `ps`."""
    from hpc_bridge import counterpart

    def in_session(sid: int, proc: str = "/proc") -> bool:
        for line in subprocess.run(["/bin/ps", "-Ao", "pid=,stat="], capture_output=True, text=True).stdout.splitlines():
            pid, stat = line.split()
            with contextlib.suppress(OSError):
                if stat[0] != "Z" and os.getsid(int(pid)) == sid:
                    return True
        return False

    monkeypatch.setattr(counterpart, "_in_session", in_session)


@pytest.fixture(autouse=True)
def _the_event_loop_keeps_real_time(monkeypatch):
    """A test may freeze or move `time.monotonic` by hand: a fake clock for hpc-bridge's own timing. asyncio's event loop
    reads its clock through the same function (`BaseEventLoop.time`), so a frozen clock froze every asyncio timer too,
    and a wait the server makes on the loop — a sync-wait (`runner.wait_result`: asyncio.wait with a timeout), an
    asyncio.sleep — never ended (the full suite hung on one, code review 2026-12 PR E). The loop keeps the real clock;
    hpc-bridge's own reads still see the test's."""
    monkeypatch.setattr(asyncio.base_events, "time",
                        types.SimpleNamespace(monotonic=_REAL_MONOTONIC, get_clock_info=time.get_clock_info))
