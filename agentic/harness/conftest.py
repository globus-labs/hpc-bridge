"""Shared fixtures for the harness' hermetic tests."""
from __future__ import annotations

import atexit
import os
import shutil
import sys
import tempfile
import types
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent


@pytest.fixture(autouse=True)
def _isolate_hpc_bridge_state(monkeypatch, tmp_path, request):
    """Some of these tests drive the server's real code in-process (a teardown, a stop): its local state — the record
    of checks sent included — goes to a tmp dir, never the developer's real ~/.hpc-bridge (found 2026-10-16: the
    teardown scenarios left an empty ~/.hpc-bridge/sent-checks/). As in tests/conftest.py."""
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "hpc-bridge-state"))
    monkeypatch.setenv("HPC_BRIDGE_TEST_GUARD", "1")
    # a developer's shared socket dir (the live runner's ~/.hpc-bridge/cm) never reaches a test (as tests/conftest.py)
    monkeypatch.delenv("HPC_BRIDGE_SSH_CONTROL_DIR", raising=False)
    gc = str(tmp_path / "globus-compute")   # the SDK's token store too (as tests/conftest.py)
    monkeypatch.setenv("GLOBUS_COMPUTE_USER_DIR", gc)
    monkeypatch.setenv("HPC_BRIDGE_USER_DIR", gc)
    # the SSH control dir stays in that state dir: the path-length budget lifted, never the fixed fallback (`_REAL_CM`)
    if not request.node.get_closest_marker("real_control_budget"):
        from hpc_bridge import config

        monkeypatch.setattr(config, "_CONTROL_PATH_BUDGET", 10_000)


# The developer's own Globus Compute dir (its storage.db holds their tokens), as it is before any test moves HOME: from
# this module's import on the SDK and hpc-bridge's endpoint CLI dir point at a scratch dir (prevented); a path under
# the real one opened, listed, created, removed or changed — a relative one resolved — fails the session (detected).
# As tests/conftest.py.
_REAL_GC = {str(Path.home() / ".globus_compute"), os.path.realpath(Path.home() / ".globus_compute")}
_GC_EVENTS = frozenset({"open", "sqlite3.connect", "os.mkdir", "os.rmdir", "os.listdir", "os.scandir", "os.remove",
                        "os.rename", "os.chmod", "os.utime", "os.truncate", "shutil.rmtree", "shutil.copyfile"})
_GC_TOUCHED: list[tuple[str, str]] = []
# ...and the fixed SSH control dirs the product falls back to when a state dir's path is too long for a socket
# (~/.hpc-bridge/cm, else /tmp/hpcb-cm-<uid>): kept out by `_isolate_hpc_bridge_state`, detected by the same hook
# (`_never_the_real_control_dir`). As tests/conftest.py.
_REAL_CM = {str(Path.home() / ".hpc-bridge" / "cm"), os.path.realpath(Path.home() / ".hpc-bridge" / "cm")}
if hasattr(os, "getuid"):
    _TMP_CM = f"/tmp/hpcb-cm-{os.getuid()}"  # noqa: S108 - the product's own path, watched, never used
    _REAL_CM |= {_TMP_CM, os.path.realpath(_TMP_CM)}
_CM_TOUCHED: list[tuple[str, str]] = []

os.environ["HPC_BRIDGE_TEST_GUARD"] = "1"
# The run's own state dir, unless the caller gave one. The process that makes it removes it as it ends: under
# pytest-xdist the controller, whose workers have ended by then. One a caller gave is never removed. As tests/conftest.py.
if "HPC_BRIDGE_STATE_DIR" not in os.environ:
    os.environ["HPC_BRIDGE_STATE_DIR"] = tempfile.mkdtemp(prefix="hpcb-harness-state-")
    atexit.register(shutil.rmtree, os.environ["HPC_BRIDGE_STATE_DIR"], True)
# Under pytest-xdist each worker takes a subdirectory of its own (gw0, gw1, ...), before anything opens the state dir.
# As tests/conftest.py.
if _worker := os.environ.get("PYTEST_XDIST_WORKER"):
    os.environ["HPC_BRIDGE_STATE_DIR"] = os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], _worker)
    os.makedirs(os.environ["HPC_BRIDGE_STATE_DIR"], mode=0o700, exist_ok=True)
# The reach tools are opt-in (config.reach, read once as hpc_bridge.server is imported): these tests drive the reach
# tools through the in-process `server.mcp`, so it registers every tool. As tests/conftest.py.
os.environ["HPC_BRIDGE_REACH"] = "1"
_SCRATCH_GC = tempfile.mkdtemp(prefix="hpcb-harness-gc-")
os.environ["GLOBUS_COMPUTE_USER_DIR"] = _SCRATCH_GC
os.environ["HPC_BRIDGE_USER_DIR"] = _SCRATCH_GC
atexit.register(shutil.rmtree, _SCRATCH_GC, True)


def _gc_hit(event: str, args: tuple, roots: set[str] = _REAL_GC) -> str | None:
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

# The hosted Academy exchange and Globus: stewards and node telemetry are on by default (2026-12-16), so an app built
# here places stewards; these tests reach neither. A name lookup of one is refused (socket.gaierror: to every client,
# no network; a placement then says "no steward") and recorded, and the session fails at its end. As tests/conftest.py.
_HOSTED = ("exchange.academy-agents.org", "globus.org", "globuscs.info", "globus.net")
_HOSTED_EVENTS = frozenset({"socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyname_ex"})
_HOSTED_LOOKED_UP: list[str] = []


def _hosted_audit(event: str, args: tuple) -> None:
    if event not in _HOSTED_EVENTS or not args or args[0] is None:
        return
    try:
        name = (os.fsdecode(args[0]) if isinstance(args[0], bytes) else str(args[0])).lower().rstrip(".")
    except (TypeError, ValueError):
        return
    if any(name == h or name.endswith("." + h) for h in _HOSTED):
        _HOSTED_LOOKED_UP.append(name)
        import socket

        raise socket.gaierror(socket.EAI_NONAME, f"the harness tests never reach {name} (agentic/harness/conftest.py)")


sys.addaudithook(_hosted_audit)
# ...and no proxy to go around it (a client behind HTTPS_PROXY never looks the name up here). As tests/conftest.py.
for _k in [k for k in os.environ if k.lower() in ("http_proxy", "https_proxy", "all_proxy", "ftp_proxy")]:
    del os.environ[_k]


@pytest.fixture(autouse=True, scope="session")
def _never_the_hosted_services():
    yield
    assert not _HOSTED_LOOKED_UP, f"harness tests looked up a hosted service: {sorted(set(_HOSTED_LOOKED_UP))[:10]}"


@pytest.fixture(autouse=True, scope="session")
def _never_the_real_globus_compute_store():
    yield
    assert not _GC_TOUCHED, f"harness tests touched the real Globus Compute dir: {sorted(set(_GC_TOUCHED))[:10]}"


@pytest.fixture(autouse=True, scope="session")
def _never_the_real_control_dir():
    yield
    assert not _CM_TOUCHED, f"harness tests touched the real SSH control dir: {sorted(set(_CM_TOUCHED))[:10]}"


@pytest.fixture(autouse=True, scope="session")
def _never_the_real_state_dir():
    real = Path.home() / ".hpc-bridge" / "sent-checks"
    before = set(real.iterdir()) if real.is_dir() else None
    yield
    after = set(real.iterdir()) if real.is_dir() else None
    assert after == before, f"harness tests wrote into the real {real}"


@pytest.fixture
def harness_run(monkeypatch):
    """run.py imports runner, which imports the agent SDK (jail-only): stub the SDK the way test_runner.py does."""
    stub = types.ModuleType("claude_agent_sdk")
    for name in ("ClaudeAgentOptions", "PermissionResultAllow", "PermissionResultDeny", "AssistantMessage", "UserMessage",
                 "ResultMessage", "SystemMessage", "ToolUseBlock", "ToolResultBlock", "TextBlock", "HookMatcher", "ClaudeSDKClient"):
        setattr(stub, name, type(name, (), {}))
    stub.query = lambda *a, **k: None
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", stub)
    monkeypatch.syspath_prepend(str(HERE))
    sys.modules.pop("runner", None)
    sys.modules.pop("run", None)
    import run as mod
    return mod
