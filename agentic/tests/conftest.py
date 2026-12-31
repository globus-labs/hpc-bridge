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


@pytest.fixture(autouse=True)
def _isolate_hpc_bridge_state(monkeypatch, tmp_path, request):
    """Some of these tests drive the server's real code in-process (a teardown, a stop): its local state goes to a tmp
    dir, and the guard refuses the developer's real ~/.hpc-bridge (hpc_bridge.state). As in tests/conftest.py."""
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
    # ...and this machine's own Pythons never run the node program: a test's node has those the test gives it (the
    # stand-ins of tests/support/node_home.py)
    from hpc_bridge import node_install

    monkeypatch.setattr(node_install, "SYSTEM_PYTHONS", "/nonexistent/python3")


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
    _TMP_D = f"/tmp/hpcb-{os.getuid()}"  # noqa: S108 - as above: the developer's own daemons
    _REAL_CM |= {_TMP_D, os.path.realpath(_TMP_D)}
_CM_TOUCHED: list[tuple[str, str]] = []

# The real ssh is out of these tests' reach, and of every process they start: first on PATH stands one that refuses and
# writes down who asked, and that fails the session (`_never_a_real_program`). A test that needs an ssh puts its own before it.
# A test of a refusal that did not exist yet once went on to log in to the harness's default host (2026-12-26). So with what
# opens a browser: hpc-bridge's server, started by mistake, opens Globus' sign-in page in the developer's.
_REFUSING = Path(tempfile.mkdtemp(prefix="hpcb-harness-refusing-"))
atexit.register(shutil.rmtree, _REFUSING, True)
for _name in ("ssh", "scp", "sftp", "osascript", "open", "xdg-open"):
    (_REFUSING / _name).write_text(f"""#!/bin/sh
[ "$1" = -G ] || echo "{_name} $* ($PYTEST_CURRENT_TEST)" >> "{_REFUSING / 'asked'}"   # -G only prints settings
echo "the harness tests have no real {_name}: stub it" >&2
exit 255
""")
    (_REFUSING / _name).chmod(0o755)
os.environ["PATH"] = os.pathsep.join([str(_REFUSING), os.environ.get("PATH", os.defpath)])

os.environ["HPC_BRIDGE_TEST_GUARD"] = "1"
os.environ["HPC_BRIDGE_DAEMON"] = "0"   # a server a test starts ends with it (as tests/conftest.py)
# The run's own state dir, always: two runs at once never share one, even when both were given the same
# HPC_BRIDGE_STATE_DIR (a shell that exports it). Made by the process pytest started in (under pytest-xdist the
# controller, whose workers inherit it), which removes it as it ends. Inside a dir the caller gave, it is kept to be read. As tests/conftest.py.
if not os.environ.get("PYTEST_XDIST_WORKER"):
    if _given := os.environ.get("HPC_BRIDGE_STATE_DIR"):
        os.makedirs(_given, mode=0o700, exist_ok=True)
        os.environ["HPC_BRIDGE_STATE_DIR"] = tempfile.mkdtemp(prefix="run-", dir=_given)
    else:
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

        raise socket.gaierror(socket.EAI_NONAME, f"the harness tests never reach {name} (agentic/tests/conftest.py)")


sys.addaudithook(_hosted_audit)
# ...and no proxy to go around it (a client behind HTTPS_PROXY never looks the name up here). As tests/conftest.py.
for _k in [k for k in os.environ if k.lower() in ("http_proxy", "https_proxy", "all_proxy", "ftp_proxy")]:
    del os.environ[_k]
# Which model plays the simulated user follows from these (human_sim.sim_backend): the shell's own must not decide it here.
for _k in ("HPCB_SIM_BACKEND", "ALCF_INFERENCE_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"):
    os.environ.pop(_k, None)


# The agent SDK is only in the jail's image, and operators/runner.py imports it as it loads (run.py loads runner.py):
# one stand-in for the whole test process, put in place before any test file is imported. The harness's modules are then
# imported once, as in a real run, and a patch on one reaches every module that reads it.
_sdk = types.ModuleType("claude_agent_sdk")
for _name in ("ClaudeAgentOptions", "PermissionResultAllow", "PermissionResultDeny", "AssistantMessage", "UserMessage",
              "ResultMessage", "SystemMessage", "ToolUseBlock", "ToolResultBlock", "TextBlock", "HookMatcher",
              "ClaudeSDKClient"):
    setattr(_sdk, _name, type(_name, (), {}))
_sdk.query = lambda *a, **k: None
sys.modules["claude_agent_sdk"] = _sdk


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
def _never_a_real_program():
    yield
    asked = _REFUSING / "asked"
    assert not asked.exists(), f"harness tests asked for a real ssh or browser:\n{asked.read_text()[:2000]}"
