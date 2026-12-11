"""The `connects` level (free): hpc-bridge's own functions, no model, a fresh AppCtx per route — as
agentic/registry_reprove.py and the free checks of 2026-12-08..10 did.

- **facility route**: attach to the facility's own endpoint (`connect_facility`), then detach (`teardown_endpoint`,
  which on a facility endpoint drops this process's state and nothing else). No SSH.
- **personal route** (a registry entry's) and a **brought cluster** (bring-your-own: probed afresh every sweep, its
  proposal confirmed as it stands, with the manifest's public corrections): `connect_facility` until the login node is
  up, then `run_shell(shape="login")` for the Python and endpoint versions, the scheduler's listing (sinfo / qstat -Q)
  and the allocation listing where hpc-bridge has a parser; then `teardown_endpoint`.

Why a full teardown at the end (2026-12-11): `stop_endpoint` releases blocks and leaves the endpoint's manager running
on the login node (by design: it stays online for zero-SSH reuse); `teardown_endpoint` stops and deletes it over SSH and
removes the token copy hpc-bridge placed, so nothing of the runner's is left running there. The maintainer decided the
same day that a teardown will never close the shared ControlMaster (a separate product change; ControlPersist reaps an
idle master). Until that lands, a teardown here closes hpc-bridge's master for the host on ITS ControlPath, which under
the runner's own state dir is the one the sign-in round opened for this sweep, never the maintainer's own (their
~/.ssh/config's ControlPath); a facility's personal route is its last SSH step in a sweep either way.

The runner's endpoints have names and titles of their own (`hpc-bridge-live-…`), so a connect never reattaches to the
maintainer's own endpoint for the same host, a teardown never removes it, and the Globus web app tells them apart.

What is published is an allow-list (live/public.py): a result's reason is a KIND from its vocabulary and its evidence
holds strict values only; what hpc-bridge said (`Outcome.detail`, `Outcome.raw`) goes to the local log alone.

Interrupted (Ctrl-C cancels the sweep's task; a KeyboardInterrupt the same): the route is `interrupted`, never a pass,
and its teardown still runs, with further Ctrl-C held off until it ends; one that does not finish names the endpoint
and how to tear it down by hand.

Nothing here bills: the login shape only, no spend confirmation, no blocks, Jobs, batches, campaigns or swarms
(tests/test_live_runner.py guards it at run time and in the source).
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import re
import signal
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

from live import public

CONNECT_WAIT_S = 900   # the login node's first bring-up (a venv to build on a slow home filesystem)
POLL_S = 20
COLD_WAIT_S = 180      # a login worker still warming: `cold_start`
COLD_POLL_S = 15
TEARDOWN_TRIES = 6     # each call waits up to ~60 s for the login-node ops (`tearing_down` otherwise)
TEARDOWN_POLL_S = 30
UP = ("needs_account",)
ENDPOINT_PREFIX = "hpc-bridge-live-"
# The versions, from the endpoint venv's own Python (on the login worker its bin leads PATH): two lines this check
# prints itself, read only by their anchored names. No pipe, so the exit status is Python's: a venv without the endpoint
# is a failed check, not a `tail` that succeeded (review round 2). Nothing else the shell prints is ever read as one.
VERSIONS_CMD = ("python3 -c \"import importlib.metadata as m, platform; print('HPCB_PYTHON=' + "
                "platform.python_version()); print('HPCB_ENDPOINT=' + m.version('globus-compute-endpoint'))\"")
_PYTHON_LINE = re.compile(r"^HPCB_PYTHON=(\S+)$", re.MULTILINE)
_ENDPOINT_LINE = re.compile(r"^HPCB_ENDPOINT=(\S+)$", re.MULTILINE)
SCHEDULER_CMDS = {"slurm": "sinfo -h -s", "pbs": "qstat -Q"}   # stdout alone is counted; no pipe


@dataclass
class Target:
    """One route to check. `connect_as`: the name connect_facility is given (the route entry's id, or a session name
    for a brought cluster); `entry`: the registry route's entry as the runner connects it (its own endpoint name and
    title, the local host); `host`: the SSH host (personal and brought); `endpoint_name`: the runner's endpoint for
    it (a brought cluster's is set through HPC_BRIDGE_ENDPOINT_NAME while it runs)."""
    facility: str
    route: str
    kind: str                                  # facility | personal | brought
    connect_as: str
    entry: Any = None
    host: str | None = None
    endpoint_name: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    scheduler: str | None = None
    allocation: tuple[str, str] | None = None  # (command, parser) where hpc-bridge has a parser


@dataclass
class Outcome:
    result: str                 # pass | failed | skipped
    reason: str                 # PUBLIC: a kind from live.public's vocabulary
    step: str = ""
    evidence: dict[str, Any] = field(default_factory=dict)   # PUBLIC: allow-listed keys, strict values
    detail: str = ""            # local only: what hpc-bridge said
    raw: dict[str, Any] = field(default_factory=dict)        # local only
    warnings: list[str] = field(default_factory=list)        # local only (the terminal)
    accounts: list[str] = field(default_factory=list)        # local only: what an allocation listing named
    interrupted: bool = False


class HpcBridge:
    """hpc-bridge's functions, looked up when called (a test patches them on `hpc_bridge.server`)."""

    def new_app(self) -> Any:
        from hpc_bridge.endpoint import EndpointCLI
        from hpc_bridge.facility.local import LocalFacility
        from hpc_bridge.profile import Profile
        from hpc_bridge.server import AppCtx

        return AppCtx(facility=LocalFacility(EndpointCLI()), profile=Profile())

    async def connect(self, app: Any, facility: str, *, ssh_host: str | None = None, details: Any = None) -> Any:
        from hpc_bridge import server

        return await server._connect_facility(app, facility, ssh_host=ssh_host, details=details)

    async def run_shell(self, app: Any, command: str) -> Any:
        from hpc_bridge import server

        return await server._run_shell(app, command, shape="login")

    async def teardown(self, app: Any) -> Any:
        from hpc_bridge import server

        return await server._teardown_endpoint(app)

    def canary(self, app: Any) -> Any:
        rt = getattr(app, "shapes", {}).get("login")
        return getattr(rt, "last_canary", None)

    def forget_config(self, host: str | None) -> None:
        """Drop a brought cluster's proven config from hpc-bridge's local cache (facilities.json in the runner's own
        state dir: HPC_BRIDGE_STATE_DIR is the runner's)."""
        if host:
            from hpc_bridge.state import FacilityStore

            FacilityStore().remove(host)


def runner_endpoint_name(route_id: str) -> str:
    return f"{ENDPOINT_PREFIX}{route_id}"[:64]


def route_entry(entry: Any, *, endpoint_name: str, host: str | None) -> Any:
    """A registry route's entry as the runner connects it: its own endpoint name, and the same as its title (the
    Globus web app's name for it), and, when the local file names one, the maintainer's SSH host for it (an alias
    their ~/.ssh/config knows) in place of the registry's."""
    compute = entry.compute.model_copy(update={"endpoint_name": endpoint_name})
    update: dict[str, Any] = {"compute": compute, "display_name": endpoint_name}
    if host and not entry.compute_mep_uuid:
        update["ssh_host"] = host
    return entry.model_copy(update=update)


@contextlib.contextmanager
def _endpoint_name(name: str | None) -> Iterator[None]:
    """HPC_BRIDGE_ENDPOINT_NAME for a brought cluster's connect (its reattach lookup and its bring-up both read it),
    and restored after."""
    if name is None:
        yield
        return
    before = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME")
    os.environ["HPC_BRIDGE_ENDPOINT_NAME"] = name
    try:
        yield
    finally:
        if before is None:
            os.environ.pop("HPC_BRIDGE_ENDPOINT_NAME", None)
        else:
            os.environ["HPC_BRIDGE_ENDPOINT_NAME"] = before


_SAID_NO_TERMINAL = False   # the no-terminal note, once a process


def _terminal_fd() -> int | None:
    """The controlling terminal the runner reads from (stdin), or None when stdin is not one."""
    try:
        fd = sys.stdin.fileno()
    except (AttributeError, OSError, ValueError):
        return None
    return fd if os.isatty(fd) else None


@contextlib.contextmanager
def _terminal_interrupts_off(out: Callable[[str], None]) -> Iterator[None]:
    """The terminal's ISIG off while held: a Ctrl-C at the terminal signals the whole foreground process group, so
    the teardown's ssh children would die with it, whatever Python does with its own SIGINT (review round 2). Restored
    after, an error included. With no terminal, said once: only the runner's own SIGINT is held."""
    global _SAID_NO_TERMINAL
    fd = _terminal_fd()
    try:
        import termios
    except ImportError:   # not POSIX: no terminal settings to hold
        fd = None
    if fd is None:
        if not _SAID_NO_TERMINAL:
            _SAID_NO_TERMINAL = True
            out("stdin is not a terminal: Ctrl-C cannot be held off for the teardowns' ssh processes; the runner "
                "holds off its own.")
        yield
        return
    try:
        before = termios.tcgetattr(fd)
        held = termios.tcgetattr(fd)
        held[3] &= ~termios.ISIG
        termios.tcsetattr(fd, termios.TCSANOW, held)
    except termios.error:
        yield
        return
    try:
        yield
    finally:
        termios.tcsetattr(fd, termios.TCSANOW, before)


@contextlib.contextmanager
def hold_interrupts(what: str, out: Callable[[str], None] = print) -> Iterator[list[int]]:
    """Ctrl-C held off while `what` runs (a teardown, the results' write): at the terminal (ISIG off, so neither the
    runner nor the ssh processes it started get it; `kill <pid>` from another terminal still stops it), and for the
    runner's own SIGINT, where it can be set (the main thread), each one said and counted (the list yielded)."""
    pressed: list[int] = []

    def held(signum: int, frame: Any) -> None:
        pressed.append(signum)
        out(f"Ctrl-C: {what} is still running and finishes first (to stop anyway: kill {os.getpid()} from another "
            "terminal, then see the warning on what may be left running).")

    with _terminal_interrupts_off(out):
        if threading.current_thread() is not threading.main_thread():
            yield pressed
            return
        try:
            before = signal.signal(signal.SIGINT, held)
        except ValueError:
            yield pressed
            return
        try:
            yield pressed
        finally:
            signal.signal(signal.SIGINT, before)


def _short(text: Any, n: int = 2000) -> str:
    return " ".join(str(text or "").split())[:n]


def _classify(res: Any) -> Outcome | None:
    """A connect's answer: None when the route is up, else what it means for the level (a public kind; what
    hpc-bridge said kept as the local detail)."""
    phase, notice = res.phase, res.notice or ""
    ev = {"phase": phase if phase in public.CONNECT_PHASES else public.OTHER}
    if phase in UP:
        return None
    if phase == "needs_preauth":
        return Outcome("skipped", public.NEEDS_SIGN_IN, "connect", ev, notice)
    if phase == "needs_login":
        return Outcome("skipped", public.NO_GLOBUS, "connect", ev, notice)
    if "NO SSH ACCESS" in notice:
        return Outcome("skipped", public.SSH_REFUSED, "connect", ev, notice)
    if "CANNOT REACH" in notice:
        return Outcome("failed", public.UNREACHABLE, "connect", ev, notice)
    if "TIMED OUT" in notice:
        return Outcome("failed", public.TIMED_OUT, "connect", ev, notice)
    if "reports offline" in notice:
        return Outcome("failed", public.OFFLINE, "connect", ev, notice)
    if phase == "provisioning":
        return Outcome("failed", public.NOT_UP, "connect", ev, notice)
    return Outcome("failed", public.answered(phase), "connect", ev, notice)


async def _until_up(connect: Callable[[], Awaitable[Any]], sleep: Callable[[float], Awaitable[Any]],
                    clock: Callable[[], float]) -> Any:
    t0 = clock()
    while True:
        res = await connect()
        if res.phase != "provisioning" or clock() - t0 > CONNECT_WAIT_S:
            return res
        await sleep(POLL_S)


async def _login(api: Any, app: Any, command: str, sleep: Callable[[float], Awaitable[Any]],
                 clock: Callable[[], float]) -> Any:
    """One login-shape command; a login worker still warming (`cold_start`) is waited for."""
    t0 = clock()
    while True:
        out = await api.run_shell(app, command)
        if out.phase != "cold_start" or clock() - t0 > COLD_WAIT_S:
            return out
        await sleep(COLD_POLL_S)


def _ok(out: Any) -> bool:
    return out.phase == "complete" and out.exit_code == 0


def _said(out: Any) -> dict[str, Any]:
    return {"phase": out.phase, "exit": out.exit_code, "stdout": (out.stdout or "")[-4000:],
            "stderr": (getattr(out, "stderr_snippet", "") or "")[-1000:], "notice": getattr(out, "notice", None)}


def _failed_check(step: str, out: Any) -> Outcome:
    ev: dict[str, Any] = {"shell": out.phase if out.phase in public.SHELL_PHASES else public.OTHER}
    if isinstance(out.exit_code, int):
        ev["exit"] = out.exit_code
    return Outcome("failed", public.check_failed(step, out.phase, out.exit_code), step, ev,
                   _short(out.notice or out.stdout))


def _queues(scheduler: str, stdout: str) -> int:
    lines = [ln for ln in stdout.splitlines() if ln.strip()]
    if scheduler == "pbs":   # `qstat -Q`: a header, a rule of dashes, then a queue a line
        rule = next((i for i, ln in enumerate(lines) if set(ln.strip()) <= set("- ")), None)
        return len(lines) - rule - 1 if rule is not None else 0
    return len(lines)


async def _login_checks(api: Any, app: Any, t: Target, ev: dict[str, Any], raw: dict[str, Any],
                        accounts: list[str], sleep: Callable[[float], Awaitable[Any]],
                        clock: Callable[[], float]) -> Outcome:
    out = await _login(api, app, VERSIONS_CMD, sleep, clock)
    raw["versions"] = _said(out)
    if not _ok(out):
        return _failed_check("versions", out)
    py, gce = _PYTHON_LINE.search(out.stdout or ""), _ENDPOINT_LINE.search(out.stdout or "")
    if not (py and public.version(py.group(1))):
        return Outcome("failed", public.NO_PYTHON, "versions", {}, _short(out.stdout))
    ev["python"] = py.group(1)
    if gce and public.version(gce.group(1)):   # written only when it is strictly a version
        ev["endpoint"] = gce.group(1)
    cmd = SCHEDULER_CMDS.get(t.scheduler or "")
    if cmd:
        out = await _login(api, app, cmd, sleep, clock)
        raw["scheduler"] = _said(out)
        if not _ok(out):
            return _failed_check("scheduler", out)
        ev["scheduler"], ev["queues"] = t.scheduler, _queues(t.scheduler or "", out.stdout or "")
    if t.allocation:
        from hpc_bridge.catalog.parsers import PARSERS

        command, parser = t.allocation
        out = await _login(api, app, command, sleep, clock)
        raw["allocations"] = _said(out)
        if not _ok(out):
            return _failed_check("allocations", out)
        rows = PARSERS[parser](out.stdout or "")
        accounts += [r.account for r in rows]   # for the local log's scrub
        ev["allocations"] = len(rows)
    return Outcome("pass", public.PASS_LOGIN, "login")


async def _teardown(api: Any, app: Any, sleep: Callable[[float], Awaitable[Any]]) -> Any:
    st = None
    for i in range(TEARDOWN_TRIES):
        st = await api.teardown(app)
        if st.status != "tearing_down":
            return st
        if i + 1 < TEARDOWN_TRIES:
            await sleep(TEARDOWN_POLL_S)
    return st


def _left_running(t: Target, why: str) -> str:
    name = t.endpoint_name
    which = f"The endpoint `{name}`" if name else "hpc-bridge's endpoint for it"
    by_hand = (f"`globus-compute-endpoint stop {name}; globus-compute-endpoint delete --yes {name}`" if name else
               "`globus-compute-endpoint list` names it; then `stop` and `delete --yes` it")
    return (f"{t.facility} ({t.route}): the teardown did not finish ({why}). {which} may still be running on the "
            f"login node. To tear it down: run `python -m live.run --only {t.facility}` again (it reconnects to it by "
            f"name and tears it down), or on the login node, with the endpoint's venv on PATH: {by_hand}.")


async def run_connects(api: Any, t: Target, *, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
                       clock: Callable[[], float] = time.monotonic, out: Callable[[str], None] = print) -> Outcome:
    """The `connects` level on one route, ending with a teardown (a detach on a facility route) whatever happened —
    an interruption included."""
    app = api.new_app()
    ev: dict[str, Any] = {}
    raw: dict[str, Any] = {"target": {"facility": t.facility, "route": t.route, "kind": t.kind}}
    accounts: list[str] = []
    step = "connect"
    outcome: Outcome
    interrupted = False
    with _endpoint_name(t.endpoint_name if t.kind == "brought" else None):
        try:
            if t.kind == "facility":
                app.session_facilities[t.connect_as] = t.entry
                res = await api.connect(app, t.connect_as)
                raw["connect"] = {"phase": res.phase, "notice": res.notice}
                outcome = _classify(res) or Outcome("pass", public.PASS_FACILITY, "connect")
            else:
                if t.kind == "personal":
                    app.session_facilities[t.connect_as] = t.entry
                    res = await _until_up(lambda: api.connect(app, t.connect_as), sleep, clock)
                else:
                    # every sweep probes afresh: the config a sweep before proved is forgotten (the runner's own
                    # state only), so the cache never stands in for the probe
                    api.forget_config(t.host)
                    res = await api.connect(app, t.connect_as, ssh_host=t.host)
                    raw["probe"] = {"phase": res.phase, "notice": res.notice}
                    proposal = getattr(res, "proposed_details", None)
                    if res.phase == "proposed_facility_details" and proposal is not None:
                        # the proposal confirmed as it stands (the maintainer's sweep is the yes); env_setup left to
                        # the server, as the connect asks; the manifest's public corrections applied; the endpoint's
                        # title the runner's name, as its registration's
                        details = proposal.model_copy(update={"env_setup": None, **t.details,
                                                              "display_name": t.endpoint_name})
                        t.scheduler = details.scheduler
                        res = await _until_up(lambda: api.connect(app, t.connect_as, details=details), sleep, clock)
                    elif res.phase == "provisioning":
                        res = await _until_up(lambda: api.connect(app, t.connect_as, ssh_host=t.host), sleep, clock)
                raw["connect"] = {"phase": res.phase, "notice": res.notice}
                ev["phase"] = res.phase if res.phase in public.CONNECT_PHASES else public.OTHER
                classified = _classify(res)
                if classified is None:
                    step = "login"
                    classified = await _login_checks(api, app, t, ev, raw, accounts, sleep, clock)
                outcome = classified
        except (asyncio.CancelledError, KeyboardInterrupt) as exc:
            # Ctrl-C: asyncio.run cancels the sweep's task (or a KeyboardInterrupt lands here). The route is
            # interrupted, its teardown runs below, and the sweep stops after it (`Outcome.interrupted`).
            interrupted = True
            task = asyncio.current_task()
            if isinstance(exc, asyncio.CancelledError) and task is not None:
                task.uncancel()
            outcome = Outcome("skipped", public.INTERRUPTED, "interrupted", {}, f"interrupted during {step}")
        except Exception as exc:  # noqa: BLE001 - a failure is a result: its kind published, its text kept local
            outcome = Outcome("failed", public.error(exc), step, {"error": public.class_name(exc)},
                              f"{step}: {type(exc).__name__}: {_short(exc)}")
        word = "detach" if t.kind == "facility" else "teardown"
        st: Any = None
        why = ""
        with hold_interrupts(f"the {word} of {t.facility} ({t.route})", out) as pressed:
            td = asyncio.ensure_future(_teardown(api, app, sleep))
            while True:
                try:
                    st = await asyncio.shield(td)
                    break
                except asyncio.CancelledError:   # cancelled again (not by a Ctrl-C: held here): never abandoned —
                    interrupted = True           # the teardown is waited for, and its answer is the route's
                    task = asyncio.current_task()
                    if task is not None:
                        task.uncancel()
                except Exception as exc:  # noqa: BLE001 - said, never hidden: the login node may still run it
                    why = f"{type(exc).__name__}: {_short(exc, 300)}"
                    st = exc
                    break
        if pressed:
            interrupted = True
    if isinstance(st, BaseException):
        kind = public.teardown_error(word, st)
        ev[word] = "error"
    elif st is None:
        kind = public.not_confirmed(word, "other")
        ev[word] = public.OTHER
    else:
        kind = public.not_confirmed(word, st.status)
        ev[word] = st.status if st.status in public.STATUSES else public.OTHER
        why = why or f"it answered {st.status}: {_short(st.notice, 300)}"
        raw[word] = {"status": st.status, "notice": st.notice}
    done = st is not None and not isinstance(st, BaseException) and st.status == "down"
    if interrupted and outcome.result == "pass":
        outcome = Outcome("skipped", public.INTERRUPTED, "interrupted", outcome.evidence, "interrupted after the check")
    outcome.interrupted = interrupted
    if not done:
        if outcome.result == "pass":
            outcome = Outcome("failed", kind, word, outcome.evidence, why)
        else:
            outcome.reason = public.then(outcome.reason, kind)
            outcome.detail = f"{outcome.detail}; then the {word}: {why}"
        if t.kind != "facility":   # a detach leaves nothing anywhere but this process
            outcome.warnings.append(_left_running(t, why))
    outcome.evidence = {**ev, **outcome.evidence, "step": outcome.step}
    outcome.raw = raw
    outcome.accounts = accounts
    return outcome
