"""The `connects` level (free): hpc-bridge's own functions, no model, a fresh AppCtx per route — as
agentic/registry_reprove.py and the free checks of 2026-12-08..10 did.

- **facility route**: attach to the facility's own endpoint (`connect_facility`), then detach (`teardown_endpoint`,
  which on a facility endpoint drops this process's state and nothing else). No SSH.
- **personal route** (a registry entry's) and a **brought cluster** (bring-your-own: probed afresh every sweep, its
  proposal confirmed as it stands, with the manifest's public corrections): `connect_facility` until the login node is
  up, then `run_shell(shape="login")` for the scheduler's listing (sinfo / qstat -Q) and the allocation listing where
  hpc-bridge has a parser; the Python and endpoint versions are the login worker's canary's; then `teardown_endpoint`.

Why a full teardown at the end (2026-12-11): `stop_endpoint` releases blocks and leaves the endpoint's manager running
on the login node (by design: it stays online for zero-SSH reuse); `teardown_endpoint` stops and deletes it over SSH and
removes the token copy hpc-bridge placed, so nothing of the runner's is left running there. A teardown never closes a
shared ControlMaster (#321: hpc-bridge borrows it; ControlPersist reaps an idle one), so the runner can share the
maintainer's open sign-ins (live/signin.py) and still end every route with a full teardown.

The runner's endpoints have names and titles of their own (`hpc-bridge-live-…`), so a connect never reattaches to the
maintainer's own endpoint for the same host, a teardown never removes it, and the Globus web app tells them apart.

What is published is an allow-list (live/public.py): a result's reason is a KIND from its vocabulary and its evidence
holds strict values only; what hpc-bridge said (`Outcome.detail`, `Outcome.raw`) goes to the local log alone.

Interrupted (Ctrl-C cancels the sweep's task; a KeyboardInterrupt the same; a Ctrl-C typed during a teardown, read
off the held terminal): the route is `interrupted`, never a pass, its teardown still runs to the end, and the sweep
stops after it; a teardown that does not finish names the endpoint and how to tear it down by hand. Ctrl-\\ quits at
once, as ever.

Nothing here bills: the login shape only, no spend confirmation, no blocks, Jobs, batches, campaigns or swarms
(tests/test_live_runner.py guards it at run time and in the source). The runs level (live/runs.py) shares the bring-up
(`bring_up`) and the shielded teardown (`shielded`, `teardown_said`); its billed calls live there alone.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import select
import signal
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

from live import public

CONNECT_WAIT_S = 900   # the login node's first bring-up (a venv to build on a slow home filesystem)
LOGIN_CALL_S = 300     # one login-node check, a cold worker's warm-up included
TEARDOWN_CALL_S = 600  # one teardown call (its own SSH steps are bounded at 30 s each)
POLL_S = 20
COLD_WAIT_S = 180      # a login worker still warming: `cold_start`
COLD_POLL_S = 15
TEARDOWN_TRIES = 6     # each call waits up to ~60 s for the login-node ops (`tearing_down` otherwise)
TEARDOWN_POLL_S = 30
UP = ("needs_account",)
ENDPOINT_PREFIX = "hpc-bridge-live-"
# The Python and endpoint versions are the login worker's canary's structured fields (`CanaryResult.worker_python`,
# `worker_gce`), never a command's output: hpc-bridge's session wrapper takes the endpoint venv off PATH for every
# run_shell (session_shell.ENDPOINT_VENV_SCRUB), so a login-shape `python3` is the node's own and has no endpoint to
# ask (review round 3); the canary is never wrapped. Each is published only when it is strictly a version.
SCHEDULER_CMDS = {"slurm": "sinfo -h -s", "pbs": "qstat -Q"}   # stdout alone is counted; no pipe
LIVENESS_CMD = "true"   # a route whose scheduler has no listing here still runs one login-node command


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
    warnings: list[str] = field(default_factory=list)        # local only (the terminal): what may be left
    accounts: list[str] = field(default_factory=list)        # local only: what an allocation listing named
    interrupted: bool = False
    spend: float = 0.0          # PUBLIC (a runs level's: live.runs): what the block cost, in evidence["unit"]
    notes: list[str] = field(default_factory=list)           # local only (the terminal): worth saying, not a warning
    later: Any = None           # local only (live.runs.Block): a block whose accounting is read later
    verify: dict[str, Any] | None = None   # local only (live.runs): a facility route's verification block
    stewards: dict[str, Any] | None = None   # local only (live.steward_checks): a stewards sweep's evidence
    node: dict[str, Any] | None = None   # local only (live.runs): what a personal route's block showed of its node


class HpcBridge:
    """hpc-bridge's functions, looked up when called (a test patches them on `hpc_bridge.server`)."""

    def new_app(self) -> Any:
        """A fresh session, its stewards and node telemetry as the server reads them (config.stewards and
        config.telemetry, their one readers): from HPC_BRIDGE_STEWARDS, which run.isolate settles before any worker
        starts — the product's default (on) unless `--no-stewards` (0) — and HPC_BRIDGE_TELEMETRY, which rides them
        (on by default; the maintainer's own 0 kept)."""
        from hpc_bridge import config
        from hpc_bridge.endpoint import EndpointCLI
        from hpc_bridge.facility.local import LocalFacility
        from hpc_bridge.profile import Profile
        from hpc_bridge.server import AppCtx

        return AppCtx(facility=LocalFacility(EndpointCLI()), profile=Profile(), stewards=config.stewards(),
                      telemetry=config.telemetry())

    async def connect(self, app: Any, facility: str, *, ssh_host: str | None = None, details: Any = None) -> Any:
        from hpc_bridge import core

        return await core._connect_facility(app, facility, ssh_host=ssh_host, details=details)

    async def run_shell(self, app: Any, command: str) -> Any:
        from hpc_bridge import commands

        return await commands._run_shell(app, command, shape="login")

    async def teardown(self, app: Any) -> Any:
        from hpc_bridge import stopping

        return await stopping._teardown_endpoint(app)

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


_SAID_BACKGROUND = False    # the background note, once a process
CTRL_C, CTRL_BACKSLASH = b"\x03", b"\x1c"


def _is_foreground(fd: int) -> bool:
    """Whether this process's group is the terminal's foreground one: only then may it change the terminal's settings
    (from the background `tcsetattr` stops the process with SIGTTOU; review round 3)."""
    try:
        return os.tcgetpgrp(fd) == os.getpgrp()
    except OSError:
        return False


@contextlib.contextmanager
def _terminal_held(out: Callable[[str], None], press: Callable[[int], None]) -> Iterator[None]:
    """The terminal's own Ctrl-C held while held (review rounds 2 and 3). A Ctrl-C at the terminal signals the whole
    foreground process group, the teardown's ssh included, so ISIG goes off; with it no SIGINT comes, so ICANON goes
    off too and the terminal is read here: a 0x03 is a press (`press`), a 0x1c (Ctrl-\\) the hard quit it always was —
    the terminal given back, then SIGQUIT. On the way out the terminal is restored and what was typed meanwhile is
    flushed, so no stray ^C reaches the shell; an error included. Untouched (said once) when stdin is not a terminal,
    or from the background; the runner's own SIGINT is held off either way."""
    global _SAID_NO_TERMINAL, _SAID_BACKGROUND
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
    if not _is_foreground(fd):
        if not _SAID_BACKGROUND:
            _SAID_BACKGROUND = True
            out("running in the background: the terminal is left as it is (its Ctrl-C would reach the teardowns' ssh "
                "only if brought to the foreground); the runner holds off its own SIGINT.")
        yield
        return
    try:
        before = termios.tcgetattr(fd)
        held = termios.tcgetattr(fd)
        held[3] &= ~(termios.ISIG | termios.ICANON)
        held[6] = list(held[6])
        held[6][termios.VMIN], held[6][termios.VTIME] = 1, 0
        termios.tcsetattr(fd, termios.TCSANOW, held)
    except termios.error:
        yield
        return
    stop = threading.Event()

    def watch() -> None:
        while not stop.is_set():
            try:
                if not select.select([fd], [], [], 0.05)[0]:
                    continue
                data = os.read(fd, 64)
            except OSError:
                return
            if not data:   # readable and empty: the terminal hung up (review round 4) — nothing more will come
                return
            if CTRL_BACKSLASH in data:
                termios.tcsetattr(fd, termios.TCSANOW, before)
                os.kill(os.getpid(), signal.SIGQUIT)
                return
            for _ in range(data.count(CTRL_C)):
                press(signal.SIGINT)

    reader = threading.Thread(target=watch, name="hpcb-live-ctrl-c", daemon=True)
    reader.start()
    try:
        yield
    finally:
        stop.set()
        reader.join(1.0)
        try:
            termios.tcsetattr(fd, termios.TCSANOW, before)
            termios.tcflush(fd, termios.TCIFLUSH)
        except termios.error:   # the terminal hung up: nothing left to restore
            pass


@contextlib.contextmanager
def hold_interrupts(what: str, out: Callable[[str], None] = print, *, terminal: bool = True) -> Iterator[list[int]]:
    """Ctrl-C held off while `what` runs (a teardown, the results' write): at the terminal (`_terminal_held`) and for
    the runner's own SIGINT, where it can be set (the main thread). Each press is counted (the list yielded: the caller
    marks the route interrupted and stops the sweep after it) and said once. Ctrl-\\ still quits at once; so does
    `kill <pid>` from another terminal. `terminal=False`: the runner's own SIGINT only, the terminal left as the
    maintainer has it — around git, whose prompts (credentials, a passphrase, a host key, pinentry) need it (review
    round 4)."""
    pressed: list[int] = []
    said: list[bool] = []

    def press(signum: int, frame: Any = None) -> None:
        pressed.append(signum)
        if not said:
            said.append(True)
            out(f"Ctrl-C: {what} finishes first, then the sweep stops (Ctrl-\\ quits at once, leaving it as it is).")

    with _terminal_held(out, press) if terminal else contextlib.nullcontext():
        if threading.current_thread() is not threading.main_thread():
            yield pressed
            return
        try:
            before = signal.signal(signal.SIGINT, press)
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


class NoAnswer(Exception):
    """A call into hpc-bridge that did not return in its budget (the first live sweep, 2026-12-11: Midway3's probe hung
    over SSH for 16 minutes, and the sweep with it — the wait had been checked only between calls)."""


async def _within(aw: Awaitable[Any], deadline: float) -> Any:
    """`aw`, cancelled once the real clock passes `deadline` (hpc-bridge's SSH helper kills its ssh child when
    cancelled): NoAnswer then. `asyncio.timeout`, never `wait_for`: on Python 3.11 `wait_for` runs `aw` as a task of its
    own, and a KeyboardInterrupt raised in a task escapes the event loop instead of reaching the route's handler (CI,
    2026-12-12); `timeout` awaits it in this task, as 3.12's `wait_for` does."""
    left = deadline - time.monotonic()
    if left <= 0:
        if asyncio.iscoroutine(aw):
            aw.close()
        raise NoAnswer
    try:
        async with asyncio.timeout(left):
            return await aw
    except TimeoutError:
        raise NoAnswer from None


async def _until_up(connect: Callable[[], Awaitable[Any]], sleep: Callable[[float], Awaitable[Any]],
                    clock: Callable[[], float], deadline: float) -> Any:
    t0 = clock()
    while True:
        res = await _within(connect(), deadline)
        if res.phase != "provisioning" or clock() - t0 > CONNECT_WAIT_S:
            return res
        await sleep(POLL_S)


async def _login(api: Any, app: Any, command: str, sleep: Callable[[float], Awaitable[Any]],
                 clock: Callable[[], float]) -> Any:
    """One login-shape command; a login worker still warming (`cold_start`) is waited for. Each call runs under
    LOGIN_CALL_S: one that never returns is NoAnswer."""
    t0 = clock()
    while True:
        out = await _within(api.run_shell(app, command), time.monotonic() + LOGIN_CALL_S)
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
    cmd = SCHEDULER_CMDS.get(t.scheduler or "")
    out = await _login(api, app, cmd or LIVENESS_CMD, sleep, clock)
    raw["scheduler"] = _said(out)
    if not _ok(out):
        return _failed_check("scheduler", out)
    if cmd:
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
    canary = api.canary(app)   # the login worker's own report, read after its commands answered
    if canary is not None and getattr(canary, "ok", False):
        for key, value in (("python", getattr(canary, "worker_python", None)),
                           ("endpoint", getattr(canary, "worker_gce", None))):
            if public.version(value):   # written only when it is strictly a version
                ev[key] = value
    return Outcome("pass", public.PASS_LOGIN, "login")


async def _teardown(api: Any, app: Any, sleep: Callable[[float], Awaitable[Any]]) -> Any:
    st = None
    for i in range(TEARDOWN_TRIES):
        try:
            st = await _within(api.teardown(app), time.monotonic() + TEARDOWN_CALL_S)
        except NoAnswer:
            return None   # not confirmed: said, with the endpoint to tear down by hand (`_left_running`)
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


async def bring_up(api: Any, app: Any, t: Target, raw: dict[str, Any], *, sleep: Callable[[float], Awaitable[Any]],
                   clock: Callable[[], float], deadline: float, fresh: bool = True) -> Any:
    """connect_facility for `t`, every call before `deadline` (NoAnswer): a facility route attaches; a personal route
    is polled until its login node is up; a brought cluster is probed — afresh when `fresh` (the connects level: the
    config a sweep before proved is forgotten, the runner's own state only, so the cache never stands in for the
    probe; the runs level reuses the one its connects level just proved) — and its proposal confirmed as it stands.
    Run inside `_endpoint_name` for a brought cluster. What it answered is kept in `raw` (local)."""
    if t.kind == "facility":
        app.session_facilities[t.connect_as] = t.entry
        res = await _within(api.connect(app, t.connect_as), deadline)
    elif t.kind == "personal":
        app.session_facilities[t.connect_as] = t.entry
        res = await _until_up(lambda: api.connect(app, t.connect_as), sleep, clock, deadline)
    else:
        if fresh:
            api.forget_config(t.host)
        res = await _within(api.connect(app, t.connect_as, ssh_host=t.host), deadline)
        raw["probe"] = {"phase": res.phase, "notice": res.notice}
        proposal = getattr(res, "proposed_details", None)
        if res.phase == "proposed_facility_details" and proposal is not None:
            # the proposal confirmed as it stands (the maintainer's sweep is the yes); env_setup left to the server,
            # as the connect asks; the manifest's public corrections applied; the endpoint's title the runner's name,
            # as its registration's
            details = proposal.model_copy(update={"env_setup": None, **t.details, "display_name": t.endpoint_name})
            t.scheduler = details.scheduler
            res = await _until_up(lambda: api.connect(app, t.connect_as, details=details), sleep, clock, deadline)
        elif res.phase == "provisioning":
            res = await _until_up(lambda: api.connect(app, t.connect_as, ssh_host=t.host), sleep, clock, deadline)
    raw["connect"] = {"phase": res.phase, "notice": res.notice}
    return res


async def shielded(make: Callable[[], Awaitable[Any]], what: str,
                   out: Callable[[str], None]) -> tuple[Any, str, bool]:
    """`make()` run to its end whatever is pressed or cancelled meanwhile (a teardown, a block's release): Ctrl-C held
    off (`hold_interrupts`), and a cancel of the sweep's task waits for it — never abandoned. Returns (its answer, or
    the exception it raised; why it failed, said locally; whether anything was pressed or cancelled meanwhile)."""
    st: Any = None
    why = ""
    interrupted = False
    with hold_interrupts(what, out) as pressed:
        td = asyncio.ensure_future(make())
        while True:
            try:
                st = await asyncio.shield(td)
                break
            except asyncio.CancelledError:   # cancelled again (not by a Ctrl-C: held here): never abandoned —
                interrupted = True           # it is waited for, and its answer is the route's
                task = asyncio.current_task()
                if task is not None:
                    task.uncancel()
            except Exception as exc:  # noqa: BLE001 - said, never hidden: the login node may still run it
                why = f"{type(exc).__name__}: {_short(exc, 300)}"
                st = exc
                break
    return st, why, interrupted or bool(pressed)


def teardown_said(word: str, st: Any, why: str, ev: dict[str, Any], raw: dict[str, Any]) -> tuple[bool, str, str]:
    """What a teardown's (or a detach's) answer `st` means: (done, its public kind when not done, why — local). The
    evidence gets its status (allow-listed), the raw log what it said."""
    if isinstance(st, BaseException):
        ev[word] = "error"
        return False, public.teardown_error(word, st), why
    if st is None:
        ev[word] = public.OTHER
        return False, public.not_confirmed(word, "other"), why
    ev[word] = st.status if st.status in public.STATUSES else public.OTHER
    raw[word] = {"status": st.status, "notice": st.notice}
    return st.status == "down", public.not_confirmed(word, st.status), why or (
        f"it answered {st.status}: {_short(st.notice, 300)}")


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
    deadline = time.monotonic() + CONNECT_WAIT_S   # every connect call, the probe included, within it (NoAnswer)
    with _endpoint_name(t.endpoint_name if t.kind == "brought" else None):
        try:
            res = await bring_up(api, app, t, raw, sleep=sleep, clock=clock, deadline=deadline)
            if t.kind == "facility":
                outcome = _classify(res) or Outcome("pass", public.PASS_FACILITY, "connect")
            else:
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
        except NoAnswer:   # a call that never returned in its budget: the route fails, its teardown still runs
            outcome = (Outcome("failed", public.NOT_UP, "connect", {}, f"no answer from hpc-bridge's connect within "
                               f"{CONNECT_WAIT_S:g} s (the probe or the bring-up hung)") if step == "connect" else
                       Outcome("failed", public.LOGIN_NO_ANSWER, "login", {}, f"a login-node check gave no answer "
                               f"within {LOGIN_CALL_S:g} s"))
        except Exception as exc:  # noqa: BLE001 - a failure is a result: its kind published, its text kept local
            outcome = Outcome("failed", public.error(exc), step, {"error": public.class_name(exc)},
                              f"{step}: {type(exc).__name__}: {_short(exc)}")
        word = "detach" if t.kind == "facility" else "teardown"
        st, why, held = await shielded(lambda: _teardown(api, app, sleep), f"the {word} of {t.facility} ({t.route})",
                                       out)
        interrupted = interrupted or held
    done, kind, why = teardown_said(word, st, why, ev, raw)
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
