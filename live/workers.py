"""One worker process per facility: a sweep's facilities run side by side, at most `--jobs N` at once (default 4).

Why (the maintainer, 2026-12-12): the first billed `runs` sweep ran every facility one after another and lost Delta
and Expanse to queues longer than its wait. Facilities share nothing a sweep must take in turn (each has its own
hosts, account and month), so each runs in a worker of its own. A facility's routes stay one after another in its
worker: they share a login node and an account, and some debug queues allow one job per user.

The parent (live/run.py) holds `<root>/sweep.lock` for the whole sweep, starts the workers in the plan's order, passes
on each one's lines prefixed with its facility, gathers their results in the plan's order, writes one results file
and one log, and pushes once. It watches until every worker it started has ended, whatever it meets meanwhile (a line
it cannot print, a worker the system will not start, an error of its own), so none is left running unwatched. Each
worker (`python -m live.workers <spec>`):
- runs in a session of its own, its stdin not the terminal: the terminal's Ctrl-C reaches the parent alone, never a
  worker's ssh. What it prints goes to a file the parent reads, so a worker never waits on the parent, and runs to its
  end (its releases and teardowns included) should the parent die;
- inherits the sweep's lock, so the lock is held until the last worker ends, even should the parent die first (and
  the parent only ever closes its own descriptor: an unlock would let the lock go under its workers too);
- keeps hpc-bridge's state in `<root>/state/<facility>`: its session (one bound endpoint, one meter, one spend
  approval) and its login-node records are never another facility's;
- shares the maintainer's Globus login, signed in once. hpc-bridge rides the Globus Compute SDK's own token store
  (`storage.db` in `~/.globus_compute`, or GLOBUS_COMPUTE_USER_DIR: hpc_bridge/login.py), which HPC_BRIDGE_STATE_DIR
  does not move, so every worker reads the one store the parent checked. It is SQLite (the SDK's
  SQLiteTokenStorage), whose file lock orders the writes of a token refresh, and a refresh does not use up a Globus
  refresh token (it stays valid while it is used), so two workers refreshing at once both stay signed in;
- shares the maintainer's SSH sign-ins (HPC_BRIDGE_SSH_CONTROL_DIR): different facilities, different hosts;
- shares the month's ledger (`<root>/spend.json`), every check-and-book and settle under its lock (runs.Ledger);
- runs run.py's `sweep` over its facility's steps. It is handed its steps as a snapshot (the spec, a pickle: an edit
  of the local file during the sweep never reaches a worker started later) and hands back its outcomes as JSON.

Ctrl-C: the parent passes the first on to every worker running (each stops after its route in flight, whose block's
release and teardown still run, as a sweep's always have), starts no more, and waits for them all; a later press is
said, not passed on, so nothing is cut short. A worker never meets Python's default Ctrl-C handler: it starts with
SIGINT blocked and counts presses from its first line on, so a Ctrl-C landing as its sweep ends never costs what
finished. Ctrl-\\ (or `kill <pid>`) is passed on to every worker, and all quit at once, as the runner always has.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime as dt
import json
import os
import pickle
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from live import connects, public, runs, scrub
from live.connects import HpcBridge, Outcome

if TYPE_CHECKING:
    from live.run import Planned, Progress

CHECKOUT = Path(__file__).resolve().parents[1]
COMMAND = [sys.executable, "-u", "-m", "live.workers"]   # a worker process: this checkout's code, output unbuffered
DEFAULT_JOBS = 4
POLL_S = 0.2         # how often the parent looks at its workers
PRESS_POLL_S = 0.2   # how often a worker looks for a Ctrl-C passed on
EXIT_INTERRUPTED = 130
CTRL_C_FIRST = ("Ctrl-C: each facility's route in flight finishes first, its block's release and its teardown "
                "included, then the sweep stops; no facility starts after it (Ctrl-\\ quits at once, leaving them as "
                "they are).")
CTRL_C_AGAIN = "Ctrl-C again: the workers still finish their releases and teardowns first (Ctrl-\\ quits at once)."


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


@dataclass
class Job:
    """One facility's part of a sweep: what its worker is given (pickled into its spec file, 0600)."""
    facility: str
    steps: list[Planned]       # its routes and levels, in the plan's order
    closed: set[str]           # the MFA hosts still closed after the sign-in round
    sweep: str                 # the sweep's id
    root: Path                 # the runner's dir: the worker's hpc-bridge state under it, and the month's ledger
    scrubber: scrub.Scrubber   # the terminal's scrub
    runs: bool = False         # the runs level is in the sweep (its ledger: <root>/spend.json)
    stewards: bool = False     # a stewards sweep: each runs level watched (live.steward_checks)


@dataclass
class Result:
    """What a worker hands back: each step it ran with its outcome, in order, and whether it was interrupted."""
    done: list[tuple[Planned, Outcome]] = field(default_factory=list)
    interrupted: bool = False


def jobs_for(plan: Sequence[Planned], *, closed: set[str], sweep: str, root: Path, scrubber: scrub.Scrubber,
             runs_level: bool, stewards: bool = False) -> list[Job]:
    """One job per facility, in the plan's order, each with its steps in the plan's order."""
    jobs: dict[str, Job] = {}
    for p in plan:
        job = jobs.setdefault(p.facility.id, Job(p.facility.id, [], closed, sweep, root, scrubber, runs_level,
                                                 stewards))
        job.steps.append(p)
    return list(jobs.values())


def _write_private(path: Path, data: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)


def result_text(job: Job, result: Result) -> str:
    """A worker's result as JSON: each step by its place in the job's steps, with its outcome's fields — plain data
    once every block is settled (`later`, a block awaiting its bill, is left out) — and whether it was interrupted."""
    done = [[next(i for i, s in enumerate(job.steps) if s is p),
             {f.name: getattr(o, f.name) for f in dataclasses.fields(o) if f.name != "later"}] for p, o in result.done]
    return json.dumps({"done": done, "interrupted": result.interrupted}, default=str)


def result_from(job: Job, text: str) -> Result:
    """A worker's JSON result, read back against the parent's own job: each outcome paired with the parent's step."""
    data = json.loads(text)
    return Result([(job.steps[i], Outcome(**fields)) for i, fields in data["done"]], bool(data["interrupted"]))


# ------------------------------------------------------------------------------------------- in a worker

def own_state(root: Path, facility: str) -> Path:
    """hpc-bridge's state for this facility's worker alone, `<root>/state/<facility>` (HPC_BRIDGE_STATE_DIR): its
    session (one bound endpoint, one meter, one spend approval) and its login-node records are never another
    facility's. The rest of the runner's isolation (run.isolate) comes from the parent's environment."""
    state = root / "state" / facility
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.environ["HPC_BRIDGE_STATE_DIR"] = str(state)
    return state


def work(job: Job, *, pressed: list[int] | None = None, clock: Callable[[], dt.datetime] = _utcnow,
         out: Callable[[str], None] = print) -> Result:
    """One facility's steps in this process (run.py's `sweep`), in hpc-bridge state of its own. `pressed`: the Ctrl-C
    presses its process counts (`main`); the first cancels the sweep, cooperatively (`_until_pressed`). What finished is
    kept whatever happens (a KeyboardInterrupt raised in the sweep included: the step in flight is then recorded as
    interrupted, with what it may have left), and at the runs level a facility route's block whose accounting was never
    read is settled as not read."""
    from live import run, steward_checks  # here, not at the top: run.py imports this module

    own_state(job.root, job.facility)
    progress = run.Progress()
    ctx = runs.Ctx(runs.Ledger(job.root / "spend.json"), job.sweep, now=clock) if job.runs else None
    api = (steward_checks.StewardApi() if job.stewards else runs.Billed()) if ctx is not None else HpcBridge()
    sweep = run.sweep(job.steps, api, closed=job.closed, progress=progress, scrubber=job.scrubber, out=out, ctx=ctx,
                      stewards=job.stewards and ctx is not None)
    try:
        asyncio.run(_until_pressed(sweep, pressed if pressed is not None else []))
    except KeyboardInterrupt:   # raised in the sweep and not handled by its route
        _record_interrupted(progress, out)
    if ctx is not None:
        _settle_unread(progress, ctx, out)
    return Result(progress.done, progress.interrupted or bool(pressed))


async def _until_pressed(sweep: Coroutine[Any, Any, None], pressed: list[int]) -> None:
    """The sweep as a task, cancelled at the first press counted in `pressed`: its route in flight stops as on any
    Ctrl-C (its block's release and its teardown shielded and run to their end), and the sweep stops after it. A press
    before the sweep began cancels it before any route."""
    task = asyncio.ensure_future(sweep)
    cancelled = False
    while not task.done():
        if pressed and not cancelled:
            cancelled = True
            task.cancel()
        await asyncio.wait({task}, timeout=PRESS_POLL_S)
    if not task.cancelled():
        task.result()   # an error the sweep raised is raised here


def _record_interrupted(progress: Progress, out: Callable[[str], None]) -> None:
    """The step in flight when a KeyboardInterrupt escaped the sweep: recorded as interrupted, with what it may have
    left."""
    progress.interrupted = True
    current = progress.current
    if current is None:
        return
    warn = ([connects._left_running(current.target, "the sweep was interrupted while it ran")]
            if current.target.kind != "facility" else [])
    if current.level == "runs":
        warn.append(f"{current.label}: its runs block may have started and may still bill: list your jobs on a "
                    f"{current.facility.id} login node and cancel the hpc-bridge one by its job id.")
    progress.done.append((current, Outcome("skipped", public.INTERRUPTED, "interrupted", {}, "interrupted",
                                           warnings=warn, interrupted=True)))
    for w in warn:
        out(f"WARNING: {w}")


def _settle_unread(progress: Progress, ctx: runs.Ctx, out: Callable[[str], None]) -> None:
    """A facility route's block whose accounting was never read (the sweep stopped before the personal route read it):
    settled as not read, at its worst case."""
    for i, (q, o) in enumerate(progress.done):
        if o.later is not None:
            before = len(o.warnings)
            progress.done[i] = (q, runs.settle(o, None, "interrupted", ctx.ledger))
            for w in o.warnings[before:]:
                out(f"WARNING: {w}")


def main(argv: Sequence[str]) -> int:
    """A worker process. Its Ctrl-C handler is the first thing it sets, and stays for the whole of its life: it started
    with SIGINT blocked (`Process`), so a Ctrl-C passed on that early waits for this handler, and it never meets
    Python's default one, whose KeyboardInterrupt could land anywhere (after its sweep, say, costing what finished). A
    press is counted, and `work` turns it into the sweep's cancellation. Its result is written beside its spec (JSON)
    under the same handler."""
    pressed: list[int] = []
    signal.signal(signal.SIGINT, lambda signum, frame: pressed.append(signum))
    signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})   # one held since it started lands here now
    connects._SAID_NO_TERMINAL = True   # its stdin is never the terminal, by design: the parent alone hears that
    spec = Path(argv[0])
    job = pickle.loads(spec.read_bytes())
    result = work(job, pressed=pressed)
    _write_private(spec.with_suffix(".result"), result_text(job, result).encode())
    return EXIT_INTERRUPTED if result.interrupted else 0


# ------------------------------------------------------------------------------------------- the parent

class Worker(Protocol):
    """A started worker, as the parent sees it."""
    job: Job
    lines: list[str]   # what it printed, for the sweep's log

    def pass_on(self) -> None: ...                  # print what it printed since last asked, prefixed
    def finished(self) -> bool: ...
    def interrupt(self) -> None: ...                # a Ctrl-C passed on
    def stop_now(self, signum: int) -> None: ...    # Ctrl-\ or SIGTERM passed on
    def result(self) -> Result | None: ...          # once finished: its result, or None when it handed none back


def worker_env() -> dict[str, str]:
    """This process's environment (the runner's isolation already in it: run.isolate) with this checkout's code first
    on the worker's path, so the worker runs the code under test whatever the directory it starts in."""
    import hpc_bridge

    first = [str(CHECKOUT), str(Path(hpc_bridge.__file__).resolve().parents[1])]
    rest = os.environ.get("PYTHONPATH", "")
    return {**os.environ, "PYTHONPATH": os.pathsep.join([*first, rest] if rest else first)}


@contextlib.contextmanager
def _sigint_blocked() -> Iterator[None]:
    """SIGINT blocked in this thread while a worker is started: the worker inherits it blocked, so a Ctrl-C passed on
    before its own handler is in place waits for that handler (`main`). One pressed here meanwhile waits too, then
    reaches this process's handler."""
    before = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)


class Process:
    """A worker in a process of its own (`COMMAND <spec>`): a session of its own with its stdin not the terminal, SIGINT
    blocked until its handler is in place, and the sweep's lock inherited; what it prints goes to a file (0600) the
    parent passes on line by line. It reads the real clock (`clock` is for a worker run in this process)."""

    def __init__(self, job: Job, *, work_dir: Path, out: Callable[[str], None], lock: int | None,
                 clock: Callable[[], dt.datetime]) -> None:
        self.job, self._out, self._partial = job, out, b""
        self.lines: list[str] = []
        self.spec = work_dir / f"{job.facility}.spec"
        _write_private(self.spec, pickle.dumps(job))
        output = work_dir / f"{job.facility}.out"
        sink = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with _sigint_blocked():
                self.popen = subprocess.Popen([*COMMAND, str(self.spec)], cwd=CHECKOUT, env=worker_env(),
                                              stdin=subprocess.DEVNULL, stdout=sink, stderr=subprocess.STDOUT,
                                              start_new_session=True, pass_fds=() if lock is None else (lock,))
        finally:
            os.close(sink)
        self._reading = output.open("rb")

    def pass_on(self, *, final: bool = False) -> None:
        data = self._partial + self._reading.read()
        *complete, self._partial = data.split(b"\n")
        if final and self._partial:
            complete.append(self._partial)
            self._partial = b""
        for raw in complete:
            line = raw.decode("utf-8", "replace").rstrip("\r")
            self.lines.append(line)
            self._out(f"[{self.job.facility}] {line}")

    def finished(self) -> bool:
        return self.popen.poll() is not None

    def interrupt(self) -> None:
        self.stop_now(signal.SIGINT)

    def stop_now(self, signum: int) -> None:
        if self.popen.returncode is None:   # not reaped yet: its pid is still its own
            with contextlib.suppress(ProcessLookupError):
                os.kill(self.popen.pid, signum)

    def result(self) -> Result | None:
        self.pass_on(final=True)
        self._reading.close()
        try:
            return result_from(self.job, self.spec.with_suffix(".result").read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001 - none handed back whole (it ended before it wrote one): the parent says so
            return None


class InThisProcess:
    """A worker run in this process, to its end, as it is started: the tests' (their fakes of hpc-bridge and their clock
    live in this process). Its lines are passed on as it prints them, its result goes through the same JSON as a
    process's, and this process's HPC_BRIDGE_STATE_DIR is set back after."""

    def __init__(self, job: Job, *, work_dir: Path, out: Callable[[str], None], lock: int | None,
                 clock: Callable[[], dt.datetime]) -> None:
        self.job = job
        self.lines: list[str] = []

        def said(text: str) -> None:
            for line in str(text).splitlines() or [""]:
                self.lines.append(line)
                out(f"[{job.facility}] {line}")

        before = os.environ.get("HPC_BRIDGE_STATE_DIR")
        try:
            self._result: Result | None = result_from(job, result_text(job, work(job, clock=clock, out=said)))
        finally:
            if before is None:
                os.environ.pop("HPC_BRIDGE_STATE_DIR", None)
            else:
                os.environ["HPC_BRIDGE_STATE_DIR"] = before

    def pass_on(self) -> None:
        pass

    def finished(self) -> bool:
        return True

    def interrupt(self) -> None:
        pass

    def stop_now(self, signum: int) -> None:
        pass

    def result(self) -> Result | None:
        return self._result


START: Callable[..., Worker] = Process   # how a worker starts: a process of its own (the tests': InThisProcess)


@dataclass
class Gathered:
    """The workers' results, in the plan's order: each step run with its outcome; whether the sweep was interrupted;
    each job whose worker handed back no results, and each whose worker could not start (nothing of it ran); each
    facility's lines, for the sweep's log; and the error that stopped the parent watching normally, if one did (its
    workers were then stopped as by Ctrl-C, and waited for)."""
    done: list[tuple[Planned, Outcome]] = field(default_factory=list)
    interrupted: bool = False
    lost: list[Job] = field(default_factory=list)
    unstarted: list[Job] = field(default_factory=list)
    lines: dict[str, list[str]] = field(default_factory=dict)
    error: str = ""


def _never_raises(out: Callable[[str], None]) -> Callable[[str], None]:
    """`out`, a line it cannot print dropped: a closed pipe (`| tee`, gone with the terminal's Ctrl-C) or a closed file
    never stops the parent watching its workers."""
    def say(line: str) -> None:
        try:
            out(line)
        except (OSError, ValueError):
            pass
    return say


def run_all(jobs: Sequence[Job], *, at_once: int, work_dir: Path, lock: int | None = None,
            clock: Callable[[], dt.datetime] = _utcnow, out: Callable[[str], None] = print) -> Gathered:
    """Each job's worker, at most `at_once` running, started in the plan's order, their lines passed on as they come;
    their results gathered in the plan's order. The first Ctrl-C is passed on to every worker running, and none starts
    after it (nor after a worker comes back interrupted); a later one is said, not passed on. It watches until every
    worker it started has ended: a line it cannot print is dropped, a worker the system will not start is said (and none
    starts after it), and any other error stops every worker as a Ctrl-C would, then waits for them."""
    say = _never_raises(out)
    work_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    waiting = list(jobs)
    running: list[Worker] = []
    started: list[Worker] = []
    results: dict[str, Result | None] = {}
    gathered = Gathered()
    stopping = passed_on = said_again = False
    with _signals_passed_on(running) as pressed:
        while running or (waiting and not stopping):
            try:
                if pressed and not passed_on:
                    passed_on = stopping = True
                    for w in running:
                        w.interrupt()
                    say(CTRL_C_FIRST)
                elif len(pressed) > 1 and not said_again:
                    said_again = True
                    say(CTRL_C_AGAIN)
                if waiting and len(running) < at_once and not stopping:   # one start a turn, then a look at them all
                    job = waiting.pop(0)
                    try:
                        w = START(job, work_dir=work_dir, out=say, lock=lock, clock=clock)
                    except OSError as exc:   # the system refused it (EAGAIN, ENOSPC …): nothing of it ran
                        stopping = True
                        gathered.unstarted.append(job)
                        say(f"{job.facility}: its worker could not start ({type(exc).__name__}: {exc}); nothing of it "
                            "ran, and no facility starts after it.")
                    else:
                        started.append(w)
                        running.append(w)
                for w in list(running):
                    w.pass_on()
                    if w.finished():
                        running.remove(w)
                        results[w.job.facility] = r = w.result()
                        stopping = stopping or (r is not None and r.interrupted)
            except Exception as exc:  # noqa: BLE001 - its workers are still out there: stopped, and waited for
                if not gathered.error:
                    gathered.error = f"{type(exc).__name__}: {exc}"
                    passed_on = stopping = True
                    for w in running:
                        w.interrupt()
                    say(f"the runner met an error ({gathered.error}): every worker is stopped as by Ctrl-C, and "
                        "waited for.")
                time.sleep(POLL_S)
                continue
            if running and not (waiting and len(running) < at_once and not stopping):
                time.sleep(POLL_S)
    gathered.interrupted = bool(pressed)
    for w in started:
        r = results.get(w.job.facility)
        gathered.lines[w.job.facility] = w.lines
        if r is None:
            gathered.lost.append(w.job)
        else:
            gathered.done += r.done
            gathered.interrupted = gathered.interrupted or r.interrupted
    return gathered


@contextlib.contextmanager
def _signals_passed_on(running: list[Worker]) -> Iterator[list[int]]:
    """While the workers run (in the main thread, where signals land): each Ctrl-C counted for `run_all`, which passes
    the first on; Ctrl-\\ and SIGTERM, the hard stops, passed on to every worker at once, then this process quits as it
    would have."""
    pressed: list[int] = []
    if threading.current_thread() is not threading.main_thread():
        yield pressed
        return

    def count(signum: int, frame: Any) -> None:
        pressed.append(signum)

    def quit_all(signum: int, frame: Any) -> None:
        for w in list(running):
            w.stop_now(signum)
        signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)

    before = {s: signal.signal(s, h) for s, h in ((signal.SIGINT, count), (signal.SIGQUIT, quit_all),
                                                 (signal.SIGTERM, quit_all))}
    try:
        yield pressed
    finally:
        for s, h in before.items():
            signal.signal(s, h if h is not None else signal.SIG_DFL)


if __name__ == "__main__":
    from live import workers  # under its own name, not __main__: one copy of it (its Job unpickles as live.workers')

    code = workers.main(sys.argv[1:])
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)   # the Globus Compute SDK can leave threads that hold the interpreter open (as run.py)
