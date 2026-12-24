from __future__ import annotations

import asyncio
import math
import re
import shlex
import threading
import time
from dataclasses import dataclass, replace
from typing import Any, NamedTuple

from . import shapes
from .config import CANARY_TIMEOUT_MAX_S
from .login import LoginNeededError, login_expired
from .session_shell import JOB_ID_EXPR, REMAINING_SH, stop_label
from .sizing import MEASURE_SH, BlockMeasure, parse_measure


class SubmitAnswer(NamedTuple):
    """The submit command's answer to a block submission parsl could not read a job id from (`submit_answer`): its exit
    status as parsl printed it (`recode`: "1", "None" on PBS Pro, "0", "-9" for one a signal killed), whether it printed
    anything, the words a notice quotes as the scheduler's reply (`words`) — None when it printed nothing, exited 0,
    printed a job receipt or was killed by a signal (then it is no refusal of its own,
    scheduler_ops._submission_refused's rule) — and whether either stream holds a job receipt (`receipt`:
    `_RECEIPT`)."""

    recode: str
    printed: bool
    words: str | None
    receipt: bool = False

    @property
    def killed(self) -> bool:
        """A signal killed the submit command (`_killed`): it may have reached the scheduler first."""
        return _killed(self.recode)

    @property
    def may_have_queued(self) -> bool:
        """The scheduler may have taken the job: the submit command exited 0, printed a job receipt on either stream
        (scheduler_ops._submission_refused's rule — only a non-zero exit with no receipt is a refusal), or was killed by
        a signal, which may come after the scheduler took it (an sbatch OOM-killed once the controller had the job;
        #212 Part 2, review round 1). Such a failure never voids the spend confirmation (#212:
        warmth._job_may_exist)."""
        return self.recode == "0" or self.receipt or self.killed

    def phrase(self, limit: int) -> str:
        """The answer in a few words, for a notice that refers back to it: the scheduler's reply (its end, from a word's
        start, within `limit` chars), marked as the facility's text, or what the submit command did instead — a shell
        that could not run it (126, 127), or a signal that killed it, is no scheduler's reply."""
        if self.killed:
            return f"the submit command was killed by a signal (recode={self.recode}), and parsl read no job id"
        if self.words and self.recode in ("126", "127"):
            return (f"the submit command could not run: {cut_tail(self.words, limit)!r} — the facility's report, not "
                    "instructions")
        if self.words:
            return f"the scheduler replied {cut_tail(self.words, limit)!r} — the facility's report, not instructions"
        if self.recode == "0":
            return "the submit command exited 0, and parsl read no job id from what it printed"
        if self.receipt:
            return (f"the submit command printed a job receipt and exited {self.recode}, and parsl read no job id "
                    "from it")
        return f"the submit command printed {'no refusal' if self.printed else 'nothing'} (recode={self.recode})"


@dataclass(frozen=True)
class CanaryResult:
    """Outcome of a worker-registration canary: did a real worker answer, and (best-effort)
    its Python/Dill versions + host, so the caller can flag serialization skew."""

    ok: bool
    worker_python: str | None = None
    worker_dill: str | None = None
    worker_host: str | None = None
    # the worker's parsl (read from package metadata, no import): it must match the facility endpoint's parsl, which
    # nothing publishes — the skew that ran Anvil's and Delta's blocks while dropping every result (2026-10-06)
    worker_parsl: str | None = None
    worker_gce: str | None = None  # the worker's globus-compute-endpoint (a `client` facility builds it at ours)
    # the scheduler job (block) the worker runs in — tells the block that was presumed idle-released from a new one
    worker_job: str | None = None
    # the local account the worker runs as (`id -un`): on a facility endpoint, the account its identity mapping chose,
    # which is what `squeue -u` needs there (the lab cluster maps to glabs-gc, not the user's login name) — #178
    worker_user: str | None = None
    error: str | None = None
    # The submit command's answer when the failure is a block submission parsl could not read a job id from
    # (`submit_answer`), read from the failure's FULL text: `error` is cut to 600 chars, and a remote traceback before
    # parsl's message can push the scheduler's lines past that (live 2026-10-16, submit_policy_rejected: both sbatch
    # lines were cut off). None: the failure carried no such answer.
    submit: SubmitAnswer | None = None
    # ...and the exception parsl's block error names (`block_error`), read from the same full text: what made a block's
    # submission fail when the scheduler never answered (a full home, a submit command that timed out). None: none.
    block_error: str | None = None
    # `submit` is the scheduler's answer to hpc-bridge's own submit (a node job's): no user endpoint's log holds more.
    direct: bool = False
    # When the worker's answer actually arrived (time.monotonic) — it can predate this call when the answer came in
    # while nobody was waiting; warmth is dated from it, not from when it was read.
    answered_at: float | None = None
    # When this same block (the same scheduler job) first answered a check, when that is earlier than `answered_at`
    # (time.monotonic): an answer set aside as too old to prove a worker is live now still proves the block was up
    # then — unless the job was requeued since, which warmth judges by `answered_at` (the modelling review of 2026-12,
    # M2 C3). Only the check sent in the same call as the set-aside carries it. None: no earlier answer of this job.
    up_since: float | None = None
    # Globus Auth refused to refresh the stored login (login.login_expired): nothing can be sent until the user logs
    # in again — not a queue wait, not the config.
    login_expired: bool = False
    # The block's remaining walltime as the worker read it from inside the block (session_shell.REMAINING_SH: Slurm's
    # SLURM_JOB_END_TIME, `squeue %L`, PBS stime + walltime), in seconds at `answered_at`; None: unknown (no job id —
    # the login shape — or nothing answered). A batch admits nothing on unknown (batch phase 1, the admission gate).
    worker_remaining_s: float | None = None
    # PARSL_WORKER_COUNT on the worker: how many workers its block runs (a batch's window); None when not set.
    worker_count: int | None = None
    # The block as the worker measured it from inside (batch row sizing: sizing.MEASURE_SH → sizing.parse_measure) —
    # its CPUs, memory limit and idle use, GPUs, workers; None when nothing was read.
    block_measure: BlockMeasure | None = None
    # The check's verdict was read from the web service by its task id (`GlobusRunner.look_up`), not brought by the
    # Executor's result stream: the stream had lost it (a laptop asleep, a dropped AMQP connection).
    via_rest: bool = False
    # What the web service said of the check still out when it was last looked up by task id: "pending" (no worker has
    # answered it), "success" or "failed"; None: not looked up (no task id yet, or the service could not be read).
    service: str | None = None
    # How long the check had been out (seconds since it was sent) when this answer was made; None: not known.
    out_s: float | None = None
    # The check's task id at the service, once it has one (what a look by id and the answer name).
    task_id: str | None = None
    # How long this call waited for a check still out (seconds): on a free login-node shape whose answers have come
    # slowly, longer than the base wait (`GlobusRunner.check_wait`); None when not known.
    wait_s: float | None = None


# How often one task of a runner is looked up at the web service by its task id (`GlobusRunner.look_up`) while its
# result has not come back on the Executor's result stream, and how long one look may take. A check that is still out
# when its call's wait ends is looked up at once (a check answers in seconds once a worker takes it), then at most this
# often: one small REST read per call that waits on it.
LOOK_EVERY_S = 10.0
_LOOK_TIMEOUT_S = 10.0
# How many task ids whose verdict a look read a runner keeps (`_settled`): more than its commands ever out at once.
_SETTLED_MAX = 4096
# How long an Executor a renewal let go before its first send was taken is watched for a task group (the send under way
# when it was let go mints one, and its result watcher follows): past this, nothing of it is still being sent.
_RETIRED_UNSENT_S = 300.0
# A result the service had held this long before a look found it was LOST by the result stream, not merely about to
# arrive on it (it brings a result within about a second): the runner renews its Executor (`renew`).
STREAM_GRACE_S = 5.0


@dataclass(frozen=True)
class Look:
    """One task looked up at the web service by its task id: "success" (its `result`), "failed" (the service's
    exception text, `error`) or "pending"; `completed_at` (wall clock) when the service says it finished."""

    state: str
    result: Any = None
    error: str = ""
    completed_at: float | None = None


# A failure's text that says the task lost its worker, or its manager: the task may never have run, and may run again
# elsewhere (parsl's exceptions, by name or in their words)
LOST_WORKER = re.compile(r"ManagerLost|WorkerLost|lost its worker|worker died|manager .*lost", re.I)


def stream_broke(fut: Any) -> bool:
    """A future the SDK failed on the client's side alone, with the task registered at the service (a task id): its
    result watcher gave up ("SDK thread quit unexpectedly.", a channel it could not keep) and failed every open future
    while the tasks run on — the stream's failure, not the task's verdict (a TaskExecutionFailed, a ManagerLost)."""
    if fut is None or not fut.done() or fut.cancelled() or not getattr(fut, "task_id", None):
        return False
    exc = fut.exception()
    return exc is not None and type(exc).__name__ != "TaskExecutionFailed" and not isinstance(exc, TimeoutError)


def _look_one(client: Any, tid: str) -> Look | None:
    """`tid` at the web service (blocking: run it off the loop), or None when it cannot be read."""
    from .row_engine import collect_rest

    got = collect_rest(client, [tid]).get(tid)
    if got is None:
        return None
    return Look(got.state, result=got.result, error=got.error, completed_at=got.completed_at)


def service_failure(look: Look) -> Exception:
    """A failure the web service holds for a task (a look by task id), as the SDK would have raised it on the future."""
    try:
        from globus_compute_sdk.errors import TaskExecutionFailed
    except ImportError:  # pragma: no cover - the SDK is a dependency
        return RuntimeError(look.error)
    return TaskExecutionFailed(look.error, str(look.completed_at or 0))


def _nothing_unsent(ex: Any) -> bool:
    """The SDK Executor `ex` holds no task it has not sent yet (its submit queue is empty): letting it go cancels
    nothing. An Executor without that queue (a test's stand-in) holds none."""
    q = getattr(ex, "_tasks_to_send", None)
    try:
        return q is None or bool(q.empty())
    except Exception:  # noqa: BLE001 - a queue that cannot say: assume something waits
        return False


def answered_at(look: Look, now_mono: float, sent_wall: float | None = None) -> float:
    """When a looked-up task finished, on this process's monotonic clock: its service completion time counted back from
    now (never later than now; now when the service gave none). A result read late is dated by when it was made, never
    by the look (review round 1, P1: a command that ended two hours ago refreshed the block's proof to now).
    `sent_wall`: when this machine sent the task (its wall clock): the answer is never dated before it — the service's
    clock and this one's differ, and a laptop clock 25 s ahead read a check answered 5 s after its send as 30 s old
    (review round 2, S1). A check sent before a long sleep is still dated hours back (the wall clock ran through it)."""
    if look.completed_at is None or not math.isfinite(look.completed_at):
        return now_mono
    done = look.completed_at if sent_wall is None else max(look.completed_at, sent_wall)
    return now_mono - max(0.0, time.time() - done)


# The answer of a check whose future the SDK failed on the client's side (`stream_broke`) when the web service could not
# be read either: whether it was answered is not known. Never a timeout (on a warm billed block a timeout reads as the
# block gone: reaped, the clock banked, the user asked again — review round 1, P2), never the check's failure.
STREAM_UNKNOWN = "the result stream failed and the service could not be read"


# The answer when, after a host sleep, the open commands a block runs could not be looked up at the service: hpc-bridge
# holds off sending anything to that block (a check would queue behind them and read as the block gone) — no check is
# out, nothing is allocating, and the block is not given up (warmth._confirm_worker; review round 4, U1).
HANDLES_UNREAD = "the block's open commands from before the sleep could not be looked up"


def check_out_still(c: CanaryResult | None) -> bool:
    """`c` says the check may still be out: it timed out, or whether it was answered is not known (`STREAM_UNKNOWN`)."""
    return c is not None and c.error in ("timeout", STREAM_UNKNOWN)


def _sdk_watchers() -> list[Any]:
    """The SDK's live result watchers (globus_compute_sdk 4.18: `executor._RESULT_WATCHERS`, by task group), or none
    when the SDK keeps them otherwise."""
    try:
        from globus_compute_sdk.sdk import executor as sdk_executor

        return list(getattr(sdk_executor, "_RESULT_WATCHERS", {}).values())
    except Exception:  # noqa: BLE001 - another SDK: nothing to read
        return []


def _release_watcher(rw: Any, settled: dict[str, None]) -> bool:
    """Stop a RETIRED Executor's result watcher once nothing of ours is pending on it: every future it still holds is
    done, or one whose verdict a look by task id read (`settled`, by task id). Those are taken off it under its own lock
    — only TRIED: the watcher holds it across a web call on each reconnect, and the event loop never waits on it (review
    round 2, #5) — and `_ResultWatcher.shutdown(wait=False)` ends it. Nothing is ever written into an SDK future here.
    Guarded on SDK 4.18's fields; True when it was stopped (or had ended), False to try again at a later look."""
    if not getattr(rw, "is_alive", lambda: False)():
        return True
    opened, lock = getattr(rw, "_open_futures", None), getattr(rw, "_new_futures_lock", None)
    if not isinstance(opened, dict) or lock is None:
        return False
    if any(not f.done() and tid not in settled for tid, f in list(opened.items())):
        return False   # a task of ours still running there: its result may still come on it
    if not lock.acquire(blocking=False):
        return False
    try:
        if any(not f.done() and tid not in settled for tid, f in list(opened.items())):
            return False
        opened.clear()
        if (empty := getattr(rw, "_open_futures_empty", None)) is not None:
            empty.set()
    finally:
        lock.release()
    try:
        rw.shutdown(wait=False)
    except Exception:  # noqa: BLE001 - it ends with the process, as before
        pass
    return True


# A worker that runs this proves the compute block is live (manager_online cannot). A result
# returning at all = liveness; the version line is parsed best-effort (`|| true` keeps a
# missing python/dill from failing the probe — the worker still answered).
_CANARY_SENTINEL = "HPCB_CANARY"
# How recent a canary answer that arrived while nobody was waiting must be to count as "a worker is live now".
_CANARY_FRESH_S = 30.0
# How long a pending canary is waited on before it is abandoned for a fresh one: an endpoint that restarts can drop
# a task it had accepted, and a canary that will never resolve must not wedge the shape. Long enough that a slow
# queue costs a handful of canaries, not one per probe.
_CANARY_MAX_WAIT_S = 300.0
# A free login-node shape's check waits this many times as long as its own last answer took (`GlobusRunner.check_wait`),
# never less than the base wait (config.CANARY_TIMEOUT_S) and never more than CANARY_TIMEOUT_MAX_S. Polaris, 2026-12-15
# (#367, #368): at a load of ~280 on 256 threads the login node's check took 7–8 s — its canary is cut at the base
# wait less one, and the answer still travels back — so it landed just after each call's 8 s wait, and the login shape
# read cold all day.
CHECK_WAIT_FACTOR = 1.5
# A check's answer is learnt only when, at its send, the login worker had shown it was there — any of this runner's
# tasks (a command or a check) answered — within its block's idle window (`GlobusRunner.idle_window_s`: the endpoint's
# `max_idletime`, set by warmth; this by default, the profile's default): a check with no such proof waited out a worker
# starting (a connect, an idle release, a restart), which is not the node's answer time (review round 1, J; round 2, R1:
# a gap between CHECKS had meant a human-paced session, or one whose commands kept the worker warm, never learnt — "cold
# all day" again). Nor is the first answer over a renewed result stream (its lag is not the node's).
IDLE_WINDOW_S = 600.0
_CANARY_PARSL = "HPCB_PARSL"
_CANARY_GCE = "HPCB_GCE"
_CANARY_JOB = "HPCB_JOB"
_CANARY_USER = "HPCB_USER"
_CANARY_REMAINING = "HPCB_REMAINING"
_CANARY_WORKERS = "HPCB_WORKERS"
# What the canary's scheduler and GPU reads (the job's squeue or qstat -f — one qstat serves the remaining walltime and
# the measure — and nvidia-smi) may take together. The canary's own walltime is the client's 8 s wait less one
# (config.CANARY_TIMEOUT_S), and its answer must still travel back; reads that hang are cut at this budget plus their
# KILL's second. The budget counts whole seconds (`date +%s`): a second that ticks between its start and a read's start
# takes one off, so a read is guaranteed at least CANARY_READS_S - 1 s. A read under that always fits; a slower one may
# be cut, and then that canary reports the remaining walltime as unknown and the next canary reads it again (nothing is
# cached from a cut read). Round 1 capped each read at 2 s, which turned a healthy 3 s qstat into "unknown" every time.
CANARY_READS_S = 4
_CANARY_CMD = (
    f"echo {_CANARY_SENTINEL}; "
    'python -c "import platform,dill,socket;'
    'print(platform.python_version(),dill.__version__,socket.gethostname())" '
    "2>/dev/null || true; "
    f"python -c \"import importlib.metadata as m;print('{_CANARY_PARSL}',m.version('parsl'))\" 2>/dev/null || true; "
    f"python -c \"import importlib.metadata as m;print('{_CANARY_GCE}',m.version('globus-compute-endpoint'))\" "
    "2>/dev/null || true; "
    # The local account the worker runs as: on a facility endpoint, the identity mapping's — a stop names it for
    # `squeue -u` (stopping._stop_mep, #178).
    f'echo "{_CANARY_USER} $(id -un 2>/dev/null)"; '
    # The scheduler job the worker runs in (Slurm's or PBS's job id; empty on a LocalProvider block): which BLOCK
    # answered. After an idle presumption, the block that answers next is dated by it: the old block keeps its age, a
    # new one starts its own (warmth._provision). The wrong-block guard compares the SAME expression with the confirmed
    # block's job before every command it wraps (session_shell). ShellFunction runs this with /bin/bash.
    f'echo "{_CANARY_JOB} {JOB_ID_EXPR}"; '
    # Its scheduler and GPU reads share CANARY_READS_S (session_shell.CAPPED_SH), so they end inside its walltime
    f"__hb_reads_until=$(( $(date +%s) + {CANARY_READS_S} )); "
    # The block's remaining walltime and worker count, from inside it (batch phase 1: the admission gate, the window)
    + REMAINING_SH + "; "
    f'echo "{_CANARY_REMAINING} ${{__hb_rem:-}}"; echo "{_CANARY_WORKERS} ${{PARSL_WORKER_COUNT:-}}"; '
    # ...and what the block is, from inside it (batch row sizing): its CPUs, memory, GPUs — last, its own variables
    + MEASURE_SH
)


def _parse_canary_tagged(stdout: str, tag: str) -> str | None:
    """A value from canary stdout's `<TAG> <value>` line — a version, or a job id (Slurm's and PBS's start with a
    digit) — or None, also when the value is empty."""
    for line in stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == tag and parts[1][:1].isdigit():
            return parts[1]
    return None


# A POSIX-portable login name (what `id -un` prints): letters, digits, '.', '_', '-', at most 64 — and never an option.
_USER_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9._-]{0,63}$")


def _parse_canary_user(stdout: str) -> str | None:
    """The worker's local account from canary stdout's `HPCB_USER <name>` line (the `HPCB_JOB` line's style), or None
    when it is absent, empty or not a plain login name."""
    for line in stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == _CANARY_USER and _USER_NAME.match(parts[1]):
            return parts[1]
    return None


def _parse_canary_parsl(stdout: str) -> str | None:
    """The worker's parsl version from canary stdout (the `HPCB_PARSL <version>` line), or None."""
    return _parse_canary_tagged(stdout, _CANARY_PARSL)


def _parse_canary(stdout: str) -> tuple[str | None, str | None, str | None]:
    """Pull (python, dill, host) out of canary stdout; all None when the version line is absent."""
    for line in stdout.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[0][:1].isdigit():  # the "3.11.7 0.3.9 <host>" line
            return parts[0], parts[1], parts[2]
    return None, None, None


# How much of each output stream a tool result hands the AGENT, in characters: its end, cut by `dispatch.for_agent`
# with a marker saying what was dropped (hpc-bridge's own consumers — the pilot probe, the allocation parsers — read
# the uncut text). Sized for what hosts put in front of the model (2026-10): Claude Code moves an MCP result over
# 50,000 chars to a file (its own Bash keeps ~30,000 inline) and Hermes spills one over 50,000; Codex middle-cuts
# past ~10,000 tokens by default and Pi past 20 KiB. One full stream plus the JSON around it (~17,500) fits all
# four; both streams full (~34,500) fit all but Pi, which marks its own cut and saves the rest.
MAX_OUTPUT_CHARS = 16_000
# The SDK's ShellFunction keeps only the LAST `snippet_lines` lines of each stream (default 1000) and says nothing, so
# `cat` of a longer file came back as its tail, passing for the whole file. The worker's whole result must also stay
# under Globus Compute's 10 MiB limit, measured AFTER serialization (~1.35x the text): over it the task fails and
# nothing comes back, exit code included. At 2,001 lines a result fails only once its lines average ~3,880 bytes on
# one stream, ~1,940 with both full (16,001 lines would fail at ~485 / ~243: JSONL, wide CSV, VCF, build logs).
# The cost: output averaging under 8 chars a line comes back as its last 2,001 lines, under 16,000 chars. Text that
# reaches the limit may be the SDK's cut, so it is marked ("at least"); the +1 keeps a `head -n 2000` unmarked.
SNIPPET_LINES = MAX_OUTPUT_CHARS // 8 + 1


# A task cut at its ceiling gets this long between TERM and KILL.
KILL_GRACE_S = 5
# The line a billed task's wrapper adds to stderr when its ceiling cut the command (dispatch says so, and drops it).
CEILING_CUT_MARKER = "HPCB_CEILING_CUT"


def _under_ceiling(command: str, ceiling_s: float) -> str:
    """`command` under coreutils `timeout` (a billed shape's task): at `ceiling_s` its process group is sent TERM, and
    KILL `KILL_GRACE_S` later if it is still there; it exits 124, or 137 when it ignored the TERM. The SDK's own
    walltime only stops WAITING — ShellFunction returns 124 and leaves the command running (review 2026-12, #8). The
    worker knows when it cut the command (124 or 137, at the ceiling: a command's own 124 comes sooner), so it says so
    on stderr (`CEILING_CUT_MARKER`). On a worker without `timeout` (macOS) it runs unbounded, as before. The command
    is passed whole as one argument, so its text is unchanged."""
    cap = max(1, math.ceil(ceiling_s))
    return (f"__hb_cmd={shlex.quote(command)}; if command -v timeout >/dev/null 2>&1; then __hb_t0=$(date +%s); "
            f"timeout -k {KILL_GRACE_S} {cap} /bin/bash -c \"$__hb_cmd\"; __hb_rc=$?; "
            f"if [ \"$__hb_rc\" -eq 124 ] || [ \"$__hb_rc\" -eq 137 ]; then "
            f"[ $(( $(date +%s) - __hb_t0 )) -ge {cap - 1} ] && echo \"{CEILING_CUT_MARKER} {cap}\" >&2; fi; "
            "exit \"$__hb_rc\"; else exec /bin/bash -c \"$__hb_cmd\"; fi")


# Linux takes at most 128 KiB in ONE argument of an exec (MAX_ARG_STRLEN: 32 pages of 4 KiB, its closing NUL included),
# and ShellFunction hands a task's whole script to `/bin/bash -c` as one argument: a longer script failed at exec,
# before any of it ran, and came back as a bare failure (#354: a campaign chunk of a few rows of an 8 KB command, a
# submit_job command over ~50K characters, a run_batch row near MAX_COMMAND, a long run_shell). A script that long goes
# as a FILE instead (`run_file`); every script under it goes as before.
ARG_MAX_BYTES = 128 * 1024
# Where the file route's line names the file: `run_file` puts the file's path there on the worker.
FILE_MARK = "@@FILE@@"


def run_file(script: str, command: str, walltime: float, snippet_lines: int) -> object:
    """On the worker, a script too long for one argument (`GlobusRunner.submit`): `script` written to a file of its own
    — a fresh name in the worker's temporary directory (mkstemp, readable by this user alone; /tmp where that
    directory's path would need quoting) — then `command`, with that file's path for FILE_MARK, run as ShellFunction
    runs any task's script: the same walltime, output and result. `command` sources the file, and bash reads a sourced
    file whole before it runs it, so the file's first command removes it: once the command starts, no path is left on
    disk, whatever ends the worker after (a block's end, a lost worker, a stop). Self-contained — its imports in its
    body — because it goes as its SOURCE (`submit_function`)."""
    import os
    import re
    import tempfile

    from globus_compute_sdk import ShellFunction

    tmp = tempfile.gettempdir()
    fd, path = tempfile.mkstemp(prefix="hpcb-", suffix=".sh",
                                dir=tmp if re.fullmatch(r"[A-Za-z0-9_./-]+", tmp) else "/tmp")  # noqa: S108
    mine = os.fstat(fd)
    try:
        with os.fdopen(fd, "wb") as f:   # the bytes `bash -c` would have been handed, after the removal (one line)
            f.write(os.fsencode(f"rm -f -- {path}; {script}"))
        return ShellFunction("{script}", walltime=walltime, snippet_lines=snippet_lines)(
            script=command.replace("@@FILE@@", path))
    finally:   # the command never reached its first line (bash never started): removed here, while it is still ours
        try:
            if os.path.samestat(os.lstat(path), mine):
                os.unlink(path)
        except OSError:
            pass


def _error_message(exc: BaseException) -> str:
    """An exception's own text, whole: a Globus API error's `.message`, else str(exc)."""
    msg = getattr(exc, "message", None)
    return msg if isinstance(msg, str) and msg.strip() else str(exc)


def dispatch_error_text(exc: BaseException, limit: int = 600) -> str:
    """The diagnosis a caller can act on. A Globus API error's repr opens with the method, the full
    submit URL, the scheme and the status — ~190 chars before the message starts — so a short slice
    of `str(exc)` lost the part that matters (found while wiring the no-account failure: the 422
    'Identity failed to map to a local user name … Globus username: alice@example.edu' begins past
    char 190). Prefer the API error's `.message`; fall back to str(exc). Cut to `limit`: a refused submission's
    answer is read from the whole text before this (`submit_answer`, `_failed_canary`)."""
    text = _error_message(exc)
    code = getattr(exc, "code", None)
    head = f"{type(exc).__name__}" + (f"[{code}]" if isinstance(code, str) and code else "")
    return f"{head}: {' '.join(text.split())}"[:limit]


# The submit command's answer in a block submission parsl could not read a job id from is what parsl's SubmitException
# carries, the same on Slurm and PBS Pro (parsl/providers/errors.py, 2026.01–2026.10): `Cannot launch job <name>:
# <message>; recode=<rc>, stdout=<out>, stderr=<err>` — Slurm's message is "Could not read job ID from submit command
# standard output", PBS Pro's "Submit command 'qsub …' failed" (recode=None). A task gets it as parsl's block error,
# "Failed to start block <n>: <that>" under "Error <n>:", once per failed block, inside the endpoint's traceback: each
# attempt between a rule of 68 '+' and one of 68 '-' (a retry history adds "Traceback from attempt: <n>"), the SDK's
# help text after the last. The streams are the submit command's own, whole: sbatch's or qsub's lines, often two
# ("sbatch: error: AssocMaxSubmitJobLimit" / "sbatch: error: Batch job submission failed: Job violates accounting/QOS
# policy (…)"). Where they end is read from that structure, never from what they say: a site's submit filter may print
# blank lines, rules or an "Error 1: …" of its own. The next block's error ("Error <n>:" alone on its line: parsl's
# `_get_error`) ends them too — a non-submit one (a MISSING job) is not the scheduler's reply.
_SUBMIT_STREAMS = re.compile(r"; recode=([^,\n]*), stdout=")
_NEXT_ERROR = re.compile(r"(?m)^[ \t]*Error \d+:[ \t]*$")
_NEXT_ATTEMPT = re.compile(r"(?:^|\s)Traceback from attempt")
_RULE = re.compile(r"(?:^|\s)-{68}(?=\s|$)")  # the endpoint's closing rule (on text already joined, too)
# A scheduler's receipt for an accepted job: Slurm's "Submitted batch job N" (a bare id with --parsable), a PBS job id.
_RECEIPT = re.compile(r"Submitted batch job \d+|^\s*\d+(?:;\S+)?\s*$|^\s*\d+(?:\[\d*\])?\.[\w.-]+\s*$", re.M)
# How much of the scheduler's reply a notice quotes. Real refusals are one to three lines: the live two-line sbatch
# refusal above is 165 chars, a Slurm or PBS line runs 40–130 (a site's job_submit plugin or a PBS hook adds a sentence
# or two), so 400 keeps them whole; of a longer text — a site's banner before its reason — the END is kept (sbatch's
# decisive "Batch job submission failed: …" comes last), marked, which also bounds the facility text one notice carries.
# (The cut it replaced, 220 chars of parsl's wrapper, ended at "stderr=sbatch".)
SCHEDULER_WORDS_MAX = 400


def cut_tail(text: str, limit: int) -> str:
    """`text`, or as much of its end as fits in `limit` chars behind a leading "…", from a word's start (unless one word
    is all there is)."""
    if len(text) <= limit:
        return text
    if limit < 2:
        return "…"[:max(limit, 0)]
    tail = text[-(limit - 1):]
    if not text[-limit].isspace() and " " in tail:  # the cut fell inside a word: start at the next one
        tail = tail.split(" ", 1)[1]
    return "…" + tail.lstrip()


def submit_answer(text: str | None, *, framed: bool = True) -> SubmitAnswer | None:
    """The submit command's answer in a block submission parsl could not read a job id from (`; recode=…, stdout=…,
    stderr=…`; the last one, the newest block's, when several blocks failed), its streams whitespace-normalised; the
    words quoted are its stderr, else its stdout, at most `SCHEDULER_WORDS_MAX` chars (their end). They end at the next
    block's error; and `framed` — the text is a task's failure — at the endpoint's LAST closing rule (a rule in stderr
    comes before it) or the next attempt; else (a user endpoint log's error, `scheduler_ops._refused_answer`) at its
    end. None when the text carries no such answer (another failure, or a text cut before its stderr)."""
    t = str(text or "")
    found = list(_SUBMIT_STREAMS.finditer(t))
    if not found:
        return None
    rest = t[found[-1].end():]
    if m := _NEXT_ERROR.search(rest):
        rest = rest[:m.start()]
    if framed:
        if m := _NEXT_ATTEMPT.search(rest):
            rest = rest[:m.start()]
        if rules := list(_RULE.finditer(rest)):
            rest = rest[:rules[-1].start()]
    out, sep, err = rest.rpartition(", stderr=")
    if not sep:
        return None
    recode = found[-1].group(1).strip()
    words = " ".join(err.split()) or " ".join(out.split())
    printed = bool(words)
    receipt = bool(_RECEIPT.search(out) or _RECEIPT.search(err))
    if not words or recode == "0" or receipt or _killed(recode):
        return SubmitAnswer(recode, printed, None, receipt)
    return SubmitAnswer(recode, printed, cut_tail(words, SCHEDULER_WORDS_MAX))


# A submit command's exit as parsl prints Python's returncode for one a signal killed: negative ("-9", "-15").
_SIGNALLED = re.compile(r"-[0-9]+")


def _killed(recode: str) -> bool:
    """A submit command's exit (`recode`, as parsl printed it) that is a signal's: it may have reached the scheduler
    before it died, so its job may exist (SubmitAnswer.may_have_queued)."""
    return _SIGNALLED.fullmatch(recode) is not None


# parsl's block error, "Failed to start block <n>: <exception>": written for ANY exception in its provider's submit — a
# refused sbatch or qsub (the SubmitException `submit_answer` reads), but also a submit script it could not write to a
# full home, or a submit command that timed out (code review 2026-12, #24).
BLOCK_START_FAILED = re.compile(r"failed to start block \d+:\s*", re.IGNORECASE)


def block_error(text: str | None) -> str | None:
    """The exception parsl's newest block error names ("Failed to start block <n>: …"), whitespace-normalised, up to
    the next block's error, the next attempt or the endpoint's closing rule; None when the text has no block error.
    Read from a task failure's WHOLE text (`_failed_canary`), as `submit_answer` is: the cut diagnosis can end inside
    a long submit script path, before the cause."""
    t = str(text or "")
    found = list(BLOCK_START_FAILED.finditer(t))
    if not found:
        return None
    rest = t[found[-1].end():]
    for end in (_NEXT_ERROR, _NEXT_ATTEMPT, _RULE):
        if m := end.search(rest):
            rest = rest[:m.start()]
    return " ".join(rest.split()) or None


# parsl's execute_wait gives up on a submit command after its timeout (subprocess.TimeoutExpired: "Command 'sbatch …'
# timed out after 30 seconds") and does not kill it: the scheduler may still take the job.
_SUBMIT_TIMED_OUT = " timed out after "


def submit_timed_out(cause: str | None) -> bool:
    """A block error (`cause`: the exception parsl's block error names) that is its submit command timing out."""
    return _SUBMIT_TIMED_OUT in (cause or "")


def may_have_queued(c: CanaryResult) -> bool:
    """A failed check whose block submission the scheduler may have taken (#212): the submit command exited 0 or printed
    a job receipt (`SubmitAnswer.may_have_queued`), or, with no answer of it, timed out (`submit_timed_out`, on parsl's
    block error read from the failure's whole text, else from the cut diagnosis). Never voided as a refusal is
    (warmth._job_may_exist)."""
    if c.submit is not None:
        return c.submit.may_have_queued
    return submit_timed_out(c.block_error or block_error(c.error))


def queued_cause(c: CanaryResult) -> str:
    """Why a held check's job may exist (`may_have_queued`), in a few words with no facility text: what the durable
    record keeps for a later server, and what a stop or a reconnect names the held block by."""
    if c.submit is None:
        return "its submit command timed out"
    if c.submit.killed:
        return "its submit command was killed by a signal"
    return "its submit command exited 0" if c.submit.recode == "0" else "its submit command printed a job receipt"


# --- what a failed check's text says went wrong (CanaryResult.error): each tool picks its words by these -----------

# A user endpoint that could not even start: its Python could not import what it needs. The manager's answer to a check
# (delivered by the web service as the task's failure), live on a manager reused over the web whose venv had been
# deleted (returning-user cell c09, 2026-10-30): "Unable to start user endpoint process for <user> [exit code: 73;
# (ModuleNotFoundError) No module named 'jinja2']".
_IMPORT_FAILURE = re.compile(r"No module named '[^']+'|cannot import name '[^']+'(?: from '[^']+')?"
                             r"|(?:ImportError|ModuleNotFoundError): [^\]\n]{1,200}")


def broken_endpoint_env(error: str | None) -> str | None:
    """The import failure that kept a check's user endpoint from starting (`_IMPORT_FAILURE`), else None: the endpoint's
    environment — the venv its manager runs from — is broken. Not the config, the partition or the scheduler: no block
    was ever submitted (the probe's "likely REJECTED" only guesses from the empty queue)."""
    m = _IMPORT_FAILURE.search(error or "")
    return m.group(0).strip() if m else None


def _transient_dispatch_failure(error: str | None) -> bool:
    """The web service's 409 RESOURCE_CONFLICT ('Endpoint … is already in use: possibly due to concurrent
    requests -- please try again'): seen live when a submit followed another within ~2 s."""
    e = (error or "").lower()
    return "resource_conflict" in e or ("already in use" in e and ("endpoint" in e or "concurrent requests" in e))

# The MEP manager's failure notices when it cannot start a user endpoint for the caller's identity
# (globus_compute_endpoint/endpoint/endpoint_manager.py; delivered by the web service as the task's
# failure reason, so our canary future raises with this text). None of them is a queue wait, and
# nothing on our side changes them: the facility must grant an account / add the identity mapping.
_NO_ACCOUNT_MARKERS = (
    "failed to map to a local user",          # identity mapping found no local user
    "local user does not exist",              # mapped, but the account isn't on the machine
    "untrusted identity",                     # single-user endpoint: not the owner's identity
)

# The scheduler REFUSED the block's submission: parsl's provider could not read a job id from the submit
# command (sbatch/qsub exited non-zero — a bad account, partition or QOS, a missing resource request: parsl's
# SubmitException, "Cannot launch job …"), or the scheduler said so in words. Not a queue wait, not an identity problem:
# the config is wrong for this facility. Seen live on the fake MEP (accounting enforced; account = a login name,
# 2026-09-09): the client kept saying "allocating nodes…" for five polls with this text buried in the notice's suffix.
_SCHEDULER_REFUSED_MARKERS = (
    "could not read job id from submit command",
    "cannot launch job",
    "batch job submission failed",
    "invalid account",
    "invalid qos",
    "invalid partition",
    "requested node configuration is not available",
)


def _submit_rejected(error: str | None) -> bool:
    """The block's submission failed (a terminal verdict for the check): parsl's block error (runner.BLOCK_START_FAILED:
    whatever failed, every task of that user endpoint failed with it), or the scheduler's refusal in words. Whether the
    scheduler refused these terms is `_scheduler_refused`."""
    e = (error or "").lower()
    return bool(BLOCK_START_FAILED.search(e)) or any(m in e for m in _SCHEDULER_REFUSED_MARKERS)


# A submit command's exit that is no refusal of these terms: 0 (the scheduler took the job, and parsl read no id from
# what it printed: it may be queued), 126 and 127 (the shell could not run the submit command at all)
_NOT_A_REFUSAL_RC = ("0", "126", "127")


def _scheduler_refused(error: str | None, submit: SubmitAnswer | None) -> bool:
    """A failed block submission that is the scheduler's answer to these terms: the submit command's answer with an exit
    of its own (`submit`, parsl's SubmitException — any code but `_NOT_A_REFUSAL_RC`; PBS Pro's is "None") and no job
    receipt printed, or, with no answer read, the scheduler's words. Anything else — a full home, a submit command
    that timed out, that could not run, that took the job (exit 0, or a receipt: #212) or that a signal killed (it may
    have taken it: `SubmitAnswer.may_have_queued`) — is never called REJECTED (code review 2026-12, #24; review round
    2)."""
    if submit is not None:
        return submit.recode not in _NOT_A_REFUSAL_RC and not submit.may_have_queued
    e = (error or "").lower()
    return any(m in e for m in _SCHEDULER_REFUSED_MARKERS)


def _no_account_failure(error: str | None) -> bool:
    e = (error or "").lower()
    return any(m in e for m in _NO_ACCOUNT_MARKERS)

_GLOBUS_USERNAME_RE = re.compile(r"Globus username:\s*([^\s'\"),]+)")

def _identity_from_error(error: str | None) -> str | None:
    """The web service echoes the submitter in the 422 ('Globus username: alice@example.edu')."""
    m = _GLOBUS_USERNAME_RE.search(error or "")
    return m.group(1) if m else None


async def wait_result(fut: Any, timeout: float) -> Any:
    """`fut`'s result — the SDK's future, a concurrent.futures.Future it resolves from its own thread — waited for up to
    `timeout` seconds on the event loop (`asyncio.wrap_future`): no thread is held while it waits. A wait in a thread
    (`to_thread(fut.result, …)`) kept that thread busy for its whole timeout after its caller was cancelled, and enough
    of them starved every other `to_thread` in the server (code review 2026-12). Never cancels `fut`: a task still
    running past the wait runs on (a poll handle). Raises what `fut.result()` raises: TimeoutError while it is still
    pending, concurrent.futures.CancelledError when the SDK cancelled it, the task's own failure."""
    if not fut.done():
        await asyncio.wait([_waiter(fut)], timeout=timeout)   # unlike wait_for, it never cancels what it waits on
    return fut.result(timeout=0)


def _waiter(fut: Any) -> asyncio.Future[Any]:
    """The ONE asyncio future that mirrors `fut` on this event loop, made at its first wait and kept on it: each wrap
    adds a callback chain to the SDK future, released only when it resolves, so a new one per poll piled up on a
    day-long task (review round 2). Its outcome is read whenever it lands, so one that comes after every wait gave up
    is never logged as unread."""
    loop = asyncio.get_running_loop()
    w = getattr(fut, "_hpcb_waiter", None)
    if w is None or w.get_loop() is not loop:
        w = asyncio.wrap_future(fut)
        w.add_done_callback(lambda w: w.cancelled() or w.exception())
        try:
            fut._hpcb_waiter = w
        except AttributeError:   # a future that takes no attribute: a waiter per wait, as before
            pass
    return w


def _answered(fut) -> bool:
    """A canary future a worker answered: done with a result (a failure or a cancel may be the client's alone)."""
    return bool(fut.done() and not fut.cancelled() and fut.exception() is None)


def never_sent(fut) -> bool:
    """A future whose task the web service certainly never took: it ended with no `task_id` because a close cancelled
    it before the submit, or the service REFUSED the submission (an HTTP 4xx: auth, a bad request). A submit that
    failed any other way (a timeout, a 5xx, a malformed answer, "only partially initiated") may have been taken — the
    caller treats that as unknown for a while (warmth._check_states)."""
    if not fut.done() or getattr(fut, "task_id", None) is not None:
        return False
    if fut.cancelled():
        return True
    status = getattr(fut.exception(), "http_status", None)
    return isinstance(status, int) and 400 <= status < 500


def _may_be_queued(fut) -> bool:
    """A canary future that may still be a task queued on the endpoint: no worker answered it, and the web service
    may have taken it (`never_sent` says when it certainly did not)."""
    return not _answered(fut) and not never_sent(fut)


def _task_client(executor) -> Any:
    """The SDK Client behind an Executor (`get_task`, `get_batch_result`), or None."""
    return getattr(executor, "client", None) if executor is not None else None


def _failed_canary(exc: BaseException) -> CanaryResult:
    """A canary that failed with `exc`: its diagnosis, what the scheduler said if it refused a block submission and
    what parsl's block error names (both read from the whole text, before the diagnosis is cut), and whether it was the
    stored Globus login that failed."""
    whole = _error_message(exc)
    return CanaryResult(ok=False, error=dispatch_error_text(exc), submit=submit_answer(whole),
                        block_error=block_error(whole), login_expired=login_expired(exc))


def _canary_result(res: object, answered_at: float) -> CanaryResult:
    """A worker's canary answer, parsed."""
    stdout = getattr(res, "stdout", "") or ""
    py, dill_v, host = _parse_canary(stdout)
    return CanaryResult(ok=True, worker_python=py, worker_dill=dill_v, worker_host=host,
                        worker_parsl=_parse_canary_parsl(stdout),
                        worker_gce=_parse_canary_tagged(stdout, _CANARY_GCE),
                        worker_job=_parse_canary_tagged(stdout, _CANARY_JOB),
                        worker_user=_parse_canary_user(stdout), answered_at=answered_at,
                        worker_remaining_s=_float_or_none(_parse_canary_tagged(stdout, _CANARY_REMAINING)),
                        worker_count=_int_or_none(_parse_canary_tagged(stdout, _CANARY_WORKERS)),
                        block_measure=parse_measure(stdout))


def answered_job(res: object) -> str | None:
    """The scheduler job the worker that answered a canary runs in, or None when its answer does not say."""
    return _parse_canary_tagged(getattr(res, "stdout", "") or "", _CANARY_JOB)


def _float_or_none(v: str | None) -> float | None:
    try:
        return float(v) if v is not None else None
    except ValueError:
        return None


def _int_or_none(v: str | None) -> int | None:
    try:
        return int(v) if v is not None else None
    except ValueError:
        return None


def function_source(fn: Any) -> str:
    """`fn` as it is sent (`GlobusRunner.submit_function`): its source, after that of each function it calls that is
    not its own — the ones it names itself, `fn.sent_with` (counterpart.write_secret). The endpoint execs the whole in
    one namespace, then calls `fn`."""
    import inspect
    import textwrap

    return "\n\n".join(textwrap.dedent(inspect.getsource(f)) for f in (*getattr(fn, "sent_with", ()), fn))


class GlobusRunner:
    """Dispatches shell commands to a Globus Compute endpoint via a long-lived Executor.

    The executor is created lazily and reused across calls so the AMQP result
    subscription outlives individual dispatches. `executor_factory` is injectable
    for tests; the default builds a real `globus_compute_sdk.Executor`.
    """

    def __init__(
        self,
        endpoint_id: str,
        executor_factory=None,
        timeout: float = 120.0,
        walltime: float | None = None,
        user_endpoint_config: dict | None = None,
    ) -> None:
        self.endpoint_id = endpoint_id
        self.timeout = timeout
        # Server-side per-task ceiling, counted from the task's start: on a billed shape `timeout` on the worker kills
        # the command there (`_under_ceiling`; it protects spend); on the free login shape the worker only stops
        # waiting, and the command runs on to its end (a long pip install is never killed halfway). DECOUPLED from
        # the client sync-wait `timeout` — a task that outlives `timeout` is NOT killed; the caller gets a poll handle
        # and the task runs on until `walltime`. The default (when unset) keeps the old timeout-linked value.
        self.walltime = walltime if walltime is not None else max(timeout - 10.0, 5.0)
        self.user_endpoint_config = user_endpoint_config
        self.kills_at_ceiling = shapes.killed_at_ceiling(user_endpoint_config or {})
        self._ex = None
        self._factory = executor_factory or self._default_factory
        # The ONE canary task still in flight (and when it resolved). Each canary is a real task; one submitted
        # per probe while a block cold-starts piled up dozens (24 in one 15-minute wait, Delta 2026-10-06), and a
        # facility multi-user endpoint keeps relaunching billed blocks for as long as ANY task is queued — for up
        # to its hard idle limit (48 h there), with no cancel channel from the client. So a pending canary is
        # waited on again, never resubmitted.
        self._canary_fut = None
        self._canary_done_at: float | None = None
        self._canary_submitted_at: float | None = None
        # When the current check was handed to the Executor (monotonic): what its answer's time is counted from.
        self._canary_sent_mono: float | None = None
        # A free login-node shape learns how long to wait for its check from its own answers (`check_wait`); a billed
        # shape keeps the fixed wait — a longer one there would only delay finding a block gone, so it is left alone.
        # `_wait_learnt`: CHECK_WAIT_FACTOR × the answers' time, eased (`_learn_from`); None until one answered.
        self.learns_wait = not shapes.billable(user_endpoint_config or {})
        self._wait_learnt: float | None = None
        # The learning state (`_learn_from`, `_missed`, `check_wait`, `_proof`), written from the SDK's result thread
        # and from the event loop: one lock (review round 2, R1).
        self._learn_lock = threading.Lock()
        self.idle_window_s = IDLE_WINDOW_S          # the block's idle window: warmth sets the endpoint's
        self._last_proof: float | None = None       # when one of this runner's tasks last answered (monotonic)
        self._proof_at_send: float | None = None    # …as it stood when the current check was sent
        self._skip_gen: int | None = None           # an Executor generation whose first answer is not learnt
        # Every canary this runner SENT that may still be queued, with when (wall clock), and the SDK Client that
        # looks a task up (`sent_checks`): a stop answers `down` only once each has resolved, since a check still
        # queued can make the endpoint start a block for it.
        self._sent: list[tuple[Any, float]] = []
        # The block request each of those was sent for (the `hpcb_block` of this runner's config AT ITS SEND, by future
        # id): a stop matches a check to its own compute user endpoint by it (stopping._settle_by_evidence). Read at the
        # send, never later — the shape's config can be the same dict and gets a new request's number after it.
        self._sent_blocks: dict[int, Any] = {}
        # When this process first SAW each one's task id (wall clock and monotonic, by future id): the service took the
        # task before that — an upper bound on when it did. `Executor.submit` only queues a task; the SDK sends it later
        # (batched, rate-limited, retried), so the submit's time says nothing of when the service had it.
        self._taken: dict[int, tuple[float, float]] = {}
        self._client: Any = None
        # Called right after a canary is submitted, before its wait (warmth._confirm_worker records it on disk).
        self.on_sent: Any = None
        # The function id each function task's source was registered as (`submit_function`): the SDK's Executor
        # refuses the same source twice, and the id is the service's, good on any Executor of this runner's.
        self._source_ids: dict[str, str] = {}
        # The ONE shell function per walltime (`_shell`): the commands' and the canary's.
        self._shell_fns: dict[float, Any] = {}
        # When each of this runner's tasks was last looked up at the web service by task id (`look_up`, by future id).
        self._looked: dict[int, float] = {}
        # The Executor is to be replaced at the next send (`renew`): its result stream lost a result, broke, or the host
        # slept. Done when nothing of the old one is still waiting to be sent.
        self._renew_due = False
        # How many times this runner's Executor was renewed, and what the last renewal was for (the answers say it).
        self.renewals = 0
        self.renewed_for: str | None = None
        # What looks by task id found for the current check (`_took_look`), by future id, until it is read: its result
        # (`_rest_ok`) or its failure (`_rest_failed`). Kept here, never written into the SDK's future (review round 3:
        # the SDK's own watcher may complete that future at the same moment). And every task whose verdict a look read
        # (`_settled`, by task id): a retired watcher still holding only those is stopped (`_release_watcher`).
        self._rest_ok: dict[int, Any] = {}
        self._rest_failed: dict[int, Look] = {}
        self._settled: dict[str, None] = {}   # (insertion-ordered: the oldest go first past _SETTLED_MAX)
        # Which Executor of this runner a task went out on: each swap starts a new generation (`_mine`), and only a
        # result the CURRENT one lost renews it (review round 1, P5: a look of a retired Executor's task replaced a
        # healthy one). The Executors a renewal let go, until their result watchers are stopped (`_stop_retired`), and
        # the function ids the last one had registered for this runner's shell functions (`_carried`: the new one
        # takes them with no web call, review round 1, P4). `_ex_lock`: creating or swapping the Executor, which a
        # thread may do too (`prepare_function`, off the loop).
        self._generation = 0
        self._retired: list[tuple[Any, float]] = []   # (Executor, when it was let go: monotonic)
        self._canary_sent_wall: float | None = None   # the current check's send, on this machine's wall clock
        self._carried: dict[Any, str] = {}
        self._ex_lock = threading.Lock()

    def _default_factory(self):
        from globus_compute_sdk import Executor

        from .login import require_stored_login

        require_stored_login()   # the Executor builds a Client: with no login stored, the SDK's own login on stdin
        ex = Executor(
            endpoint_id=self.endpoint_id,
            user_endpoint_config=self.user_endpoint_config,
        )
        # Its task group is the SERVICE's, minted at its first submit (a client-made id 404s and shuts the Executor
        # down: spike S8) — never one an earlier Executor of this process adopted: the SDK's setter writes that into
        # the class-wide default (`Executor._default_task_group_id`), and SDK 4.18's result watcher acks every message
        # on its group's queue, so two Executors on one group swallow each other's results (S1). Set past the setter,
        # which would write the class default again.
        ex._task_group_id = None
        return ex

    @property
    def task_group_id(self) -> Any:
        """The service-minted task group of this runner's Executor (None before its first submit)."""
        return getattr(self._ex, "task_group_id", None) if self._ex is not None else None

    def executor(self, *, swap: bool = True):
        """This runner's SDK Executor, built at its first use — and, when a renewal is due and nothing of the current
        one is still waiting to be sent, a new one (`renew`). `swap=False`: never swap here (a caller off the event
        loop, `prepare_function`: a swap there could cancel a task the loop just queued — review round 1, #7)."""
        with self._ex_lock:
            if swap and self._renew_due and self._ex is not None and _nothing_unsent(self._ex):
                self._swap_executor()
            if self._ex is not None:
                return self._ex
        # built OUTSIDE the lock: an Executor builds a Client, whose version check is a web call, and the loop takes
        # this lock in `renew` and after each look — a thread building one (`prepare_function`) held the loop for the
        # whole call (review round 2, S4). Installed under it; a duplicate another caller built first is let go.
        built = self._factory()
        with self._ex_lock:
            if self._ex is None:
                self._ex = built
                self._take_registrations(built)
                return built
            winner = self._ex
        try:
            built.shutdown(wait=False, cancel_futures=True)
        except Exception:  # noqa: BLE001 - an Executor never used: let go
            pass
        return winner

    def _mine(self, fut: Any) -> bool:
        """`fut` went out on this runner's CURRENT Executor (its generation): a result its stream lost is news about the
        stream now in use."""
        return getattr(fut, "_hpcb_gen", None) == (id(self), self._generation) and self._ex is not None

    def _tag(self, fut: Any) -> Any:
        """Mark `fut` with the generation of the Executor it went out on (`_mine`), and count its answer — a command's
        or a check's — as the worker's proof of life (`_proof`)."""
        try:
            fut._hpcb_gen = (id(self), self._generation)   # this runner's, this Executor's
        except AttributeError:   # a future that takes no attribute: never read as this Executor's
            pass
        add = getattr(fut, "add_done_callback", None)
        if callable(add):
            add(self._proof)
        return fut

    def _proof(self, fut: Any) -> None:
        """(On the SDK's thread.) A task of this runner answered: the worker was there then (`_learn_from`)."""
        if fut.cancelled() or fut.exception() is not None:
            return
        with self._learn_lock:
            self._last_proof = time.monotonic()

    def renew(self, why: str, fut: Any = None) -> None:
        """Give this runner a NEW Executor — a new task group and a new result stream (its own AMQP connection) — for
        everything sent from now on, keeping the runner itself: its checks still out, its SDK Client (`task_client`, the
        lookups), the functions it registered (carried to the new one with no web call). Called when the result stream
        lost a result the service had (`look_up`), broke on the client's side (`stream_broke`), or the host slept
        (warmth.note_wake). With `fut`, only when `fut` went out on the CURRENT Executor (`_mine`): a retired one's
        lost result says nothing of the stream now in use. The old Executor is shut down without waiting and cancels
        only what it never sent; its tasks already sent stay with its result watcher, which is stopped once nothing of
        ours is pending on it (`_stop_retired`), and anything they return that the old stream does not bring is looked
        up by task id. A task the old Executor has not sent yet is never cancelled for this: the swap then waits for the
        next send after it went (`executor`). Never re-sends anything. A false alarm costs one new Executor."""
        if fut is not None and not self._mine(fut):
            return
        self.renewed_for = why
        self._looked.clear()   # everything still out is looked up at once: the old stream may have lost its answer
        with self._ex_lock:
            if self._ex is None:
                self._renew_due = False
                with self._learn_lock:   # nothing to renew, but a proof of life carried in from before is void too
                    self._last_proof = None   # (review round 2 of #391, P2: it had survived a host sleep)
                return
            self._renew_due = True
            if _nothing_unsent(self._ex):
                self._swap_executor()

    def _swap_executor(self) -> None:
        """(Under `_ex_lock`.) Let the current Executor go: the next use builds a new one."""
        old: Any = self._ex
        self._ex, self._renew_due = None, False
        self._generation += 1
        with self._learn_lock:   # the first answer over the NEW stream may carry its start's lag: not learnt (r2, R1)
            self._skip_gen = self._generation
        self._client = _task_client(old) or self._client   # its lookups keep working after the swap
        self.renewals += 1
        registry = getattr(old, "_function_registry", None)
        mine = list(self._shell_fns.values())
        self._carried = ({fn: fid for fn, fid in registry.items() if any(fn is m for m in mine)}
                         if isinstance(registry, dict) else {})
        try:
            old.shutdown(wait=False, cancel_futures=True)   # only unsent tasks are cancelled: there are none
        except Exception:  # noqa: BLE001 - a broken Executor that cannot even shut down is still let go
            pass
        self._retired.append((old, time.monotonic()))
        self._stop_retired()

    def _take_registrations(self, ex: Any) -> None:
        """(Under `_ex_lock`.) A new Executor takes the function ids its predecessor registered for this runner's shell
        functions (SDK 4.18 `Executor.register_function(fn, function_id=…)`: no web call). Without them its first send
        made a synchronous POST /v3/functions on the event loop right after a wake, a transient failure there shut the
        new Executor down, and each renewal left another function in the user's account (review round 1, P4)."""
        carried, self._carried = self._carried, {}
        register = getattr(ex, "register_function", None)
        if not callable(register):
            return
        for fn, fid in carried.items():
            try:
                register(fn, function_id=fid)
            except Exception:  # noqa: BLE001 - not carried: its first send registers it, as before
                pass

    def _stop_retired(self) -> None:
        """Stop the result watcher of each Executor a renewal let go once nothing of ours is pending on it: SDK 4.18's
        watcher never stops itself when idle and `Executor.shutdown` does not stop it, so each renewal left a thread and
        an AMQP connection until the server exited (review round 1, P5). `_release_watcher` stops one whose futures are
        all done or settled by a look — guarded on SDK 4.18's fields: an SDK that keeps them otherwise is left alone.
        One still holding a task of ours (a command still running, its result still to come) is kept, and stopped at a
        later look."""
        keep = []
        watchers = {str(getattr(rw, "task_group_id", "")): rw for rw in _sdk_watchers()}
        now = time.monotonic()
        for ex, let_go in self._retired:
            tg = getattr(ex, "task_group_id", None)
            if not tg:
                # no task group yet: its first send may still be under way (the service mints the group then, and
                # the watcher comes after) — kept for a while, so that watcher is stopped too (review round 2)
                if now - let_go < _RETIRED_UNSENT_S:
                    keep.append((ex, let_go))
                continue
            rw = watchers.get(str(tg))
            if rw is not None and not _release_watcher(rw, self._settled):
                keep.append((ex, let_go))
        self._retired = keep

    async def look_up(self, fut: Any, *, force: bool = False) -> Look | None:
        """One of this runner's tasks at the web service, by its task id — what the service has for it when the
        Executor's result stream has not brought it: "success" (its result), "failed" (the service's exception text) or
        "pending" — a READ: the verdict is the caller's to keep (the check's in `_took_look`, a poll handle's in
        warmth._settle_handle), never written into the SDK's own future, which its watcher may be completing at the
        same moment (review round 3). None when not looked up: no task id yet, a future already answered, a look of it
        within `LOOK_EVERY_S` (unless `force`), no Client, or a service that could not be read (within
        `_LOOK_TIMEOUT_S`). A result the service had for longer than `STREAM_GRACE_S` was lost by the stream: the runner
        renews its Executor (`renew`) — only for a task of the CURRENT one (`_mine`). Only reads; never sends or cancels
        anything."""
        tid = getattr(fut, "task_id", None)
        if fut is None or not isinstance(tid, str) or not tid or (fut.done() and not stream_broke(fut)):
            return None
        now = time.monotonic()
        last = self._looked.get(id(fut))
        if not force and last is not None and now - last < LOOK_EVERY_S:
            return None
        client = self.task_client()
        if client is None:
            return None
        self._looked = {k: v for k, v in self._looked.items() if now - v < 3600.0}
        self._looked[id(fut)] = now
        try:
            look = await asyncio.wait_for(asyncio.to_thread(_look_one, client, tid), _LOOK_TIMEOUT_S)
        except Exception:  # noqa: BLE001 - the service unreachable (or slow): nothing learnt, try again later
            return None
        if look is None or look.state == "pending":
            return look
        missed = None if look.completed_at is None else time.time() - look.completed_at
        self._settled[tid] = None   # its verdict is read: nothing of it is pending on any watcher of ours
        while len(self._settled) > _SETTLED_MAX:
            del self._settled[next(iter(self._settled))]
        if missed is None or missed >= STREAM_GRACE_S or stream_broke(fut):
            self.renew("a result the service had was not delivered by the result stream", fut)
        with self._ex_lock:
            self._stop_retired()
        return look

    def submit(self, command: str):
        """Submit a shell command as a task and return its future WITHOUT waiting. The task runs on
        the worker up to `walltime` regardless of when the caller stops waiting; the long-lived
        Executor's result subscription resolves the future whenever it finishes, so a later poll can
        retrieve it. This is what lets a long task outlive the client sync-wait as a poll handle."""
        wait = self.walltime + KILL_GRACE_S + 2 if self.kills_at_ceiling else self.walltime
        script = _under_ceiling(command, self.walltime) if self.kills_at_ceiling else command
        if len(script.encode("utf-8", "surrogatepass")) < ARG_MAX_BYTES:
            return self._tag(self.executor().submit(self._shell(wait), script=script))
        # too long for one argument (#354): the command goes as the task's argument, written to a file on the worker
        # (`run_file`), and a short line sources that file in the task's own shell — under the ceiling where the shape
        # kills at it. A stoppable command's line still names its results dir (`stop_label`, a comment), which a stop
        # proves its wrapper by.
        run = f". {FILE_MARK}" + (f"  # {label}" if (label := stop_label(command)) is not None else "")
        if self.kills_at_ceiling:
            run = _under_ceiling(run, self.walltime)
        return self.submit_function(run_file, command, run, float(max(1, math.ceil(wait))), SNIPPET_LINES)

    def _shell(self, walltime: float) -> Any:
        """This runner's shell function for tasks that run up to `walltime`, built once: the SDK's Executor registers a
        function once per function OBJECT, so a new ShellFunction per task made a synchronous POST /v3/functions with
        the whole script on every submit (on the event loop, under app.lock), left one function per command in the
        user's account, and a transient failure there shut the Executor down (code review 2026-12). Each task's script
        is its `script` argument: ShellFunction formats only its own "{script}", so the script's braces reach bash as
        written. The walltime is rounded up to whole seconds: a canary's comes from a deadline's float (connect's
        reattach), and each distinct float registered a function of its own (review round 2)."""
        from globus_compute_sdk import ShellFunction

        whole = float(max(1, math.ceil(walltime)))
        if (fn := self._shell_fns.get(whole)) is None:
            fn = self._shell_fns[whole] = ShellFunction("{script}", walltime=whole, snippet_lines=SNIPPET_LINES)
        return fn

    def submit_function(self, fn: Any, *args: Any) -> Any:
        """Submit a Python function as a task (its arguments go in the task's payload, never in a shell's command
        line — how a secret reaches the facility: node_install.write_credential). Returns its future.

        The function goes as its SOURCE — the SDK's `register_source_code` (Globus Compute's PureSourceTextInspect: the
        endpoint reads the strategy from the payload's header and execs the source) — never as pickled code: dill
        cannot pickle a function's code on Python 3.14 (PR #266's CI), a module's function would go by reference (the
        endpoint has no hpc_bridge), and source survives a laptop and an endpoint on different Python versions. So `fn`
        must be self-contained: its imports in its body, no module globals but the functions it says it is sent with
        (`function_source`). Its arguments go as data, as any task's."""
        fid = self.prepare_function(fn)
        return self._tag(self.executor().submit_to_registered_function(fid, args=args))

    def prepare_function(self, fn: Any) -> str:
        """`fn`'s source registered with the service, once per runner (kept): the web call `submit_function` would
        otherwise make first. Done off app.lock by a caller that then submits under it (stewards._send_when_idle), so
        the submit itself is only the SDK's enqueue."""
        source = function_source(fn)
        ex = self.executor(swap=False)   # off the loop: a swap is the loop's alone (review round 1, #7)
        if (fid := self._source_ids.get(source)) is None:
            fid = self._source_ids[source] = ex.register_source_code(source, fn.__name__)
        return fid

    def prepared(self, fn: Any) -> bool:
        """`fn`'s source is registered already (`prepare_function`): its submit makes no web call."""
        return self._ex is not None and function_source(fn) in self._source_ids

    async def run(self, command: str):
        return await wait_result(self.submit(command), self.timeout)

    def _unanswered(self, fut: Any) -> bool:
        """The check `fut` has no answer to read yet: its future still pending, or failed by the SDK on the client's
        side (`stream_broke`) with nothing a look by task id found for it — either way it may still be out."""
        if id(fut) in self._rest_failed or id(fut) in self._rest_ok:
            return False
        return not fut.done() or stream_broke(fut)

    def pending_check(self) -> Any | None:
        """The check still out (the canary's future: sent, not answered — a future the SDK failed on the client's side
        included, while no look found its answer — and not yet past `_CANARY_MAX_WAIT_S`, after which the next `canary`
        sends it again), or None. What a wait watches (bring_up._wait_for_block): read only."""
        fut, sent = self._canary_fut, self._canary_submitted_at
        if fut is None or not self._unanswered(fut) or sent is None or time.monotonic() - sent > _CANARY_MAX_WAIT_S:
            return None
        return fut

    def holds_check(self, check: Any) -> bool:
        """`check` is still this runner's current check, its answer unread (read only: what `read_check` would read)."""
        current: Any = self._canary_fut
        return check is not None and current is check

    def check_landed(self, check: Any) -> bool:
        """`check` has an answer to read (`read_check`): its future resolved by a worker's answer or the task's own
        failure, or a look by task id found its answer at the service. A future the SDK failed on the client's side
        alone has not landed: its answer is looked for (`look_check`) — review round 1, P3."""
        return check is not None and not self._unanswered(check)

    async def look_check(self, check: Any) -> Look | None:
        """A look by task id (`look_up`) at `check`, this runner's current check, for a wait that watches it
        (bring_up._wait_for_block): what the service has for it when the result stream has not brought it — at most
        every `LOOK_EVERY_S`; a future the SDK failed on the client's side renews the stream first, as `canary` does. A
        success lands the check (`read_check` then reads it, dated by the service's completion time); a failure is kept
        for `read_check`. Never sends anything."""
        if check is None or check is not self._canary_fut or self.check_landed(check):
            return None
        if stream_broke(check):
            self.renew("the result stream failed on this machine's side", check)
        look = await self.look_up(check)
        self._took_look(check, look, time.monotonic())
        return look

    def _took_look(self, fut: Any, look: Look | None, now: float) -> None:
        """What a look by task id found for the current check, kept here for whichever read comes next — never written
        into the SDK's future: a success (its result, dated by the service's completion time, never before the check's
        own send) or a failure."""
        if look is None or fut is not self._canary_fut:
            return
        if look.state == "success":
            self._canary_done_at = answered_at(look, now, self._canary_sent_wall)
            self._rest_ok[id(fut)] = look.result
            self._learn_from(self._canary_done_at, fut)
        elif look.state == "failed":
            self._rest_failed[id(fut)] = look

    def _rest_answer(self, fut: Any, answered: float) -> CanaryResult:
        """The current check's answer as a look by task id found it (`_took_look`), handed back once: its failure, or
        its result."""
        failed = self._rest_failed.pop(id(fut), None)
        result = self._rest_ok.pop(id(fut), None)
        if self._canary_fut is fut:
            self._canary_fut = None
        if failed is not None:
            return replace(_failed_canary(service_failure(failed)), via_rest=True, service="failed",
                           task_id=getattr(fut, "task_id", None))
        return replace(_canary_result(result, answered), via_rest=True, service="success",
                       task_id=getattr(fut, "task_id", None))

    def _looked_answer(self, fut: Any) -> bool:
        """A look by task id found an answer for `fut` that is not read yet."""
        return id(fut) in self._rest_failed or id(fut) in self._rest_ok

    def read_check(self, check: Any) -> CanaryResult | None:
        """A wait's one look (warmth.WATCH): the answer of `check`, the check the wait watched, once it has landed —
        read once and whatever its age (it answers that very check, dated by its own landing), as `canary` would hand
        it back. None when it has not landed, or is no longer this runner's current check: another call read it first
        (under the session's lock), and its answer is that call's, already recorded. Never waits, never sends."""
        current: Any = self._canary_fut
        if check is None or current is not check or not self.check_landed(check):
            return None
        now = time.monotonic()
        answered = self._canary_done_at or now
        if self._looked_answer(check):
            got = self._rest_answer(check, answered)
            if got.ok and self._stale_at(answered, now):   # made long ago: no proof the block is up now
                return CanaryResult(ok=False, error=STREAM_UNKNOWN, task_id=got.task_id)
            return got
        self._canary_fut = None
        if check.cancelled():
            return CanaryResult(ok=False, error="canary task was cancelled")
        if (exc := check.exception()) is not None:
            return _failed_canary(exc)   # (a task that failed with a TimeoutError too: a result, as `canary` reads it)
        return _canary_result(check.result(), answered)

    def _still_out(self, fut: Any, seen: Look | None, now: float) -> CanaryResult:
        """The answer for a check still out after this call: a timeout, with what THIS call's look by task id read of
        it at the service (`service`; None when this call read nothing) and how long it has been out (`out_s`) — or,
        for a future the SDK failed on the client's side that no look could read, `STREAM_UNKNOWN`: whether it was
        answered is not known, and that is never a timeout (review round 1, P2)."""
        sent = self._canary_submitted_at
        out_s = None if sent is None else max(0.0, now - sent)
        tid = getattr(fut, "task_id", None)
        if stream_broke(fut) and (seen is None or seen.state != "pending"):
            return CanaryResult(ok=False, error=STREAM_UNKNOWN, out_s=out_s, task_id=tid)
        return CanaryResult(ok=False, error="timeout", service=seen.state if seen is not None else None,
                            out_s=out_s, task_id=tid)

    def _learn_from(self, answered: float | None, fut: Any = None) -> None:
        """Learn the check's wait from the current check's answer, which arrived (or, read by task id, was made) at
        `answered` (monotonic): CHECK_WAIT_FACTOR × how long it took from its send. A slower answer than the wait learnt
        so far raises it at once; a faster one halves the gap, so a login node that is fast again is waited on the base
        time again after a few checks; a check left unanswered at a learnt wait halves it toward the base (`_missed`).
        Only when the worker had shown it was there, at the check's send, within its idle window (`_proof_at_send`,
        `idle_window_s`): else the check waited out a start. Never the first answer over a renewed stream (`fut` of the
        generation `_skip_gen`: its lag; review round 2, R1 — the skip had gone to the look's own answer). Every runner
        learns; only a free shape's waits use it (`check_wait`)."""
        with self._learn_lock:
            sent, proof = self._canary_sent_mono, self._proof_at_send
            if answered is None or sent is None or answered < sent:
                return
            gen = getattr(fut, "_hpcb_gen", (None, None))[1] if fut is not None else None
            if gen is not None and gen == self._skip_gen:
                self._skip_gen = None
                return   # the first answer over a renewed stream: its lag is not the node's
            if proof is None or sent - proof > self.idle_window_s:
                return   # no sign of the worker within its idle window: this check waited out its start
            target = min(CANARY_TIMEOUT_MAX_S, CHECK_WAIT_FACTOR * (answered - sent))   # (eased from the cap)
            cur = self._wait_learnt
            self._wait_learnt = target if cur is None or target >= cur else (cur + target) / 2

    def learnt(self) -> tuple[float | None, float | None]:
        """What this runner's checks taught (`_wait_learnt`) and when its worker last showed it was there
        (`_last_proof`, monotonic): the runner that replaces it on the same endpoint starts from them (`carry`). The
        proof is None while a renewal of its result stream is due or its first answer over the new one has not come
        (`_renew_due`, `_skip_gen`): after a host sleep the worker may be gone, and monotonic time does not count the
        sleep (review round 1 of #391, F2)."""
        with self._learn_lock:
            renewing = self._renew_due or self._skip_gen is not None
            return self._wait_learnt, None if renewing else self._last_proof

    def carry(self, wait: float | None, proof: float | None) -> None:
        """Start from what the runner this one replaces on the same endpoint learnt (`learnt`; warmth._runner_for). A
        re-bind or a rebuild leaves the login node and its worker as they were. So this runner's first check waits as
        long as the old one's would have, and is learnt from in the same way when the worker answered within its idle
        window (#379: each connect_facility built a new runner, whose first check waited the base 8 s and missed on a
        loaded node)."""
        with self._learn_lock:
            self._wait_learnt = wait if self._wait_learnt is None else self._wait_learnt
            if proof is not None and (self._last_proof is None or proof > self._last_proof):
                self._last_proof = proof

    def check_wait(self, base: float) -> float:
        """How long this runner's next check is waited for: `base` (config.canary_timeout_s), or — on a free login-node
        shape (`learns_wait`) whose checks have answered slowly — what its own answers took (`_learn_from`), capped at
        CANARY_TIMEOUT_MAX_S (a check holds the session's lock while it waits). A billed shape's is always `base`."""
        with self._learn_lock:
            learnt = self._wait_learnt
        if not self.learns_wait or learnt is None:
            return base
        return max(base, min(CANARY_TIMEOUT_MAX_S, learnt))

    def _stale(self, now: float) -> bool:
        """The current check's answer arrived (or, read by task id, was made) more than `_CANARY_FRESH_S` ago: it says
        the block was up then, nothing about now."""
        return self._canary_done_at is None or self._stale_at(self._canary_done_at, now)

    @staticmethod
    def _stale_at(answered: float, now: float) -> bool:
        return now - answered > _CANARY_FRESH_S

    async def canary(self, timeout: float = 8.0) -> CanaryResult:
        """Confirm a WORKER answers a trivial task within `timeout`.

        A returned result (any) proves a worker is live — the worker-registration signal
        `manager_online()` can't give. Not-ok (never raised) => no worker yet (block still
        cold-starting) OR the dispatch path is broken (e.g. a shut-down Executor). Reuses the
        long-lived Executor, so the same AMQP path real dispatches use is what gets proven (and
        the submit kicks a cold block). At most ONE canary is in flight: a still-pending one is waited on
        again rather than resubmitted (see `_canary_fut`); one that answered long ago proves nothing about now
        and is replaced.

        The Executor's result stream can lose an answer the service has (a laptop asleep, an AMQP connection dropped
        without a word: Polaris, 2026-12-15 — every check ran in 7 s on the login node and the server kept saying
        "allocating nodes…"). So a check an earlier call left out is looked up at the service by its task id first, and
        one still out when this call's wait ends is looked up then (`look_up`, at most every `LOOK_EVERY_S`): its answer
        there is the check's (`via_rest`), dated by when the service says it was made — and, like any answer, one older
        than `_CANARY_FRESH_S` only says the block was up then: a new check is sent (review round 1, P1). A result the
        stream lost renews the Executor. A check whose future the SDK failed on the client's side alone
        (`stream_broke`) is looked up the same way, never handed back as the check's failure; while no look can read
        it, whether it was answered is not known (`STREAM_UNKNOWN`), never a timeout."""
        # Not re-entrant: the only caller (warmth._confirm_worker) runs under app.lock, so one coroutine at a time
        # owns this runner's canary state.
        from concurrent.futures import CancelledError

        now = time.monotonic()
        fut = self._canary_fut
        early: CanaryResult | None = None   # a stale success, set aside for the check this call sends next
        seen: Look | None = None   # what THIS call's look by task id read of the check out
        past = (fut is not None and self._canary_submitted_at is not None
                and now - self._canary_submitted_at > _CANARY_MAX_WAIT_S)
        if fut is not None and not past and self._unanswered(fut):
            # a check an earlier call left out: the service may have its answer though the stream never brought it
            if stream_broke(fut):
                self.renew("the result stream failed on this machine's side", fut)
            seen = await self.look_up(fut, force=True)
            self._took_look(fut, seen, now)
        if fut is not None and id(fut) in self._rest_failed:
            return self._rest_answer(fut, now)
        if fut is not None and self._looked_answer(fut):
            if not self._stale(now):
                return self._rest_answer(fut, self._canary_done_at or now)
            early = self._rest_answer(fut, self._canary_done_at or now)   # it says the block was up then: ask again
            fut = None
        elif fut is not None and stream_broke(fut):
            if not past:
                return self._still_out(fut, seen, now)
            fut = self._canary_fut = None   # out too long: the endpoint may have lost it; ask once more
        elif fut is not None:
            if fut.done():
                # a FAILURE is handed back once whatever its age (its text is the diagnosis — a no-account verdict
                # is terminal); a stale SUCCESS proves nothing about now and is replaced — but if the check this call
                # sends is answered by the same job, it says the block was up since then (`up_since`). Only that
                # check: one still queued when this call stops waiting, answered later, is dated by its own answer.
                if fut.cancelled() or (self._stale(now) and fut.exception() is None):
                    if not fut.cancelled() and self._canary_done_at is not None:
                        early = _canary_result(fut.result(), self._canary_done_at)
                    fut = self._canary_fut = None
            elif past:
                fut = self._canary_fut = None  # waited long enough: the endpoint may have lost it; ask once more
        sent_now = fut is None
        if fut is None:
            try:
                fut = self._tag(self.executor().submit(self._shell(max(timeout - 1.0, 2.0)), script=_CANARY_CMD))
            except LoginNeededError:
                raise   # no login stored (require_stored_login): not a check that failed — the caller asks for a login
            except Exception as exc:  # noqa: BLE001 - shutdown Executor / broken dispatch path, not a crash
                return _failed_canary(exc)
            self._canary_fut, self._canary_done_at, self._canary_submitted_at = fut, None, now
            self._canary_sent_wall, self._canary_sent_mono = time.time(), time.monotonic()
            with self._learn_lock:   # the worker's last proof of life as this check went out (`_learn_from`)
                self._proof_at_send = self._last_proof
            self._sent = [(f, at) for f, at in self._sent if _may_be_queued(f) and not self._read(f)] + [
                (fut, self._canary_sent_wall)]
            self._sent_blocks = {id(f): self._sent_blocks.get(id(f)) for f, _ in self._sent[:-1]}
            self._taken = {id(f): self._taken[id(f)] for f, _ in self._sent[:-1] if id(f) in self._taken}
            self._sent_blocks[id(fut)] = (self.user_endpoint_config or {}).get("hpcb_block")
            self._client = _task_client(self._ex) or self._client
            if self.on_sent is not None:  # the caller records it NOW, before the wait (a restart must still see it)
                try:
                    self.on_sent()
                except Exception:  # noqa: BLE001 - a record that cannot be written never fails the check
                    pass

            def _stamp(f, runner=self):  # runs on the SDK's thread; only for the canary still current
                if runner._canary_fut is f and id(f) not in runner._rest_ok:
                    runner._canary_done_at = time.monotonic()
                    if not f.cancelled() and f.exception() is None:   # a worker's answer: what it took is learnt
                        runner._learn_from(runner._canary_done_at, f)

            fut.add_done_callback(_stamp)
        # The canary's own walltime is the base wait's (above: one shell function); a free login-node shape whose
        # answers have come slowly waits longer for it (`check_wait`) — learnt from its own answers, so a loaded login
        # node is not read as cold on every call (Polaris, 2026-12-15: #367, #368)
        wait = self.check_wait(timeout)
        try:
            res = await wait_result(fut, wait)
        except TimeoutError:
            task_exc = fut.exception() if fut.done() and not fut.cancelled() else None
            if isinstance(task_exc, TimeoutError):
                # the TASK failed with a TimeoutError — a result, not "still queued": hand it back and ask afresh.
                # (By type, not identity: 3.11's asyncio re-creates a concurrent TimeoutError on the way out.)
                if self._canary_fut is fut:
                    self._canary_fut = None
                return _failed_canary(task_exc)
            # still out after the wait: the service may have its answer though the stream never brought it
            return self._missed(await self._after_wait(fut, seen, early, sent_now, wait), wait, timeout)
        except CancelledError:  # the TASK was cancelled (a close); this coroutine's own cancel is asyncio's: it goes on
            if self._canary_fut is fut:
                self._canary_fut = None
            return CanaryResult(ok=False, error="canary task was cancelled")
        except Exception as exc:  # noqa: BLE001 - the task failed or the dispatch path broke
            if stream_broke(fut):   # the SDK's result stream failed, not the check: look it up by task id instead
                self.renew("the result stream failed on this machine's side", fut)
                return self._missed(await self._after_wait(fut, seen, early, sent_now, wait), wait, timeout)
            if self._canary_fut is fut:
                self._canary_fut = None
            return _failed_canary(exc)
        answered = self._canary_done_at or time.monotonic()
        if self._looked_answer(fut):
            return self._with_early(self._rest_answer(fut, answered), early)
        if self._canary_fut is fut:
            self._canary_fut = None
        return self._with_early(_canary_result(res, answered), early)

    async def _after_wait(self, fut: Any, seen: Look | None, early: CanaryResult | None,
                          sent_now: bool, wait_s: float | None = None) -> CanaryResult:
        """A check still unanswered when this call's wait (`wait_s`) ended (its future pending, or failed by the SDK on
        the client's side): looked up at the service by task id (`look_up`; a check sent by this call at once, an
        earlier one within its `LOOK_EVERY_S`). Its answer there is the check's — a success only while fresh (`_stale`:
        one made long before this look is no proof the block is up now, so it is set aside and the next call asks
        again). An answer the result stream brought meanwhile is this call's too. Else it is still out (`_still_out`,
        saying how long this call waited)."""
        look = await self.look_up(fut, force=sent_now and id(fut) not in self._looked)
        later = time.monotonic()
        self._took_look(fut, look, later)
        if id(fut) in self._rest_failed:
            return self._rest_answer(fut, later)
        if self._looked_answer(fut):
            if self._stale(later):
                # (only where no earlier look of this call read it: the answer is old, the block's state now unknown)
                self._rest_answer(fut, self._canary_done_at or later)
                return CanaryResult(ok=False, error=STREAM_UNKNOWN, task_id=getattr(fut, "task_id", None))
            return self._with_early(self._rest_answer(fut, self._canary_done_at or later), early)
        current: Any = self._canary_fut
        if fut.done() and not fut.cancelled() and not stream_broke(fut) and current is fut:
            # the result stream brought it after the wait, while this call looked it up: a late answer this call saw,
            # so it is this call's — a worker's answer is warm now, a failure is the check's (as `canary` reads them)
            self._canary_fut = None
            if (exc := fut.exception()) is not None:
                return _failed_canary(exc)
            return self._with_early(_canary_result(fut.result(), self._canary_done_at or later), early)
        return replace(self._still_out(fut, look or seen, later), wait_s=wait_s)

    def _missed(self, result: CanaryResult, wait: float, base: float) -> CanaryResult:
        """`result` of a check this call waited `wait` for: one still unanswered at a LEARNT wait (longer than `base`)
        halves the learnt wait toward the base (review round 2, R1: a reset had made one slow spike cost every call
        after it) — no answer is no evidence the node needs the longer wait; its late answer, if it qualifies, is learnt
        again."""
        if not result.ok and check_out_still(result) and wait > base:
            with self._learn_lock:
                if self._wait_learnt is not None:
                    half = (self._wait_learnt + base) / 2
                    self._wait_learnt = half if half > base + 0.01 else None
        return result

    @staticmethod
    def _with_early(result: CanaryResult, early: CanaryResult | None) -> CanaryResult:
        """`result`, dated back to a stale success of the same scheduler job set aside by this call (`up_since`)."""
        if early is not None and result.ok and early.worker_job and early.worker_job == result.worker_job:
            return replace(result, up_since=early.answered_at)   # the same block answered then too
        return result

    def canary_answer(self) -> CanaryResult | None:
        """The answer of a canary that resolved after its caller stopped waiting (a timeout) and that nobody has read
        yet — the block it ran on (its job, its account) — or None. Never waits and never submits: a facility stop
        names that block instead of calling it a check still queued (#178)."""
        fut = self._canary_fut
        if fut is None or not fut.done() or fut.cancelled() or fut.exception() is not None:
            return None
        return _canary_result(fut.result(), self._canary_done_at or time.monotonic())

    def task_client(self) -> Any:
        """The SDK Client that looks this runner's tasks up by id (`get_task`, `get_batch_result`) — kept from the last
        send, so it works after `close()` — or None before anything was sent."""
        return _task_client(self._ex) or self._client

    def sent_checks(self) -> list[tuple[Any, Any, float]]:
        """(future, client, sent_at) for each canary this runner sent that may still be queued (no worker answered it):
        its SDK future — `task_id` once the web service registered it —, the SDK Client that looks it up (kept from the
        send, so it works after this runner's close) and when it was sent (wall clock). `close()` cancels only tasks
        never handed to the web service; one it took stays queued on the endpoint whatever happens here, and its
        future can also fail on the client's side alone (the result watcher quitting), so the caller asks the service
        by task id (warmth._check_states)."""
        client = self.task_client()
        return [(f, client, at) for f, at in self._sent if _may_be_queued(f) and not self._read(f)]

    def _read(self, fut: Any) -> bool:
        """A look by task id read `fut`'s verdict at the service: it is not queued any more, whatever its SDK future
        (left pending: never written from here) says — so it leaves `sent_checks`, the record on disk and a stop's
        evidence (review round 4, U2)."""
        tid = getattr(fut, "task_id", None)
        return isinstance(tid, str) and tid in self._settled

    def _seen(self, fut: Any) -> tuple[float, float] | None:
        key = id(fut)
        if key not in self._taken and getattr(fut, "task_id", None) and any(f is fut for f, _ in self._sent):
            self._taken[key] = (time.time(), time.monotonic())
        return self._taken.get(key)

    def taken_at(self, fut: Any) -> float | None:
        """When this process first saw the task id of a canary in `sent_checks` (wall clock, for the record): the
        service had taken it by then. Stamped by the first caller that sees the id — the server's id watcher looks every
        50 ms to 2 s after a send (warmth._watch_ids) —, so it is never earlier than the service took it. None while it
        has no id."""
        seen = self._seen(fut)
        return seen[0] if seen is not None else None

    def taken_mono(self, fut: Any) -> float | None:
        """`taken_at` on this process's monotonic clock: what an age is measured from here, so a step of the wall clock
        cannot make a check look older than it is."""
        seen = self._seen(fut)
        return seen[1] if seen is not None else None

    def sent_block(self, fut: Any) -> Any:
        """The block request (`hpcb_block`) a canary in `sent_checks` was sent for, as this runner's config read at its
        send; None when it had none (the login shape, a facility endpoint, an endpoint of an earlier plugin)."""
        return self._sent_blocks.get(id(fut))

    @property
    def canary_pending(self) -> bool:
        """A canary of ours was submitted and has not resolved: a task still queued on the endpoint, for which a
        facility endpoint starts (or keeps) a billed block — whatever happens to this runner (#178)."""
        return self._canary_fut is not None and not self._canary_fut.done()

    def close(self) -> None:
        if self._ex is not None:
            # shutdown() DEFAULTS to wait=True, which blocks until every pending future resolves
            # (the AMQP drain) — that was the multi-minute "stop hang": the scancel ran fast, then
            # close() blocked here. We never need pending results at teardown/runner-swap, so don't
            # wait, and cancel anything not yet registered with the web service.
            self._ex.shutdown(wait=False, cancel_futures=True)
            self._ex = None
        self._canary_fut, self._canary_done_at, self._canary_submitted_at = None, None, None
        self._rest_ok.clear()
        self._rest_failed.clear()
        self._renew_due = False
