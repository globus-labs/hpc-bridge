"""Batch phase 1 (vault `Planned/Batch and swarm execution.md` §10): many independent tasks fanned out and collected
through the session's ONE confirmed compute block, instead of an agent looping run_shell.

- **The window.** At most `capacity` tasks are out at once: the block's workers less one kept for interactive work
  (`max(1, workers - 1)`; an unknown count is 1 until a result reports PARSL_WORKER_COUNT). Nothing is retried or
  refilled on a mere presumption of loss, so the window never overfills the interchange.
- **The admission gate.** A task is admitted only while the block's remaining walltime, read from INSIDE the block (the
  canary and every result: SLURM_JOB_END_TIME, `squeue %L`, PBS stime + walltime), is at least task_walltime_s + the
  margin; unknown admits nothing. Past it the batch pauses at needs_confirmation: a task admitted as the block ends
  waits at the interchange, and parsl starts a block nobody confirmed (#204's pattern).
- **No new spend semantics.** The batch rides the block the user confirmed (ensure_endpoint_up's floor, or
  run_batch(confirm_spend=True), the same floor). A block that ends, a reap, a stop or a server restart pauses the
  batch at needs_confirmation; only run_batch(batch_id=…, confirm_spend=True) resumes it. A plain status never does.
- **The ledger** (hpc_bridge.ledger) is the record: the rows, every attempt, its Globus task id and settlement, the
  lease (one admitter and collector per batch), the retired configs.
- **The template.** `{name}` is replaced by a REFERENCE to an environment variable holding the row's value
  (`"$HPCB_F_name"`), never by the value: a value is data, whatever it holds. A placeholder inside quotes or a
  here-document is refused (write it bare: each value reaches the command as one word).
- **The wrapper** around each task (`task_script`) works in the batch's own directory, `<results_dir>/<batch id>/`:
  it checks free space, then claims `tasks/<i>/attempt-<n>/` with an atomic mkdir (only an existing attempt is a
  duplicate — a retried POST that ran twice exits early; any other failure fails the row with its cause), caps each
  stream at the source, runs the command in its own process group under its own timeout (rc 124) and a watch for the
  batch's `CANCELLED` marker (rc 143: an abort), ends what is left of that group when the command exits, and prints ONE
  small `HPCB_RESULT {json}` line — the output stays in files, never in the result (no 10 MB limit).
- **Settling.** A result wins whenever it arrives. On an SSH endpoint `lost` needs evidence (a ManagerLost/WorkerLost
  result, or sacct saying the block's job ended); on a MEP `presumed_lost` is a clock that starts at evidence a block
  started, keeps its window slot and is never retried. Retries only for idempotent batches, and only on evidence. Any
  submit error leaves its row `submit_unknown`: reconciled against the batch's own task group before an idempotent
  row is sent again; a non-idempotent one never is.
"""
from __future__ import annotations

import asyncio
import base64
import copy
import dataclasses
import hashlib
import json
import os
import re
import secrets
import shlex
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

from . import dispatch, session_shell, warmth
from . import envs as env_mod  # block environments (`envs` is a local name below: the ledger's envelopes)
from . import sizing as sz
from .config import _parse_hhmmss, _task_ceiling_s
from .context import AppCtx, ShapeRuntime, _has_login_shape
from .ledger import (
    HOLDING,
    JOB_LIVE,
    TERMINAL,
    Ledger,
    LedgerError,
    NotLeaseHolder,
    Owner,
    RetiredConfig,
    UnknownBatch,
    window_for,
)
from .models import (
    BatchCounts,
    BatchSizing,
    BatchStatus,
    BatchTaskResult,
    BlockFacts,
    BlockLeft,
    CancelResult,
    EndpointStatus,
    LedgerEntry,
    ShellOutcome,
    SizingCandidate,
    SizingProposal,
)

MARGIN_S = 30.0                        # a row is admitted only with task_walltime_s + this left on its block
OUTPUT_CAP_BYTES = 1_000_000          # per stream, at the source
TAIL_BYTES = 4096                      # stdout's tail in the result
STDERR_TAIL_BYTES = 1024
MIN_FREE_MB = 256                      # a row whose results dir has less free space than this is not run (no_space)
PRESUME_GRACE_S = 600.0                # a MEP task presumed lost: block evidence + task_walltime_s + this
MAX_ROWS = 10_000
MAX_COMMAND = 64 * 1024
MAX_WAIT_S = 60.0
KILL_GRACE_S = 5
READER_GRACE_S = 2                     # after the leftover group is killed: the stream readers' time to reach EOF
WATCH_POLL_S = 1                       # the wrapper's watcher: how often it looks at the clock and the marker
# …and, for a row with a memory limit (the Anvil live test, F2), every WATCH_FAST_S while it is young (its first
# WATCH_YOUNG looks: 2 s) or while it grew, since the last look, by a WATCH_GROW_SHARE-th of its limit a second or more
WATCH_FAST_S = 0.2
WATCH_YOUNG = 10
WATCH_GROW_SHARE = 10
# The full look reads the states of at most this many threads of each process of a row (review round 1: a row of
# thousands of threads), and the runnable counts reach the results directory every this many looks and at the end
WATCH_THREAD_CAP = 256
WATCH_FLUSH_LOOKS = 30
# The longest the wrapper holds its worker past task_walltime_s, by its own arithmetic: the watcher sees the deadline
# within one poll, TERMs the group and waits the kill grace before KILL; the cleanup then waits the kill grace again,
# KILLs, and gives the stream readers the reader grace twice (review round 2: 7 s had been assumed, 14 s measured).
WRAPPER_TAIL_S = WATCH_POLL_S + 2 * KILL_GRACE_S + 2 * READER_GRACE_S
# A row in flight reaches its worker this long after its admission at most: the submit, the service, the interchange
# (the window admits a row only into a free slot) — independent of the configurable admission margin (MARGIN_S).
DELIVERY_S = 60.0
# How long past its admission a gone server's row in flight can hold a worker of the block: task_walltime_s + this
# (ledger `_on_block`; ledger.HOLD_MARGIN_S is the same value, a test ties them)
HOLD_MARGIN_S = WRAPPER_TAIL_S + DELIVERY_S
TICK_S = 2.0
IDLE_TICK_S = 10.0
EVIDENCE_EVERY_S = 30.0                # how often the block's job is looked up while tasks are out (SSH)
EVIDENCE_AFTER_S = 20.0                # …once the oldest task out is older than this
REST_EVERY_S = 10.0                    # after a restart: how often in-flight rows are pulled by REST
UNKNOWN_SETTLE_S = 120.0              # an unknown submit's POST is long over this far past its failure
CALL_BUDGET_S = 100.0                  # one status / cancel call's passes, past its wait_s (under every client timeout)
MARKER_WAIT_S = 30.0                   # how long a MEP cancel waits for its marker task to answer
MARKER_MIN_REMAINING_S = 60.0          # a MEP block with less walltime left gets no marker task (it may be ending)
RESULT_MARK = "HPCB_RESULT"
CANCEL_MARKER = "CANCELLED"
# The wrapper's own exit codes — ONE table. `why` in the result is the primary signal; a code is chosen out of 124–128
# and 137 (timeout's, the shells' and the signals') except where it mirrors exactly what those mean:
#   75  NO_SPACE_RC   too little free space in the results directory, before the claim (EX_TEMPFAIL); nothing ran
#   76  NO_SLOT_RC    no free slot (CPUs / GPUs) on the node within the claim wait (batch row sizing); nothing ran
#   77  LOCK_DIR_RC   the node's slot lock directory is not this user's own (`why: lock_dir`, EX_NOPERM); nothing ran
#   86  (session_shell.WRONG_BLOCK_EXIT) the wrong-block guard: another block than the confirmed one; nothing ran
#   87  MEMORY_RC     killed at the row's memory (`why: memory`, batch row sizing)
#   124 TIMEOUT_RC    killed at task_walltime_s (`why: timeout`), as coreutils' timeout says it
#   143 CANCEL_RC     killed by cancel(abort) (`why: cancelled`): 128 + SIGTERM
CANCEL_RC = 143
TIMEOUT_RC = 124
NO_SPACE_RC = 75
NO_SLOT_RC = 76
LOCK_DIR_RC = 77
MEMORY_RC = 87
# A batch's states that may still have rows out on a block (a stop, the unknown-submit note and the stale listing read
# these): `needs_sizing` too — a batch paused for its size (a pilot's proposal, a kill at a default memory) lets the
# rows it had out run on (review F3: a stop by a later server released the block under them).
ACTIVE_STATES = ("admitting", "needs_confirmation", "needs_sizing", "cancelled")
# ...and those a reap of its block pauses at needs_confirmation, naming the reap
PAUSABLE_STATES = ("admitting", "needs_confirmation", "needs_sizing")
CLAIM_WAIT_S = 60                      # how long a row waits for a free slot on its node before it gives way
SLOT_BUSY_BACKOFF_S = 15.0             # a row a busy slot sent back waits this long × the block's busy streak
SLOT_BUSY_PAUSE = 3                    # consecutive busy rows on the block: the batch pauses, naming why

_ID = re.compile(r"^batch-[0-9a-f]{12}$")
# `{name}` — never `${name}`, which is the shell's own parameter expansion
_FIELD = re.compile(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)\}")
FIELD_VAR = "HPCB_F_"   # a row's value `name` reaches its command as the environment variable HPCB_F_<name>
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
# A results directory hpc-bridge splices into the wrapper: plain path characters, optionally under $HOME / ${HOME} / ~.
_RESULTS_DIR = re.compile(r"^(\$HOME/|\$\{HOME\}/|~/|/)[A-Za-z0-9_./+-]{0,400}$")
_LOST = re.compile(r"ManagerLost|WorkerLost|lost its worker|worker died|manager .*lost", re.I)
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

# Set by the server at import (no import cycle): the free login-shape channel (`server._login_runner`), for the
# CANCELLED marker and the block's job state on an SSH endpoint.
login_runner: Callable[[AppCtx], Callable[[str], Awaitable[ShellOutcome]]] | None = None
# ...and the task id of a scheduler command of hpc-bridge's own still running on that channel (its internal login
# session: the next one would fail at once as busy), else None — what Jobs mode's admission reads wait for.
login_busy: Callable[[AppCtx], str | None] | None = None


def _now() -> float:
    return time.time()


class BatchRefusal(ValueError):
    """run_batch's arguments cannot make a batch (the reason is the refusal's text)."""


# ---- the template ----------------------------------------------------------------------------------------------------

def _text(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, dict | list):
        return json.dumps(v)
    return str(v)


def row_fields(row: Any, index: int) -> dict[str, Any]:
    """The names a row binds: a dict row's own keys, a scalar row as `row`; and `index` (unless the row names it)."""
    fields = {str(k): v for k, v in row.items()} if isinstance(row, dict) else {"row": row}
    fields.setdefault("index", index)
    return fields


# ---- where a placeholder stands: a conservative reading of bash's own grammar --------------------------------------
# The guarantee (review rounds 1 and 2): the OUTER shell never parses a row's value as code. A value is passed as an
# environment variable and its placeholder becomes `"$HPCB_F_name"` — which is data only where it is a bare word of a
# command the outer shell runs. So a placeholder is substituted ONLY where this reader is certain of that, and refused
# wherever it is not: inside quotes or a here-document (bash would read the inserted quotes as closing its own), inside
# arithmetic, `[[ ]]`, `${…}`, an array subscript or backticks (bash evaluates those), as the code argument of a shell
# (`sh -c`), an interpreter (`python -c`, `perl -e`), `awk`/`sed`'s program, `ssh`/`watch` (a remote or inner shell),
# or in a command that reads its arguments as code, names or arithmetic (`eval`, `trap`, `let`, `read`, `declare`…),
# and after any `#` this reader may judge otherwise than bash does.

_BLANK = " \t"
_META = ";&|()<>"
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DIRECT_REF = re.compile(r"\$\{?" + "HPCB_F_")
_SHELLS = frozenset({"sh", "bash", "zsh", "dash", "ksh", "mksh", "ash", "yash", "fish", "csh", "tcsh", "busybox",
                     "rbash", "posh", "oksh", "su", "flock", "script", "nsenter", "chroot"})
_INTERP_FLAGS: tuple[tuple[str, frozenset[str]], ...] = (
    ("python", frozenset({"-c"})), ("pypy", frozenset({"-c"})), ("perl", frozenset({"-e", "-E"})),
    ("ruby", frozenset({"-e"})), ("node", frozenset({"-e", "-p", "--eval", "--print"})),
    ("Rscript", frozenset({"-e"})), ("julia", frozenset({"-e", "--eval"})), ("php", frozenset({"-r"})),
    ("lua", frozenset({"-e"})), ("osascript", frozenset({"-e"})), ("pwsh", frozenset({"-c", "-command"})),
    ("powershell", frozenset({"-c", "-command"})), ("tclsh", frozenset()), ("deno", frozenset({"eval"})))
_EVAL_LIKE = frozenset({"eval", "trap", "let", "declare", "typeset", "local", "readonly", "export", "unset", "read",
                        "mapfile", "readarray", "getopts", "compgen", "complete", "bind", "alias", "fc", "coproc"})
_REMOTE = frozenset({"ssh", "rsh", "pdsh", "clush", "watch", "parallel", "sshpass", "mosh", "autossh"})
_AWK = frozenset({"awk", "gawk", "mawk", "nawk"})
_SED = frozenset({"sed", "gsed"})
_ARITH_TEST = frozenset({"-eq", "-ne", "-lt", "-le", "-gt", "-ge"})
_RESET_WORDS = frozenset({"then", "do", "else", "elif", "if", "while", "until", "!", "{", "}", "time", "fi", "done",
                          "esac", ";;"})


# Programs that read COMMANDS from their standard input whatever their operands (a value fed to one runs as code)
_STDIN_ALWAYS = frozenset({"dc", "ed", "ex", "at", "batch", "crontab", "parallel", "ssh", "rsh", "sqlite3", "mysql",
                           "psql", "gdb", "ftp", "expect", "m4", "octave", "gnuplot", "R", "su"})
# Shells and interpreters: they read their program from standard input when given no script file
_INTERPRETERS = ("python", "pypy", "perl", "ruby", "node", "nodejs", "Rscript", "php", "lua", "luajit", "tclsh",
                 "wish", "julia", "osascript", "pwsh", "powershell", "deno", "bun")
_STDIN_FILES = frozenset({"-", "/dev/stdin", "/dev/fd/0", "/proc/self/fd/0"})
# their options that take the next word as an argument (so it is no script file)
_OPT_ARG = frozenset({"-W", "-X", "-I", "-M", "-r", "--require", "-o", "+o", "-O", "+O", "-C", "--input-type"})
# options that give the program in an argument (`-c` code, `-e` code, `-m` a module): standard input is then data
_CODE_IN_ARG = frozenset({"-c", "-e", "-E", "-m", "-p", "--eval", "--print", "-r", "-command"})
_WRAPPERS = frozenset({"env", "sudo", "doas", "timeout", "nice", "nohup", "exec", "command", "builtin", "stdbuf",
                       "xargs", "srun", "mpirun", "mpiexec", "chrt", "taskset", "ionice", "setsid", "numactl",
                       "strace", "ltrace", "valgrind", "unbuffer", "caffeinate"})
_NUMERIC = re.compile(r"^[0-9][0-9.]*[smhd]?$|^0x[0-9a-fA-F]+$")
_ASSIGN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
# what `xargs` may run on stdin's items without this reader having to vouch for its options
_XARGS_SAFE = frozenset({"echo", "printf", "rm", "rmdir", "ls", "cat", "wc", "grep", "egrep", "fgrep", "mkdir", "touch",
                         "cp", "mv", "ln", "stat", "head", "tail", "gzip", "gunzip", "bzip2", "xz", "md5sum",
                         "sha1sum", "sha256sum", "basename", "dirname", "readlink", "realpath", "du", "chmod",
                         "true", "false", "uniq", "cut", "tr", "tee"})
_XARGS_OPT_ARG = frozenset({"-I", "-L", "-n", "-P", "-s", "-d", "-E", "-a", "--arg-file", "--delimiter", "--max-args",
                            "--max-procs", "--max-lines", "--max-chars"})


def _is_shell_or_interp(n: str) -> bool:
    return n in _SHELLS or any(n.startswith(p) for p in _INTERPRETERS)


def _reads_code_from_stdin(words: list[str]) -> str | None:
    """Why this simple command would read CODE from its standard input (a value piped or here-stringed into it runs),
    or None. Errs toward saying it does: a shell or interpreter with no script file, `xargs` running one or a command
    this reader cannot vouch for, `parallel`, `source /dev/stdin`, awk/sed `-f -`, and programs that read commands
    from stdin whatever their operands (`dc`, `ed`, `at`, `ssh`, `sqlite3`…)."""
    names = [_bare(w) for w in words]
    paths = [w.replace("'", "").replace('"', "").replace("\\", "") for w in words]
    for k, n in enumerate(names):
        rest = names[k + 1:]
        rest = [p if p in _STDIN_FILES else r for p, r in zip(paths[k + 1:], rest, strict=True)]
        if n in _STDIN_ALWAYS:
            return f"`{n}` reads commands from its standard input"
        if n in ("source", ".") and rest and rest[0] in _STDIN_FILES:
            return f"`{n} {rest[0]}` runs its standard input"
        if (n in _AWK or n in _SED) and any(rest[j] == "-f" and j + 1 < len(rest) and rest[j + 1] in _STDIN_FILES
                                            for j in range(len(rest))):
            return f"`{n} -f -` reads its program from standard input"
        if n == "xargs":
            if any(_is_shell_or_interp(w) for w in rest):
                return "`xargs` runs a shell or an interpreter on its standard input's items"
            j = 0
            while j < len(rest) and rest[j].startswith("-"):
                j += 2 if rest[j] in _XARGS_OPT_ARG else 1
            cmd = rest[j] if j < len(rest) else None
            if cmd is not None and cmd not in _XARGS_SAFE:
                return f"`xargs` runs `{cmd}` on its standard input's items, which this reader cannot vouch for"
            return None
        if _is_shell_or_interp(n):
            j = 0
            while j < len(rest) and (rest[j].startswith(("-", "+")) and rest[j] not in _STDIN_FILES):
                if rest[j] in _CODE_IN_ARG or (n in _SHELLS and re.fullmatch(r"-[A-Za-z]*c[A-Za-z]*", rest[j])):
                    return None   # its program is an argument (checked as such): standard input is data
                if n in _SHELLS and re.fullmatch(r"-[A-Za-z]*s[A-Za-z]*", rest[j]):
                    return f"`{n} -s` reads its program from standard input"
                j += 2 if rest[j] in _OPT_ARG else 1
            if j >= len(rest) or rest[j] in _STDIN_FILES:
                return f"`{n}` with no script file reads its program from standard input"
            return None
    return None


def _wrapper_slot(names: list[str]) -> str | None:
    """The wrapper (`env`, `sudo`, `timeout`, `xargs`…) whose options or command the word being written would be — no
    command word after its options yet — or None."""
    last = max((k for k, n in enumerate(names) if n in _WRAPPERS), default=None)
    if last is None:
        return None
    for w in names[last + 1:]:
        if w.startswith("-") or _ASSIGN.match(w) or _NUMERIC.match(w):
            continue
        return None   # the wrapped command's own word is there: what follows is its argument
    return names[last]


def _bare(word: str) -> str:
    w = word.replace("'", "").replace('"', "").replace("\\", "")
    return w.rsplit("/", 1)[-1]


def _first_operand_after(names: list[str], k: int, takes_arg: frozenset[str] = frozenset()) -> bool:
    """Whether every word after index `k` is an option (or an option's argument): the next operand is the one being
    written now."""
    j = k + 1
    while j < len(names):
        w = names[j]
        if w in takes_arg:
            if j + 1 == len(names):
                return False   # the word being written is that option's own argument
            j += 2
            continue
        if not w.startswith("-") or w == "-":
            return False
        j += 1
    return True


def _code_arg(words: list[str]) -> str | None:
    """Why the word being written after these (the current simple command's words so far) would be read as code — a
    shell's or an interpreter's program, a remote command, `eval`'s argument, a variable name or arithmetic — or
    None."""
    names = [_bare(w) for w in words]
    for n in names:
        if n in _EVAL_LIKE:
            return f"in a `{n}` command, which reads its arguments as shell code, a variable name or arithmetic"
        if n in _REMOTE:
            return f"in a `{n}` command, which hands its arguments to another shell as code"
    if "printf" in names and "-v" in names:
        return "in a `printf -v` command, whose variable name bash evaluates"
    if "printf" in names:
        k = len(names) - 1 - names[::-1].index("printf")
        if "--" not in names[k + 1:] and all(w.startswith("-") for w in names[k + 1:]):
            return "as printf's format (a value starting with `-v` would make printf assign a variable bash evaluates)"
    if (w := _wrapper_slot(names)) is not None:
        return (f"where `{w}` reads its options and the command it runs: a value there could be an option (`env -S …`) "
                "or the command itself")
    if {"test", "["} & set(names) and ({"-v", "-R"} & set(names) or _ARITH_TEST & set(names)):
        return "in a `test` with an integer or variable-name operator, whose operands bash may evaluate"
    if "wait" in names and "-p" in names:
        return "in a `wait -p` command, whose variable name bash evaluates"
    if any(n in _SHELLS for n in names):
        for k in range(len(names) - 1, -1, -1):
            if re.fullmatch(r"-[A-Za-z]*c[A-Za-z]*", names[k]) and _first_operand_after(names, k):
                return "as the code a shell runs (`-c`)"
    for n in names:
        for interp, flags in _INTERP_FLAGS:
            if n.startswith(interp) and flags:
                for k in range(len(names) - 1, -1, -1):
                    if names[k] in flags and _first_operand_after(names, k):
                        return f"as the program `{n} {names[k]}` runs"
    for k, n in enumerate(names):
        if n in _AWK and "-f" not in names[k + 1:] and _first_operand_after(names, k, frozenset({"-v", "-F"})):
            return f"as `{n}`'s program"
        if n in _SED:
            rest = names[k + 1:]
            if rest and rest[-1] in ("-e", "--expression"):
                return f"as `{n}`'s script"
            if "-e" not in rest and "-f" not in rest and "--expression" not in rest and _first_operand_after(names, k):
                return f"as `{n}`'s script"
    return None


@dataclass
class _Frame:
    kind: str                  # top | cmdsub | arith | arith2 | sub | param | cond | sq | dq | ansi | bt
    danger: str | None = None  # why a placeholder anywhere in it is refused (inherited by the frames it opens)
    depth: int = 0             # its own brackets' nesting, for its closer
    start: int = 0             # where its text begins
    words: list[str] = field(default_factory=list)   # top / cmdsub: the current simple command's words so far
    wstart: int | None = None                        # …and where the word being read began
    marks: list[int] = field(default_factory=list)   # …and the placeholders it substitutes (checked once it ends)
    stage: int = 0             # top / cmdsub: the current simple command's place in its pipeline (0: the first)
    herestr: bool = False      # …and whether it has a here-string (`<<<`)
    skip_word: bool = False    # …the next word is the here-string's data, not one of the command's words
    feeds_from_outer: bool = False   # a `>(…)`: its program reads the enclosing command's output


def _template_decisions(t: str, use: set[str]) -> tuple[dict[int, str | None], str | None, set[str]]:
    """Read the template as bash does — conservatively. Returns, per placeholder start, None (substitute: a bare word
    of the outer shell, read as data) or "keep" (escaped or in a comment: left as written) or the reason it is refused;
    a reason the whole template is refused (None when it is not); and the names substituted where a value starting
    with `-` could be read as an option (a word's start, no `--` before it in its command)."""
    n = len(t)
    stack: list[_Frame] = [_Frame("top")]
    escaped: set[int] = set()
    decisions: dict[int, str | None] = {}
    exposed: set[str] = set()
    whole: str | None = None
    uncertain: str | None = None
    pending: list[tuple[str, bool, bool]] = []   # here-documents opened on this line: (delimiter, strip tabs, quoted)

    def plain(f: _Frame) -> bool:
        return f.kind in ("top", "cmdsub")

    def end_word(f: _Frame, i: int) -> None:
        if f.wstart is not None:
            w = t[f.wstart:i]
            if f.skip_word:
                f.skip_word = False
            elif not (not f.words and _bare(w) in _RESET_WORDS):
                f.words.append(w)
            if _bare(w) == "case" and f.kind == "cmdsub":
                nonlocal uncertain
                uncertain = uncertain or "a `case` inside `$(…)`, whose `)` this reader may take for the end"
            f.wstart = None

    def close_cmd(f: _Frame, i: int, *, pipe: bool = False) -> None:
        """The simple command ended: what only its whole words show (a `test` whose operator comes after the
        placeholder; a pipeline stage or a here-string feeding a program that reads code from stdin) refuses the
        placeholders it substituted — for stdin, every one before it in this frame (a loop or a group feeds a pipe
        too)."""
        end_word(f, i)
        names = {_bare(w) for w in f.words}
        if f.marks and {"test", "["} & names and (_ARITH_TEST | {"-v", "-R"}) & names:
            for k in f.marks:
                decisions[k] = "in a `test` with an integer or variable-name operator, whose operands bash may evaluate"
        if f.words and (f.stage > 0 or f.herestr) and (why := _reads_code_from_stdin(f.words)):
            for k in [k for k, d in decisions.items() if d is None and f.start <= k < i]:
                decisions[k] = f"fed to a program's standard input that it reads as code ({why})"
        f.words, f.marks, f.herestr = [], [], False
        f.stage = f.stage + 1 if pipe else 0

    def outer_words() -> list[str]:
        for f in reversed(stack):
            if plain(f):
                return f.words
        return []

    def push(kind: str, i: int, why: str | None = None) -> None:
        stack.append(_Frame(kind, danger=stack[-1].danger or why, start=i))

    i = 0
    while i < n:
        f = stack[-1]
        ch = t[i]
        m = _FIELD.match(t, i) if ch == "{" and (i == 0 or t[i - 1] != "$") else None
        if m is not None and m.group(1) in use:
            if f.kind in ("sq", "dq", "ansi"):
                decisions[i] = "quotes"
            elif f.kind == "bt":
                decisions[i] = "backticks — write $(…) instead"
            elif f.danger:
                decisions[i] = f.danger
            elif plain(f) and uncertain:
                decisions[i] = uncertain
            elif plain(f):
                at_start = f.wstart is None
                if f.wstart is None:
                    f.wstart = i
                decisions[i] = _code_arg(f.words)
                if decisions[i] is None:
                    f.marks.append(i)
                    if at_start and "--" not in {_bare(w) for w in f.words}:
                        exposed.add(m.group(1))
            else:
                decisions[i] = "a place this reader cannot vouch for"
            i = m.end()
            continue
        if f.kind == "sq":
            if ch == "'":
                stack.pop()
            i += 1
            continue
        if f.kind in ("ansi", "bt"):
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if (f.kind == "ansi" and ch == "'") or (f.kind == "bt" and ch == "`"):
                stack.pop()
            i += 1
            continue
        if f.kind == "dq":
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == '"':
                stack.pop()
                i += 1
                continue
            if _DIRECT_REF.match(t, i) and (why := _code_arg(outer_words())):
                whole = whole or f"a row's variable is expanded inside a string {why}"
        if f.kind != "dq":
            # plain-like frames: top, cmdsub (with words, comments, here-documents), arith, sub, param, cond
            if ch == "\\" and i + 1 < n:
                escaped.update((i, i + 1))
                if plain(f) and f.wstart is None:
                    f.wstart = i
                i += 2
                continue
            if ch == "'" or (ch == "$" and t.startswith("$'", i)):
                if plain(f) and f.wstart is None:
                    f.wstart = i
                push("ansi" if ch == "$" else "sq", i)
                i += 2 if ch == "$" else 1
                continue
            if ch == '"':
                if plain(f) and f.wstart is None:
                    f.wstart = i
                push("dq", i)
                i += 1
                continue
            if f.kind == "cmdsub" and ch == ")" and f.depth == 0:
                end_word(f, i)
                reader = _reads_code_from_stdin(f.words) if f.feeds_from_outer and f.words else None
                close_cmd(f, i)
                stack.pop()
                if reader:   # `cmd > >(sh)`: the enclosing command's output is that program's code
                    parent = stack[-1]
                    for k in [k for k, d in decisions.items() if d is None and parent.start <= k < i]:
                        decisions[k] = f"fed to a program's standard input that it reads as code ({reader})"
                i += 1
                continue
            if f.kind == "arith" and ch == ")" and f.depth == 0 and t.startswith("))", i):
                stack.pop()
                i += 2
                continue
            if f.kind in ("arith2", "sub") and ch == "]" and f.depth == 0:
                stack.pop()
                i += 1
                continue
            if f.kind == "param" and ch == "}" and f.depth == 0:
                stack.pop()
                i += 1
                continue
            if f.kind == "cond" and t.startswith("]]", i) and (i == 0 or t[i - 1] in _BLANK + "\n"):
                stack.pop()
                i += 2
                continue
            if plain(f) and _DIRECT_REF.match(t, i) and (why := _code_arg(f.words)):
                whole = whole or f"a row's variable is expanded {why}"
        # openers (in dq too: `$(`, `$((`, `${`, `$[`, backticks)
        if ch == "`":
            if plain(f) and f.wstart is None:
                f.wstart = i
            push("bt", i, "backticks — write $(…) instead")
            i += 1
            continue
        if t.startswith("$((", i):
            if plain(f) and f.wstart is None:
                f.wstart = i
            push("arith", i, "arithmetic, which bash evaluates (a value there can run code)")
            i += 3
            continue
        if t.startswith("$(", i):
            if plain(f) and f.wstart is None:
                f.wstart = i
            push("cmdsub", i + 2)
            i += 2
            continue
        if t.startswith("${", i):
            if plain(f) and f.wstart is None:
                f.wstart = i
            push("param", i, "a `${…}` expansion, whose subscripts and offsets bash evaluates")
            i += 2
            continue
        if t.startswith("$[", i):
            push("arith2", i, "arithmetic, which bash evaluates (a value there can run code)")
            i += 2
            continue
        if f.kind == "dq":
            i += 1
            continue
        if not plain(f):
            # the nesting its own closer counts
            if f.kind == "arith" and ch == "(":
                f.depth += 1
            elif f.kind == "arith" and ch == ")":
                f.depth -= 1
            elif f.kind in ("arith2", "sub") and ch == "[":
                f.depth += 1
            elif f.kind in ("arith2", "sub") and ch == "]":
                f.depth -= 1
            elif f.kind == "param" and ch == "{":
                f.depth += 1
            elif f.kind == "param" and ch == "}":
                f.depth -= 1
            i += 1
            continue
        # ---- top / cmdsub: plain shell
        if t.startswith("((", i):
            push("arith", i, "arithmetic, which bash evaluates (a value there can run code)")
            i += 2
            continue
        if f.wstart is None and t.startswith("[[", i) and (i + 2 >= n or t[i + 2] in _BLANK + "\n"):
            push("cond", i, "a `[[ ]]` test, whose operands bash may evaluate as arithmetic")
            i += 2
            continue
        if ch == "[" and f.wstart is not None and _IDENT_RE.match(t[f.wstart:i]):
            push("sub", i, "an array subscript, which bash evaluates")
            i += 1
            continue
        if ch == "#" and f.wstart is None:
            j, folded = i - 1, False
            while j >= 1 and t[j] == "\n" and t[j - 1] == "\\" and (j - 1) in escaped:
                j, folded = j - 2, True
            subtle = folded or (j >= f.start and (j in escaped or t[j] in _META))
            eol = t.find("\n", i)
            eol = n if eol < 0 else eol
            if subtle and any(c in t[i:eol] for c in "'\"`\\$"):
                uncertain = uncertain or "a `#` this reader and bash may read differently (a comment or not)"
            for mm in _FIELD.finditer(t, i, eol):
                decisions.setdefault(mm.start(), "keep")
            i = eol
            continue
        if ch in "<>" and t.startswith("(", i + 1):
            # a process substitution: a program may read its output as code (`sh <(…)`) — refused inside
            end_word(f, i)
            push("cmdsub", i + 2, "a process substitution, whose output a program may read as code")
            stack[-1].feeds_from_outer = ch == ">"
            i += 2
            continue
        if t.startswith("<<<", i):
            end_word(f, i)
            f.herestr = f.skip_word = True
            i += 3
            continue
        if ch == "<" and t.startswith("<<", i) and not t.startswith("<<<", i):
            end_word(f, i)
            j = i + 2
            strip = j < n and t[j] == "-"
            j += 1 if strip else 0
            while j < n and t[j] in _BLANK:
                j += 1
            k = j
            while k < n and t[k] not in _BLANK + "\n" + _META:
                k += 1
            raw = t[j:k]
            quoted = any(c in raw for c in "'\"\\")
            delim = raw.replace("'", "").replace('"', "").replace("\\", "")
            if delim:
                pending.append((delim, strip, quoted))
            i = k
            continue
        if ch == "\n":
            close_cmd(f, i)
            i += 1
            for delim, strip, quoted in pending:
                while i < n:
                    e = t.find("\n", i)
                    eol = n if e < 0 else e
                    line = t[i:eol]
                    if (line.lstrip("\t") if strip else line) == delim:
                        i = eol
                        break
                    for mm in _FIELD.finditer(t, i, eol):
                        if mm.group(1) in use:
                            decisions[mm.start()] = "a here-document"
                    if not quoted and _DIRECT_REF.search(line):
                        whole = whole or ("a row's variable is expanded inside a here-document whose delimiter is not "
                                          "quoted: the value would become part of the text an inner program reads")
                    i = eol + 1
            pending = []
            continue
        if ch in _BLANK:
            end_word(f, i)
        elif ch == "&" and (t.startswith(">", i + 1) or t[i - 1:i] in (">", "<", "|")):
            end_word(f, i)   # a redirection (`&>`, `>&`, `2>&1`) or the `&` of `|&`: no new command
        elif ch in ";&|()":
            close_cmd(f, i, pipe=ch == "|" and t[i + 1:i + 2] != "|" and t[i - 1:i] != "|")
            if ch == "(":
                f.depth += 1
            elif ch == ")":
                f.depth -= 1
        elif ch in "<>":
            end_word(f, i)
        elif f.wstart is None:
            f.wstart = i
        i += 1
    for f in reversed(stack):
        if plain(f):
            close_cmd(f, n)
    if len(stack) > 1 or pending:
        whole = whole or "its quotes, brackets or here-documents do not close where this reader can tell"
    return decisions, whole, exposed


def _refusal_text(name: str, why: str) -> str:
    v = f"{FIELD_VAR}{name}"
    if why in ("quotes", "a here-document"):
        return (f"the command has {{{name}}} inside {why}: write it bare — e.g. `wc -l {{{name}}}`, not "
                f"`wc -l \"{{{name}}}\"` — each row's value reaches the command as ONE word, already quoted (it is the "
                f"environment variable {v}). For an inner program, give it the value as data: a here-document with a "
                f"QUOTED delimiter that reads it from the environment (`python3 - <<'EOF'` … `os.environ[\"{v}\"]`; "
                f"`bash <<'EOF'` … `\"${v}\"`), or as an argument (`bash -c '… \"$1\" …' _ {{{name}}}`). Never hand a "
                "value to eval, sh -c or an interpreter as code.")
    return (f"the command has {{{name}}} {why}: a row's value must stay data. Write it as a bare word of an ordinary "
            f"command; for an inner program pass it as an argument (`bash -c '… \"$1\" …' _ {{{name}}}`), write it to "
            f"a file and pass the file, or read {v} from the environment there (a here-document with a quoted "
            "delimiter). Never hand a value to eval, sh -c, an interpreter's stdin or a wrapper's options as code.")


def substitute(template: str, row: Any, index: int, names: set[str] | None = None) -> str:
    """The template with this row's fields in: `{name}` for each name the batch's rows define (`names`; default: this
    row's own) becomes `"$HPCB_F_name"`, a reference to the environment variable the wrapper sets to the value
    (`row_values`, `task_script(fields=…)`) — the value itself never enters the command's text. Substituted only where
    `_template_decisions` is certain the reference is a bare word the outer shell treats as data; refused (BatchRefusal,
    saying how to write it) everywhere else. Escaped (`\\{x}`) or commented placeholders and any other brace text stay
    as written (`${HOME}`, `awk '{print $1}'`). The result is plain shell; GlobusRunner.submit brace-escapes it for
    ShellFunction's `cmd.format()`."""
    fields = row_fields(row, index)
    use = set(fields) if names is None else names
    decisions, whole, _exposed = _template_decisions(template, use)
    if whole is not None:
        raise BatchRefusal(f"the command cannot be checked safe: {whole}. Never hand a row's value to eval, sh -c or "
                           "an interpreter as code; pass it as a bare word, an argument, or read from the environment "
                           "in a here-document with a quoted delimiter.")

    def one(m: re.Match[str]) -> str:
        name = m.group(1)
        if name not in use:
            return m.group(0)
        d = decisions.get(m.start(), "keep")
        if d == "keep":
            return m.group(0)
        if d is not None:
            raise BatchRefusal(_refusal_text(name, d))
        if name not in fields:
            raise BatchRefusal(f"row {index} has no field {name!r}, which the command uses")
        return f'"${FIELD_VAR}{name}"'

    return _FIELD.sub(one, template)


def dash_rows(template: str, rows: list[Any], names: set[str]) -> list[int]:
    """The rows whose value for a placeholder that starts a word (with no `--` before it in its command) begins with
    `-`: a command may read it as an option. run_batch warns of them (a negative number as an option's argument is
    legitimate, so it never refuses)."""
    _d, _w, exposed = _template_decisions(template, names)
    if not exposed:
        return []
    return [i for i, r in enumerate(rows)
            if any(_text(v).startswith("-") for k, v in row_fields(r, i).items() if k in exposed)]


def row_values(row: Any, index: int, names: set[str]) -> dict[str, str]:
    """The values this row's task gets as HPCB_F_<name> (the names its batch's command uses)."""
    fields = row_fields(row, index)
    return {k: _text(fields[k]) for k in sorted(names) if k in fields}


def _field_exports(fields: dict[str, str] | None) -> str:
    """The shell lines that set HPCB_F_<name> to each value, carried base64-encoded (a value is data: no character of
    it is ever read as shell), its trailing newlines kept."""
    lines = []
    for name, value in sorted((fields or {}).items()):
        if not _IDENT.match(name):
            raise ValueError(f"invalid field name {name!r}")
        v = f"{FIELD_VAR}{name}"
        b64 = base64.b64encode(value.encode()).decode()
        lines.append(f"{v}=\"$(printf %s '{b64}' | base64 --decode; printf x)\"; {v}=\"${{{v}%x}}\"; export {v}")
    return "\n  ".join(lines)


def validate(command: Any, rows: Any, task_walltime_s: Any) -> tuple[str, list[Any], float, set[str]]:
    """The arguments of a new batch, checked: (command, rows, task_walltime_s, the field names substituted)."""
    if not isinstance(command, str) or not command.strip():
        raise BatchRefusal("command is required: the shell command each row runs, with {name} for the row's fields")
    if len(command) > MAX_COMMAND:
        raise BatchRefusal(f"command is {len(command):,} characters; at most {MAX_COMMAND:,}")
    if not isinstance(rows, list) or not rows:
        raise BatchRefusal("rows is required: a non-empty list of objects (or of plain values, bound as {row})")
    if len(rows) > MAX_ROWS:
        raise BatchRefusal(f"{len(rows):,} rows; at most {MAX_ROWS:,} in one batch")
    names: set[str] = {"index"}
    for i, r in enumerate(rows):
        if isinstance(r, dict):
            for k, v in r.items():
                if not isinstance(k, str) or not _IDENT.match(k):
                    raise BatchRefusal(f"row {i}: field name {k!r} is not an identifier ([A-Za-z_][A-Za-z0-9_]*)")
                if not isinstance(v, str | int | float | bool) and v is not None:
                    raise BatchRefusal(f"row {i}: field {k!r} must be a string, a number or a boolean")
                if "\x00" in _text(v):
                    raise BatchRefusal(f"row {i}: field {k!r} holds a NUL character, which no shell variable can")
            names |= set(r)
        elif isinstance(r, str | int | float | bool):
            if "\x00" in _text(r):
                raise BatchRefusal(f"row {i} holds a NUL character, which no shell variable can")
            names.add("row")
        else:
            raise BatchRefusal(f"row {i} is {type(r).__name__}: a row is an object or a plain value")
    try:
        wall = float(task_walltime_s)
    except (TypeError, ValueError):
        raise BatchRefusal("task_walltime_s is required: the most seconds one row may run") from None
    if not wall > 0:
        raise BatchRefusal("task_walltime_s must be more than 0 seconds")
    for i, r in enumerate(rows):
        substitute(command, r, i, names)   # a field some rows lack is refused here, before anything is recorded
    return command, rows, wall, names


def quoted_dir(path: str) -> str:
    """A results directory as a shell word: `$HOME/…` / `~/…` expand on the worker, the rest is quoted."""
    for prefix in ("$HOME/", "${HOME}/", "~/"):
        if path.startswith(prefix):
            return '"$HOME"' + shlex.quote("/" + path[len(prefix):])
    return shlex.quote(path)


def batch_dir(results_dir: str, batch_id: str) -> str:
    """The batch's own directory under its results_dir: every attempt, and its CANCELLED marker, live there — so two
    batches that share a results_dir never read each other's claims or markers."""
    return f"{results_dir.rstrip('/')}/{batch_id}"


def under_home(path: str) -> bool:
    return path.startswith(("$HOME", "${HOME}", "~/")) or bool(re.match(r"^/(home|Users|global/homes)/", path))


# ---- the wrapper -----------------------------------------------------------------------------------------------------

_WRAPPER = r"""umask 077
exec 3>&1 4>&2 2>/dev/null
@@SCRUB@@__hb_rd=@@RD@@
__hb_t="$__hb_rd/tasks/@@I@@"
__hb_a="$__hb_rd/tasks/@@I@@/attempt-@@N@@"
@@REMAINING@@
__hb_host=$(hostname 2>/dev/null)
__hb_out() {
  printf '@@MARK@@ {"index": @@I@@, "attempt": @@N@@, "job": "%s", "host": "%s", "workers": "%s"' \
    "$__hb_j" "$__hb_host" "${PARSL_WORKER_COUNT:-}" >&3
  printf ', "remaining_s": %s%s}\n' "${__hb_rem:-null}" "$1" >&3
}
__hb_fail() {
  __hb_out ', "rc": 1, "error_b64": "'"$(printf %s "$1" | base64 | tr -d '\n')"'"'
  exit 0
}
__hb_e=$(mkdir -p "$__hb_t" 2>&1) || __hb_fail "cannot create $__hb_t: $__hb_e"
__hb_free=$(df -Pk "$__hb_t" | awk 'NR==2{print $4}')
case "$__hb_free" in ''|*[!0-9]*) ;; *)
  if [ "$__hb_free" -lt @@MINKB@@ ]; then
    __hb_out ', "rc": @@NRC@@, "no_space": true, "free_kb": '"$__hb_free"; exit 0; fi;;
esac
if ! __hb_e=$(mkdir "$__hb_a" 2>&1); then
  [ -d "$__hb_a" ] && { __hb_out ', "duplicate": true'; exit 0; }
  __hb_fail "cannot claim $__hb_a: $__hb_e"
fi
if [ -e "$__hb_rd/@@CANCEL@@" ]; then
  echo @@CRC@@ > "$__hb_a/rc"; __hb_out ', "rc": @@CRC@@, "cancelled": true, "ran": false'; exit 0
fi
__hb_cpus=""; __hb_gids=""; __hb_lk=""; __hb_fd=20
@@CLAIM@@
__hb_oomc() {
  [ -r /sys/fs/cgroup/cgroup.controllers ] || return 0
  __hb_om=0; __hb_op=$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup 2>/dev/null)
  while [ -n "$__hb_op" ] && [ "$__hb_op" != / ]; do
    __hb_ov=$(awk '$1 == "oom_kill" {print $2}' "/sys/fs/cgroup$__hb_op/memory.events" 2>/dev/null)
    case "$__hb_ov" in ''|*[!0-9]*) ;; *) [ "$__hb_ov" -gt "$__hb_om" ] && __hb_om=$__hb_ov;; esac
    __hb_op=${__hb_op%/*}
  done
  echo "$__hb_om"
}
__hb_o0=$(__hb_oomc)
__hb_tok=@@TOKEN@@
__hb_nl=""; ps -o nlwp= -p $$ >/dev/null 2>&1 && __hb_nl="-o nlwp="   # procps tells threads; BSD ps does not
__hb_ps=""; ps -o pid= -p $$ >/dev/null 2>&1 && __hb_ps=1               # a node with no ps: /proc (`__hb_members`)
# The row's processes, one "pid kB threads comm" line each: its process group, every descendant of its shell (a child
# that left the group — coreutils `timeout`, setsid — included) and, on Linux, every process of this user carrying the
# row's token in its environment (one that was reparented). One `ps` snapshot.
__hb_members() {
  __hb_tp=""
  [ -d /proc/self ] && __hb_tp=$(grep -l -s -a -F "HPCB_ROW_TOKEN=$__hb_tok" /proc/[0-9]*/environ 2>/dev/null \
    | sed 's#^/proc/\([0-9][0-9]*\)/environ$#\1#' | tr '\n' ' ')
  if [ -n "$__hb_ps" ]; then
    ps -A -o pid= -o ppid= -o pgid= -o rss= $__hb_nl -o comm= 2>/dev/null \
      | awk -v g="$__hb_c" -v tp="$__hb_tp" -v nl="${__hb_nl:+1}" '
        BEGIN { n = split(tp, a, " "); for (i = 1; i <= n; i++) tok[a[i]] = 1 }
        $1 ~ /^[0-9]+$/ { k++; pid[k] = $1; pp[k] = $2; th[k] = (nl ? $5 : 0); cm[k] = (nl ? $6 : $5); rs[k] = $4
          if ($1 == g || $3 == g || ($1 in tok)) mem[$1] = 1 }
        END {
          do { more = 0
            for (i = 1; i <= k; i++) if (!(pid[i] in mem) && (pp[i] in mem)) { mem[pid[i]] = 1; more = 1 }
          } while (more)
          for (i = 1; i <= k; i++) if (pid[i] in mem) print pid[i], rs[i], th[i], cm[i]
        }'
  else   # a node with no `ps` (a minimal image): its tree and its token's processes, read from /proc
    __hb_tree
    awk -v p="$__hb_all $__hb_tp" 'BEGIN { n = split(p, P, " ")
      for (i = 1; i <= n; i++) { if (P[i] in seen) continue; seen[P[i]] = 1
        f = "/proc/" P[i] "/status"; nm = ""; th = 0; rs = 0
        while ((getline l < f) > 0) { split(l, x, " ")
          if (x[1] == "Name:") nm = x[2]; else if (x[1] == "Threads:") th = x[2]; else if (x[1] == "VmRSS:") rs = x[2] }
        close(f)
        if (nm != "") print P[i], rs, th, nm } }'
  fi
}
# The row's tree from the command's own shell, as pids in `__hb_all` (Linux: the children each process's MAIN thread
# started, /proc/<pid>/task/<pid>/children, read with the shell's builtins — no process started, no scan of every
# process, and one read per process however many threads it has: review round 1, a row of 6000 threads. A child
# another thread started is the full look's, through `ps`, and its token's.)
__hb_tree() {
  __hb_q=$__hb_c; __hb_all=""
  while [ -n "$__hb_q" ]; do
    __hb_n=""
    for __hb_x in $__hb_q; do
      __hb_all="$__hb_all $__hb_x"
      __hb_z=""; read -r __hb_z < "/proc/$__hb_x/task/$__hb_x/children"; __hb_n="$__hb_n $__hb_z"
    done
    case "$__hb_n" in *[0-9]*) __hb_q=$__hb_n;; *) __hb_q="";; esac
  done
}
# The row's memory now and its threads: Linux sums each process's Pss (/proc/<pid>/smaps_rollup: a page shared
# copy-on-write by a forked pool counts once, split among its sharers), elsewhere — or where that file is unreadable —
# its RSS, which counts a shared page once per process. The command's own shell (it waits for the command) is no
# thread of the row's. Then, on Linux, how many of its threads are RUNNABLE — state R in /proc/<pid>/task/<tid>/stat:
# running, or waiting for a CPU; an idle shell, `timeout` or a sleeping interpreter is not (the Anvil live test, F1)
# — or -1 where that cannot be read; and whether a process of it is `srun` (a step of the row's own: it runs where
# Slurm places it, not on the row's slot, and outside this watch — F3). "kB threads runnable srun", one line.
# The thread states are read for at most @@RCAP@@ threads of each process (review round 1: a row of thousands of
# threads — an idle pool — cost the watcher a quarter to half a CPU, and their paths in one awk argument passed Linux's
# 128 KiB cap, so the look printed nothing): a process's busy threads beyond them are not counted — a lower bound,
# which still sees an oversubscribed row's processes of few threads each (OpenMP, a pool of processes). The paths go
# to awk on its standard input, never in an argument.
__hb_sample() {
  __hb_ms=$(__hb_members)
  { printf '%s\n' "$__hb_ms"
    if [ -r /proc/self/stat ]; then
      while read -r __hb_x __hb_y; do
        [ -n "$__hb_x" ] || continue
        __hb_n=0
        for __hb_y in /proc/"$__hb_x"/task/[0-9]*; do
          __hb_n=$((__hb_n + 1)); [ "$__hb_n" -gt @@RCAP@@ ] && break
          printf '%s/stat\n' "$__hb_y"
        done
      done <<__HB_EOF
$__hb_ms
__HB_EOF
    fi; } | awk -v g="$__hb_c" '
    /^\// { lx = 1; if ((getline l < $0) > 0) { sub(/^.*\) /, "", l); if (substr(l, 1, 1) == "R") rn++ }
      close($0); next }
    NF >= 4 { m = $2; f = "/proc/" $1 "/smaps_rollup"
      while ((getline l < f) > 0) if (l ~ /^Pss:/) { split(l, x, " "); m = x[2] }
      close(f); mem += m
      if (!($1 == g && $4 ~ /(^|\/)-?(ba|da|k)?sh$/)) thr += $3
      if ($4 ~ /(^|\/)srun$/) sr = 1 }
    END { printf "%d %d %d %d\n", mem, thr, (lx ? rn : -1), sr }'
}
# A quick look (Linux; the fast looks between the full ones, F2): the memory of the row's tree alone (`__hb_tree`), read
# by one awk — no scan of every process, no environ read (a look every 0.2 s must cost next to nothing). A process that
# left the tree (setsid, reparented) is the full look's, once a second.
__hb_quick() {
  __hb_tree
  awk -v p="$__hb_all" 'BEGIN { n = split(p, P, " ")
    for (i = 1; i <= n; i++) { m = 0; f = "/proc/" P[i] "/smaps_rollup"
      while ((getline l < f) > 0) if (l ~ /^Pss:/) { split(l, x, " "); m = x[2] }
      close(f)
      if (!m) { f = "/proc/" P[i] "/status"
        while ((getline l < f) > 0) if (l ~ /^VmRSS:/) { split(l, x, " "); m = x[2] }
        close(f) }
      mem += m }
    printf "%d\n", mem }'
}
# A signal to the row: its process group and every process __hb_members finds (the ones killed are the ones measured).
# The members are listed BEFORE the group is signalled: listed after, the group's signal had often ended the row's
# shell already, and a child that left the group was reparented out of the tree — off Linux, where no token finds it,
# it outlived the kill (macOS, 2026-11-11; the watcher's own TERM is the other half, below).
__hb_kill() {
  __hb_kl=$(__hb_members | awk '{print $1}')
  kill -"$1" -- "-$__hb_c" 2>/dev/null
  for __hb_x in $__hb_kl; do kill -"$1" "$__hb_x" 2>/dev/null; done
}
__hb_t0=$(printf %s "${EPOCHREALTIME:-}" | tr , .)
__hb_start=$(date +%s)
[ -n "$__hb_t0" ] || __hb_t0=$__hb_start
printf '{"index": @@I@@, "attempt": @@N@@, "job": "%s", "host": "%s", "start": %s, "remaining_s": %s}\n' \
  "$__hb_j" "$__hb_host" "$__hb_start" "${__hb_rem:-null}" > "$__hb_a/meta.json"
__hb_f="${TMPDIR:-/tmp}/hpcb-$$-@@I@@-@@N@@"
rm -f "$__hb_f.o" "$__hb_f.e" "$__hb_f.t" "$__hb_f.u" "$__hb_f.p" "$__hb_f.q" "$__hb_f.go"
mkfifo "$__hb_f.o" "$__hb_f.e" "$__hb_f.t" "$__hb_f.u" "$__hb_f.p" "$__hb_f.q"
tail -c @@TAIL@@ < "$__hb_f.t" > "$__hb_a/.stdout.tail" 3>&- 4>&- &
__hb_p1=$!
{ head -c @@CAP@@ > "$__hb_a/stdout"; wc -c | tr -d ' ' > "$__hb_a/.stdout.dropped"; } \
  < "$__hb_f.p" > /dev/null 3>&- 4>&- &
__hb_p2=$!
tail -c @@ETAIL@@ < "$__hb_f.u" > "$__hb_a/.stderr.tail" 3>&- 4>&- &
__hb_p3=$!
{ head -c @@CAP@@ > "$__hb_a/stderr"; wc -c | tr -d ' ' > "$__hb_a/.stderr.dropped"; } \
  < "$__hb_f.q" > /dev/null 3>&- 4>&- &
__hb_p4=$!
tee "$__hb_f.t" < "$__hb_f.o" > "$__hb_f.p" 3>&- 4>&- &
__hb_t1=$!
tee "$__hb_f.u" < "$__hb_f.e" > "$__hb_f.q" 3>&- 4>&- &
__hb_t2=$!
times > "$__hb_a/.times0"
set -m
(
  export HPCB_ROW_INDEX=@@I@@ HPCB_ATTEMPT=@@N@@ HPCB_TASK_DIR="$__hb_a" HPCB_ROW_TOKEN="$__hb_tok"
  @@SESSION@@
@@RESCRUB@@@@ENV@@
  @@SLOTENV@@
  @@FIELDS@@
  @@PIN@@
  (env -u OMP_NUM_THREADS -u OMP_THREAD_LIMIT nproc || getconf _NPROCESSORS_ONLN) 2>/dev/null | head -n 1 \
    > "$__hb_a/.nproc"
  : > "$__hb_f.go" 2>/dev/null   # the user's command starts now: its young window counts from here (node-local)
  eval "$(printf %s @@B64@@ | base64 --decode)"
) > "$__hb_f.o" 2> "$__hb_f.e" < /dev/null 3>&- 4>&- &
__hb_c=$!
set +m
@@CLAIMED@@
# The watcher: the deadline, the cancel marker and the row's use, every @@POLL@@ s — every @@FAST@@ s while a row with a
# memory limit is young (its first @@YOUNG@@ looks) or grew, since the last look, by @@GROWKB@@ kB a second or more
# toward its limit (the Anvil live test, F2: a row allocating 2 GB at once peaked at 2 GB on a 1 GB slot before the
# 1 s look saw it). The fast looks are quick (`__hb_quick`; one in @@FASTN@@ is full) and need a node whose /proc lists
# each task's children (Linux); elsewhere, or where `sleep` takes no fraction, the looks stay a second apart. A burst
# within one look can still pass the limit.
# - The young window counts from the user's command, not from the watcher: a slow env activation never eats it (review
#   round 1) — the row marks its start node-locally (`$__hb_f.go`).
# - Growth is judged against the last look of the same kind, per second: a quick look sees the row's tree, a full one
#   more (a reparented process, the group), so the two never read as growth between them.
# - The runnable-thread counts (F1) stay in the watcher, and go to the results directory every @@FLUSH@@ looks and when
#   the watch ends — its end, the command's, or the wrapper's TERM: never a write a look (review round 1: GPFS on
#   Anvil, ~127 metadata writes a second for a full node). Its sleeps are waited on, so a TERM is taken at once.
(
  __hb_dl=$((__hb_start + @@WALL@@))
  __hb_pk=0; __hb_th=0; __hb_ns=0; __hb_no=0; __hb_lw=0; __hb_sr=0; __hb_fq=0
  __hb_u=0; __hb_pq=""; __hb_uq=0; __hb_pf=""; __hb_uf=0
  __hb_fs=""; __hb_yn=0
  if [ -n "@@MEMKB@@" ] && [ -r "/proc/$__hb_c/task/$__hb_c/children" ]; then __hb_fs=@@FAST@@; __hb_yn=@@YOUNG@@; fi
  __hb_flush() { [ "$__hb_ns" -gt 0 ] && [ "$__hb_ns" != "$__hb_lw" ] && echo "$__hb_ns $__hb_no" > "$__hb_a/.rq"
    __hb_lw=$__hb_ns; }
  trap '__hb_flush; exit 0' TERM
  __hb_nx=${__hb_fs:-@@POLL@@}
  while :; do
    __hb_du=@@FASTN@@; [ "$__hb_nx" = "$__hb_fs" ] && __hb_du=1
    sleep "$__hb_nx" & wait $! || { __hb_fs=""; __hb_du=@@FASTN@@; sleep @@POLL@@ & wait $!; }
    __hb_u=$((__hb_u + __hb_du))
    if [ -e "$__hb_rd/@@CANCEL@@" ]; then echo cancelled > "$__hb_a/.why"; break; fi
    if [ "${EPOCHSECONDS:-$(date +%s)}" -ge "$__hb_dl" ]; then echo timeout > "$__hb_a/.why"; break; fi
    kill -0 "$__hb_c" || { __hb_flush; exit 0; }
    __hb_fq=$((__hb_fq + 1))
    if [ "$__hb_du" = 1 ] && [ $((__hb_fq % @@FASTN@@)) != 0 ]; then
      __hb_kd=q; set -- $(__hb_quick) -1 -1 -1
    else
      __hb_kd=f; set -- $(__hb_sample)
    fi
    __hb_r=${1:-0}; __hb_t=${2:-0}; __hb_rn=${3:--1}; __hb_su=${4:-0}
    case "$__hb_r" in ''|*[!0-9]*) __hb_r=0;; esac
    case "$__hb_t" in ''|*[!0-9]*) __hb_t=0;; esac
    case "$__hb_rn" in ''|*[!0-9]*) __hb_rn=-1;; esac
    if [ "$__hb_r" -gt "$__hb_pk" ]; then __hb_pk=$__hb_r; echo "$__hb_pk" > "$__hb_a/.peak"; fi
    if [ "$__hb_t" -gt "$__hb_th" ]; then __hb_th=$__hb_t; echo "$__hb_th" > "$__hb_a/.threads"; fi
    # a sized row's runnable threads against its cores (F1): how many looks saw them, and how many saw more
    if [ -n "@@KR@@" ] && [ "$__hb_rn" -ge 0 ]; then
      __hb_ns=$((__hb_ns + 1)); [ "$__hb_rn" -gt 0@@KR@@ ] && __hb_no=$((__hb_no + 1))
      [ $((__hb_ns - __hb_lw)) -ge @@FLUSH@@ ] && __hb_flush
    fi
    if [ "$__hb_su" = 1 ] && [ "$__hb_sr" = 0 ]; then __hb_sr=1; : > "$__hb_a/.srun"; fi
    if [ -n "@@MEMKB@@" ] && [ "$__hb_r" -gt "0@@MEMKB@@" ]; then echo memory > "$__hb_a/.why"; break; fi
    if [ "$__hb_kd" = q ]; then __hb_p=$__hb_pq; __hb_pu=$__hb_uq; __hb_pq=$__hb_r; __hb_uq=$__hb_u
    else __hb_p=$__hb_pf; __hb_pu=$__hb_uf; __hb_pf=$__hb_r; __hb_uf=$__hb_u; fi
    __hb_nx=@@POLL@@
    if [ -n "$__hb_fs" ]; then
      if [ "$__hb_yn" -gt 0 ]; then [ -e "$__hb_f.go" ] && __hb_yn=$((__hb_yn - 1)); __hb_nx=$__hb_fs
      elif [ -n "$__hb_p" ] && [ $(( (__hb_r - __hb_p) * @@FASTN@@ )) -ge $(( @@GROWKB@@ * (__hb_u - __hb_pu) )) ]
      then __hb_nx=$__hb_fs; fi
    fi
  done
  # A kill decided is carried out: the wrapper TERMs this watcher once the row's shell ends — which this kill causes,
  # often before its last signal is sent (a child that left the group then outlived it, off Linux). Ignored from here;
  # the watch ends by itself, its grace loop over at once with the shell gone.
  trap '' TERM
  __hb_flush
  __hb_kill TERM
  __hb_k=0
  while [ "$__hb_k" -lt @@GRACE@@ ] && kill -0 "$__hb_c"; do sleep 1; __hb_k=$((__hb_k + 1)); done
  __hb_kill KILL
) > /dev/null 3>&- 4>&- &
__hb_w=$!
wait "$__hb_c"
__hb_rc=$?
times > "$__hb_a/.times1"
kill "$__hb_w"
__hb_kill TERM
( sleep @@GRACE@@; __hb_kill KILL; sleep @@RGRACE@@; kill "$__hb_t1" "$__hb_t2"; sleep @@RGRACE@@
  kill "$__hb_p1" "$__hb_p2" "$__hb_p3" "$__hb_p4" ) > /dev/null 3>&- 4>&- &
__hb_g=$!
wait "$__hb_t1" "$__hb_t2" "$__hb_p1" "$__hb_p2" "$__hb_p3" "$__hb_p4"
kill "$__hb_g"
wait "$__hb_w"   # the watcher's TERM wrote its counts (`.rq`): at once, or after its kill grace's current second (a
                 # watcher killing the row ignores the TERM and ends by itself: that second, then its last kill)
[ -s "$__hb_a/.stdout.tail" ] || tail -c @@TAIL@@ "$__hb_a/stdout" > "$__hb_a/.stdout.tail"
[ -s "$__hb_a/.stderr.tail" ] || tail -c @@ETAIL@@ "$__hb_a/stderr" > "$__hb_a/.stderr.tail"
rm -f "$__hb_f.o" "$__hb_f.e" "$__hb_f.t" "$__hb_f.u" "$__hb_f.p" "$__hb_f.q" "$__hb_f.go"
__hb_why=$(cat "$__hb_a/.why")
case "$__hb_why" in timeout) __hb_rc=@@TRC@@;; cancelled) __hb_rc=@@CRC@@;; memory) __hb_rc=@@MRC@@;; esac
echo "$__hb_rc" > "$__hb_a/rc"
__hb_t1=$(printf %s "${EPOCHREALTIME:-}" | tr , .)
[ -n "$__hb_t1" ] || __hb_t1=$(date +%s)
__hb_wl=$(LC_ALL=C awk -v a="$__hb_t0" -v b="$__hb_t1" 'BEGIN {printf "%.3f", b - a}')
# the row's CPU-seconds: what the command's shell and everything it waited for used (`times`' children line, in this
# shell, before and after the wait) — an `exec` in the row or its own EXIT trap cannot lose it
__hb_cs=$(LC_ALL=C awk 'FNR == 2 {for (i = 1; i <= NF; i++) if (split($i, p, "m") == 2) s[FILENAME] += p[1] * 60 + p[2]}
  END {if ((ARGV[2] in s) && (ARGV[1] in s)) printf "%.3f", s[ARGV[2]] - s[ARGV[1]]}' \
  "$__hb_a/.times0" "$__hb_a/.times1" 2>/dev/null)
__hb_pk=$(cat "$__hb_a/.peak" 2>/dev/null); __hb_th=$(cat "$__hb_a/.threads" 2>/dev/null)
__hb_np=$(cat "$__hb_a/.nproc" 2>/dev/null)
__hb_rq=$(cat "$__hb_a/.rq" 2>/dev/null); __hb_rs=${__hb_rq% *}; __hb_ro=${__hb_rq#* }
__hb_su=false; [ -f "$__hb_a/.srun" ] && __hb_su=true
__hb_o1=$(__hb_oomc); __hb_oom=""
case "$__hb_o0$__hb_o1" in ''|*[!0-9]*) ;; *) __hb_oom=$((__hb_o1 - __hb_o0));; esac
for __hb_v in __hb_pk __hb_th __hb_np __hb_oom __hb_rs __hb_ro; do
  eval "case \"\$$__hb_v\" in ''|*[!0-9]*) $__hb_v=null;; esac"
done
case "$__hb_wl" in ''|*[!0-9.]*) __hb_wl=null;; esac
case "$__hb_cs" in ''|*[!0-9.]*) __hb_cs=null;; esac
# a killed row's processes die unreaped by this shell (reparented, reaped elsewhere): `times` lost their CPU, so its
# number is no evidence — null, never a near-zero that would read as 1 CPU (review R2-G)
case "$__hb_why" in memory|timeout|cancelled) __hb_cs=null;; esac
[ "$__hb_pk" = null ] && __hb_pk=0
[ "$__hb_th" = 0 ] && __hb_th=null
__hb_pn=false; [ -f "$__hb_a/.pinned" ] && __hb_pn=true
@@RELEASE@@
@@REMAINING@@
__hb_ob=$(wc -c < "$__hb_a/stdout" | tr -d ' ')
__hb_od=$(cat "$__hb_a/.stdout.dropped")
case "$__hb_od" in ''|*[!0-9]*) __hb_od=0;; esac
__hb_tr=false; [ "$__hb_od" -gt 0 ] && __hb_tr=true
__hb_tl=$(base64 < "$__hb_a/.stdout.tail" | tr -d '\n')
__hb_el=$(base64 < "$__hb_a/.stderr.tail" | tr -d '\n')
__hb_r=", \"rc\": $__hb_rc, \"started\": $__hb_start, \"ended\": $(date +%s)"
__hb_r="$__hb_r, \"stdout_path\": \"$__hb_a/stdout\", \"stdout_bytes\": ${__hb_ob:-0}"
__hb_r="$__hb_r, \"stdout_dropped\": $__hb_od, \"truncated\": $__hb_tr, \"why\": \"$__hb_why\""
__hb_r="$__hb_r, \"tail_b64\": \"$__hb_tl\", \"stderr_tail_b64\": \"$__hb_el\""
__hb_r="$__hb_r, \"cpus\": \"$__hb_cpus\", \"gpu_ids\": \"$__hb_gids\", \"pinned\": $__hb_pn"
__hb_r="$__hb_r, \"peak_rss_kb\": $__hb_pk, \"cpu_s\": $__hb_cs, \"wall_s\": $__hb_wl, \"nproc\": $__hb_np"
__hb_r="$__hb_r, \"threads\": $__hb_th, \"oom_kills\": $__hb_oom"
__hb_r="$__hb_r, \"r_samples\": $__hb_rs, \"r_over\": $__hb_ro, \"srun\": $__hb_su"
# block environments: the row's env refused it before its command (gone from its root, another architecture, the
# user's line failed) — it ran nothing; the mark is the activation's own line, believed only with THIS attempt's nonce
# (review N12: a row that writes the file itself ran, and is reported as a row that ran)
if [ -f "$__hb_a/.env_refused" ] && grep -q "^@@REFUSED@@ @@ENONCE@@ " "$__hb_a/.env_refused" 2>/dev/null; then
  __hb_r="$__hb_r, \"env_refused_b64\": \"$(head -c 400 "$__hb_a/.env_refused" | base64 | tr -d '\n')\", \"ran\": false"
fi
__hb_out "$__hb_r"
exit 0
"""

# A row's slot (batch row sizing): its CPUs — and GPUs — claimed on the node with one lock per device under
# ${TMPDIR:-/tmp}/hpcb-slots-<uid>-<job>-<token>/: an aligned slot first (the next k CPUs of the block's measured order,
# SMT siblings adjacent), else any k free CPUs (rows of other sizes share the block). With `flock` the lock is an open
# file the row's processes inherit, so it is let go when the last of them exits (a killed wrapper included); without it,
# a directory naming the wrapper's and the command's pids, taken over once both are gone. A row that finds no free slot
# within its wait runs nothing (`slot_busy`, NO_SLOT_RC) and goes back to the backlog.
_CLAIM = r"""__hb_jn=$(printf %s "${__hb_j:-nojob}" | tr -c 'A-Za-z0-9._-' _)
__hb_L="${TMPDIR:-/tmp}/hpcb-slots-$(id -u)-${__hb_jn}@@SLOTTOK@@"
__hb_unsafe=""; __hb_unmade=""
# the lock directory is this user's alone: its name carries the block's random token (the server's, never on disk
# before the first row makes it: another user cannot make it first), made here with mode 700, or — made by an earlier
# row — a real directory (no symlink) this user owns, mode 700; anything else there, the row runs nothing. A directory
# that could not be made (nothing at the path: a full or read-only /tmp, no permission) is said as such.
if ! __hb_e=$(mkdir -m 700 "$__hb_L" 2>&1); then
  if [ ! -e "$__hb_L" ] && [ ! -L "$__hb_L" ]; then
    __hb_unmade=$(printf %s "$__hb_e" | tr '\n' ' ')
  elif [ -L "$__hb_L" ] || [ ! -d "$__hb_L" ] || [ ! -O "$__hb_L" ]; then
    __hb_unsafe="it is not a directory of this user's"
  else
    case "$(ls -ld "$__hb_L" 2>/dev/null)" in drwx------*) ;; *) __hb_unsafe="its mode is not 700";; esac
  fi
fi
__hb_refuse() {
  echo @@URC@@ > "$__hb_a/rc"
  if [ -n "$__hb_unmade" ]; then
    __hb_x="the slot lock directory $__hb_L could not be made ($__hb_unmade)"
  else
    __hb_x="the slot lock directory $__hb_L is not private to this user: $__hb_unsafe (another user may have made it)"
  fi
  __hb_x=$(printf '%s; nothing ran' "$__hb_x" | base64 | tr -d '\n')
  __hb_out ', "rc": @@URC@@, "why": "lock_dir", "ran": false, "error_b64": "'"$__hb_x"'"'
  exit 0
}
[ -n "$__hb_unsafe$__hb_unmade" ] && __hb_refuse
__hb_fl=""; command -v flock >/dev/null 2>&1 && __hb_fl=1
__hb_take() {
  if [ -n "$__hb_fl" ]; then
    __hb_lf="$__hb_L/$1-$2.lock"
    if [ -L "$__hb_lf" ]; then __hb_unsafe="$__hb_lf is a symlink"; __hb_free; __hb_refuse; fi
    eval "exec $__hb_fd<>\"\$__hb_lf\"" 2>/dev/null || return 1   # read-write: never truncates what it opens
    if flock -n "$__hb_fd" 2>/dev/null; then __hb_lk="$__hb_lk $__hb_fd"; __hb_fd=$((__hb_fd + 1)); return 0; fi
    eval "exec $__hb_fd>&-"; return 1
  fi
  # a directory claim names the row's wrapper (and, once it runs, its command): stale only when every pid it names is
  # gone — the wrapper holds its claim until its release, after the command is gone (review R2-F)
  __hb_ld="$__hb_L/$1-$2.d"
  if mkdir "$__hb_ld" 2>/dev/null; then echo $$ > "$__hb_ld/pid"; __hb_lk="$__hb_lk $__hb_ld"; return 0; fi
  __hb_lp=$(cat "$__hb_ld/pid" 2>/dev/null); __hb_live=""
  for __hb_y in $__hb_lp; do kill -0 "$__hb_y" 2>/dev/null && __hb_live=1; done
  if [ -n "$__hb_lp" ] && [ -z "$__hb_live" ] && mv "$__hb_ld" "$__hb_ld.$$" 2>/dev/null; then
    # what was moved must be the claim judged dead: another row may have taken it over in between (best effort:
    # put it back when nothing took its place; the slot is busy either way)
    if [ "$(cat "$__hb_ld.$$/pid" 2>/dev/null)" != "$__hb_lp" ]; then
      [ -e "$__hb_ld" ] || mv "$__hb_ld.$$" "$__hb_ld" 2>/dev/null
      return 1
    fi
    rm -rf "$__hb_ld.$$"
    if mkdir "$__hb_ld" 2>/dev/null; then echo $$ > "$__hb_ld/pid"; __hb_lk="$__hb_lk $__hb_ld"; return 0; fi
  fi
  return 1
}
__hb_gone() {   # an abort (the CANCELLED marker) while the row waited for its slot: it runs nothing
  if [ -e "$__hb_rd/@@CANCEL@@" ]; then
    __hb_free
    echo @@CRC@@ > "$__hb_a/rc"; __hb_out ', "rc": @@CRC@@, "cancelled": true, "ran": false'; exit 0
  fi
}
__hb_free() {   # a directory claim goes only while it is still this row's (its pid file names this wrapper first)
  for __hb_x in $__hb_lk; do
    case "$__hb_x" in
      /*) __hb_y=""; read -r __hb_y __hb_rest < "$__hb_x/pid"; [ "$__hb_y" = "$$" ] && rm -rf "$__hb_x";;
      *) eval "exec $__hb_x>&-";;
    esac
  done
  __hb_lk=""; __hb_fd=20
}
__hb_slots() {   # an aligned slot: the next k CPUs of the measured order, all free (siblings stay together)
  set -- @@CPUIDS@@
  while [ $# -ge @@K@@ ]; do
    __hb_cpus=""; __hb_ok=1; __hb_q=0
    while [ "$__hb_q" -lt @@K@@ ]; do
      if [ -n "$__hb_ok" ] && __hb_take cpu "$1"; then __hb_cpus="${__hb_cpus:+$__hb_cpus,}$1"; else __hb_ok=""; fi
      shift; __hb_q=$((__hb_q + 1))
    done
    [ -n "$__hb_ok" ] && return 0
    __hb_free
  done
  return 1
}
__hb_any() {   # else any k free CPUs (rows of other sizes on the block left no aligned slot)
  __hb_cpus=""; __hb_n=0
  for __hb_i in @@CPUIDS@@; do
    [ "$__hb_n" -ge @@K@@ ] && break
    __hb_take cpu "$__hb_i" && { __hb_cpus="${__hb_cpus:+$__hb_cpus,}$__hb_i"; __hb_n=$((__hb_n + 1)); }
  done
  [ "$__hb_n" -ge @@K@@ ] && return 0
  __hb_free; return 1
}
__hb_cw=$(( $(date +%s) + @@CWAIT@@ ))
while :; do
  __hb_gone
  __hb_gids=""; __hb_ng=0
  if __hb_slots || __hb_any; then
    for __hb_i in @@GPUIDS@@; do
      [ "$__hb_ng" -ge @@G@@ ] && break
      __hb_take gpu "$__hb_i" && { __hb_gids="${__hb_gids:+$__hb_gids,}$__hb_i"; __hb_ng=$((__hb_ng + 1)); }
    done
    [ "$__hb_ng" -ge @@G@@ ] && break
  fi
  __hb_free
  [ -n "$__hb_unsafe" ] && __hb_refuse
  if [ "$(date +%s)" -ge "$__hb_cw" ]; then
    echo @@BRC@@ > "$__hb_a/rc"; __hb_out ', "rc": @@BRC@@, "slot_busy": true, "ran": false'; exit 0
  fi
  sleep 1
done
__hb_gone"""

# Once the command runs, the claim is ITS too: a directory claim names the wrapper and the command (stale only when both
# are gone: a killed wrapper leaves its command holding the slot), and the wrapper lets go of its own copies of the lock
# files — the command's processes (and the stream readers, until its streams close) hold them, while the watcher and
# the cleanup, started after this, never do (a `sleep` of theirs would hold the slot past the row).
_CLAIMED = r"""for __hb_x in $__hb_lk; do
  case "$__hb_x" in /*) echo "$$ $__hb_c" > "$__hb_x/pid";; *) eval "exec $__hb_x>&-";; esac
done"""

# Pinned to the claimed CPUs (taskset on the command's own shell: every process it starts inherits the mask)
_PIN = r"""__hb_self=${BASHPID:-}
  [ -z "$__hb_self" ] && [ -r /proc/self/stat ] && read -r __hb_self __hb_rest < /proc/self/stat
  [ -z "$__hb_self" ] && __hb_self=$(sh -c 'echo $PPID')
  if command -v taskset >/dev/null 2>&1 && taskset -cp "$__hb_cpus" "$__hb_self" >/dev/null 2>&1; then
    : > "$__hb_a/.pinned"
  fi"""


@dataclass(frozen=True)
class Slot:
    """What one row holds of its block (batch row sizing): `cores` CPUs claimed from `cpu_ids` (the block's measured
    CPUs, SMT siblings adjacent), `gpus` of `gpu_ids` (made visible through `gpu_kind`'s variable), killed past
    `memory_mb`; `pin` runs it under taskset on its CPUs; `claim_wait_s` how long it waits for a free slot."""

    cores: int
    cpu_ids: tuple[int, ...]
    gpus: int = 0
    gpu_ids: tuple[str, ...] = ()
    gpu_kind: str | None = None
    memory_mb: int | None = None
    pin: bool = True
    claim_wait_s: int = CLAIM_WAIT_S
    token: str = ""   # the block's slot token (Ledger.slot_token): in the node lock directory's name, unguessable


# The variables that pick a row's GPUs, by the block's GPU kind; a kind not known gets them all (the runtime is unknown:
# each reads its own).
_GPU_VARS = {"cuda": ("CUDA_VISIBLE_DEVICES",), "rocm": ("ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES"),
             "ze": ("ZE_AFFINITY_MASK",),
             None: ("CUDA_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES", "ZE_AFFINITY_MASK",
                    "GPU_DEVICE_ORDINAL")}
# The kinds whose runtime documents an EMPTY value as "no device": only there does a 0-GPU row get every GPU hidden.
# Elsewhere it is not restricted, and status says so (`gpu_note`).
GPU_HIDE_KINDS = frozenset({"cuda"})
_THREAD_VARS = ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS",
                "PYTHON_CPU_COUNT", "SLURM_CPUS_PER_TASK", "SRUN_CPUS_PER_TASK")


# A row's own `srun` (the Anvil live test, F3) inherits the block job's and the worker launcher step's Slurm variables,
# two of which break it on Slurm 23.11+: SLURM_TRES_PER_TASK — the job's `cpu=<the block's CPUs>`, which srun reads as
# --tres-per-task — disagreeing with the row's SLURM_CPUS_PER_TASK ("cpus-per-task set by two different environment
# variables"), and the launcher step's SLURM_CPU_BIND* — a mask_cpu of the block's CPUs, outside any step the row starts
# ("CPU binding outside of job step allocation"). The cpu= part is made the row's cores and the rest kept (a GPU per
# task stays the step's), only where the job set it: Slurm before 23.11 sets none, and none is made up. No binding is
# inherited: Slurm binds the step as it binds any. The step then runs on CPUs Slurm picks within the block, NOT on the
# row's slot (a step over the job's CPUs pinned to the row's would need srun's own options rewritten — documented, and
# the result says when a row ran one: `srun`).
_SRUN_ENV = r"""unset SLURM_CPU_BIND SLURM_CPU_BIND_LIST SLURM_CPU_BIND_TYPE SLURM_CPU_BIND_VERBOSE
  if [ -n "${SLURM_TRES_PER_TASK+x}" ]; then
    __hb_x=",$SLURM_TRES_PER_TASK,"
    while :; do
      case "$__hb_x" in
        (*,cpu[=:]*) __hb_y=${__hb_x#*,cpu[=:]}; __hb_x="${__hb_x%%,cpu[=:]*},${__hb_y#*,}";;
        (*) break;;
      esac
    done
    __hb_x=${__hb_x#,}; __hb_x=${__hb_x%,}
    export SLURM_TRES_PER_TASK="cpu=@@K@@${__hb_x:+,$__hb_x}"
    unset __hb_x __hb_y
  fi"""


def _slot_env(slot: Slot) -> str:
    """The row's environment, set AFTER the session's (overriding it): its claimed CPUs, every thread count its
    libraries read = its cores, a nested `srun` that shares the pool's step (SLURM_OVERLAP), asks for its cores and can
    run on Slurm 23.11+ (`_SRUN_ENV`), and — on a block with GPUs — its own GPUs only (none for a CPU row)."""
    k = int(slot.cores)
    parts = ['export HPCB_SLOT_CPUS="$__hb_cpus" HPCB_SLOT_GPUS="$__hb_gids"']
    parts.append("export " + " ".join(f"{v}={k}" for v in _THREAD_VARS) + " SLURM_OVERLAP=1")
    parts.append(_SRUN_ENV.replace("@@K@@", str(k)))
    kind = slot.gpu_kind if slot.gpu_kind in _GPU_VARS else None
    if slot.gpu_ids and slot.gpus > 0:
        parts.append("export " + " ".join(f'{v}="$__hb_gids"' for v in _GPU_VARS[kind]))
    elif slot.gpu_ids and kind in GPU_HIDE_KINDS:   # a CPU row on a GPU block: none of its GPUs
        parts.append("export " + " ".join(f'{v}=""' for v in _GPU_VARS[kind]))
    return "\n  ".join(parts)


def task_script(command: str, *, results_dir: str, index: int, attempt: int, task_walltime_s: float,
                session: session_shell.Session | None = None, cap_bytes: int = OUTPUT_CAP_BYTES,
                guard: session_shell.Guard | None = None, min_free_mb: int = MIN_FREE_MB,
                fields: dict[str, str] | None = None, slot: Slot | None = None, env_sh: str | None = None,
                env_nonce: str | None = None) -> str:
    """The script one batch task runs on the worker (see the module doc). `results_dir`: the batch's OWN directory
    (`batch_dir`). `session`: the cwd/env it replays READ-ONLY (never written back). `guard`: the wrong-block guard,
    refusing (exit 86) before anything is claimed. `fields`: the row's values, set as HPCB_F_<name> after the session's
    env (`row_values`). `slot` (batch row sizing): the CPUs, GPUs and memory the row holds — claimed on the node,
    pinned, its libraries sized, killed past its memory; None: an unsized row (a worker, nothing claimed). `env_sh`
    (block environments: envs.activation_sh): the batch's env, activated after the session's env and BEFORE the slot's
    (a module's own OMP_NUM_THREADS cannot widen the row); a refusal there ends the row before its command, with its
    `.env_refused` mark (`ran: false`) — believed only when it carries `env_nonce`, the activation's own (review N12;
    read from `env_sh` when not given)."""
    replay = ""
    if session is not None:
        sd = session.quoted_state_dir()
        replay = (f'__hb_cwd=$(cat {sd}/.cwd 2>/dev/null); [ -n "$__hb_cwd" ] && cd "$__hb_cwd"; '
                  f"[ -f {sd}/.env ] && . {sd}/.env")
    env = ""
    if env_sh:
        env = "\n".join("  " + ln for ln in ['__hb_env_mark="$__hb_a/.env_refused"', *env_sh.rstrip("\n").split("\n")])
        if env_nonce is None and (m := re.search(env_mod.REFUSED + r" ([0-9a-f]{16,64}) ", env_sh)):
            env_nonce = m.group(1)
    enonce = env_nonce if env_nonce and re.fullmatch(r"[0-9a-f]{16,64}", env_nonce) else "none"
    b64 = shlex.quote(base64.b64encode(command.encode()).decode())
    if slot is not None:
        cpu_ids = " ".join(str(int(i)) for i in slot.cpu_ids) or "0"
        gpu_ids = " ".join(shlex.quote(str(g)) for g in slot.gpu_ids if re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", str(g)))
        claim = (_CLAIM.replace("@@CPUIDS@@", cpu_ids).replace("@@GPUIDS@@", gpu_ids or ":")
                 .replace("@@K@@", str(max(1, int(slot.cores)))).replace("@@G@@", str(max(0, int(slot.gpus))))
                 .replace("@@CWAIT@@", str(max(0, int(slot.claim_wait_s)))).replace("@@BRC@@", str(NO_SLOT_RC))
                 .replace("@@URC@@", str(LOCK_DIR_RC))
                 .replace("@@SLOTTOK@@", f"-{slot.token}" if re.fullmatch(r"[0-9a-f]{8,64}", slot.token) else ""))
        slot_env, pin = _slot_env(slot), (_PIN if slot.pin else ":")
        claimed, release = _CLAIMED, "__hb_free"
        memkb = str(int(slot.memory_mb) * 1024) if slot.memory_mb else ""
        kr = str(max(1, int(slot.cores)))
    else:
        claim, slot_env, pin, claimed, release, memkb, kr = ":", ":", ":", ":", ":", "", ""
    grow = max(int(memkb) // WATCH_GROW_SHARE, 16 * 1024) if memkb else 0
    body = (_WRAPPER.replace("@@CLAIM@@", claim).replace("@@CLAIMED@@", claimed).replace("@@RELEASE@@", release)
            .replace("@@SLOTENV@@", slot_env).replace("@@PIN@@", pin).replace("@@MEMKB@@", memkb)
            .replace("@@KR@@", kr).replace("@@FAST@@", f"{WATCH_FAST_S:g}").replace("@@YOUNG@@", str(WATCH_YOUNG))
            .replace("@@FASTN@@", str(max(1, round(1 / WATCH_FAST_S)))).replace("@@GROWKB@@", str(grow))
            .replace("@@RCAP@@", str(WATCH_THREAD_CAP)).replace("@@FLUSH@@", str(WATCH_FLUSH_LOOKS))
            .replace("@@SCRUB@@", session_shell.ENDPOINT_VENV_SCRUB)
            .replace("@@RESCRUB@@", session_shell.ENDPOINT_VENV_SCRUB)
            .replace("@@MRC@@", str(MEMORY_RC)).replace("@@TOKEN@@", secrets.token_hex(8))
            .replace("@@RD@@", quoted_dir(results_dir)).replace("@@I@@", str(int(index)))
            .replace("@@N@@", str(int(attempt))).replace("@@REMAINING@@", session_shell.REMAINING_SH)
            .replace("@@MARK@@", RESULT_MARK).replace("@@CANCEL@@", CANCEL_MARKER)
            .replace("@@CRC@@", str(CANCEL_RC)).replace("@@TRC@@", str(TIMEOUT_RC)).replace("@@NRC@@", str(NO_SPACE_RC))
            .replace("@@MINKB@@", str(int(min_free_mb) * 1024)).replace("@@CAP@@", str(int(cap_bytes)))
            .replace("@@SESSION@@", replay).replace("@@ENV@@", env or "  :")
            .replace("@@REFUSED@@", env_mod.REFUSED).replace("@@ENONCE@@", enonce)
            .replace("@@FIELDS@@", _field_exports(fields) or ":").replace("@@B64@@", b64)
            .replace("@@WALL@@", str(max(1, round(task_walltime_s)))).replace("@@GRACE@@", str(KILL_GRACE_S))
            .replace("@@RGRACE@@", str(READER_GRACE_S)).replace("@@POLL@@", str(WATCH_POLL_S))
            .replace("@@TAIL@@", str(TAIL_BYTES)).replace("@@ETAIL@@", str(STDERR_TAIL_BYTES)))
    return session_shell.guard_prefix(guard) + body


@dataclass
class TaskReport:
    """One attempt's HPCB_RESULT line, parsed."""

    index: int
    attempt: int
    rc: int | None = None
    tail: str = ""
    stderr_tail: str = ""
    stdout_path: str | None = None
    stdout_bytes: int | None = None
    truncated: bool = False
    job: str | None = None
    host: str | None = None
    workers: int | None = None
    remaining_s: float | None = None
    started: float | None = None
    duplicate: bool = False
    cancelled: bool = False
    no_space: bool = False
    timed_out: bool = False
    error: str | None = None
    # batch row sizing: the attempt's own use and its slot
    why: str | None = None
    slot_busy: bool = False
    peak_rss_kb: int | None = None
    cpu_s: float | None = None
    wall_s: float | None = None
    nproc: int | None = None
    threads: int | None = None
    oom_kills: int | None = None
    cpus: str | None = None
    gpu_ids: str | None = None
    pinned: bool | None = None          # the row really ran under taskset on its CPUs; None: not said (unsized)
    # the looks that read its runnable threads (Linux), and how many saw more than its cores (sizing.oversubscribed)
    r_samples: int | None = None
    r_over: int | None = None
    srun: bool | None = None            # a look saw an `srun` of the row's own: a step it ran (F3)
    ran: bool | None = None             # False: the wrapper said the command never started (a refusal before it)
    env_refused: str | None = None      # block environments: the row's env refused it (its activation's own line)


def _b64(v: Any) -> str:
    try:
        return base64.b64decode(str(v or "")).decode(errors="replace")
    except (ValueError, TypeError):
        return ""


def _num(v: Any) -> float | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, int | float):
        return float(v)
    try:
        return float(str(v))
    except (TypeError, ValueError):
        return None


def parse_result(stdout: str | None) -> TaskReport | None:
    """The attempt's report: the LAST `HPCB_RESULT {json}` line of its stdout, or None."""
    for line in reversed(str(stdout or "").splitlines()):
        if line.startswith(RESULT_MARK + " "):
            try:
                d = json.loads(line[len(RESULT_MARK) + 1:])
            except ValueError:
                return None
            if not isinstance(d, dict) or not isinstance(d.get("index"), int):
                return None
            rc = d.get("rc")
            workers = _num(d.get("workers"))
            return TaskReport(
                index=int(d["index"]), attempt=int(d.get("attempt") or 0), rc=int(rc) if isinstance(rc, int) else None,
                tail=_b64(d["tail_b64"]) if "tail_b64" in d else str(d.get("tail") or ""),
                stderr_tail=_b64(d["stderr_tail_b64"]) if "stderr_tail_b64" in d else str(d.get("stderr_tail") or ""),
                stdout_path=d.get("stdout_path"), stdout_bytes=int(d["stdout_bytes"])
                if isinstance(d.get("stdout_bytes"), int) else None, truncated=bool(d.get("truncated")),
                job=str(d["job"]) if d.get("job") else None, host=d.get("host") or None,
                workers=int(workers) if workers else None, remaining_s=_num(d.get("remaining_s")),
                started=_num(d.get("started")), duplicate=bool(d.get("duplicate")),
                cancelled=bool(d.get("cancelled")) or d.get("why") == "cancelled",
                no_space=bool(d.get("no_space")), timed_out=d.get("why") == "timeout",
                error=_b64(d["error_b64"]) if d.get("error_b64") else d.get("error"),
                why=str(d["why"]) if d.get("why") else None, slot_busy=bool(d.get("slot_busy")),
                peak_rss_kb=_whole(d.get("peak_rss_kb")), cpu_s=_num(d.get("cpu_s")), wall_s=_wall(d),
                nproc=_whole(d.get("nproc")), threads=_whole(d.get("threads")), oom_kills=_whole(d.get("oom_kills")),
                cpus=str(d["cpus"]) if d.get("cpus") else None, gpu_ids=str(d["gpu_ids"]) if d.get("gpu_ids") else None,
                pinned=d["pinned"] if isinstance(d.get("pinned"), bool) else None,
                r_samples=_whole(d.get("r_samples")), r_over=_whole(d.get("r_over")),
                srun=d["srun"] if isinstance(d.get("srun"), bool) else None,
                ran=d["ran"] if isinstance(d.get("ran"), bool) else None,
                env_refused=_b64(d["env_refused_b64"]).strip() or None if d.get("env_refused_b64") else None)
    return None


def _whole(v: Any) -> int | None:
    n = _num(v)
    return int(n) if n is not None else None


def _wall(d: dict[str, Any]) -> float | None:
    """The attempt's wall seconds: its own (sub-second where the worker's bash has EPOCHREALTIME), else end − start."""
    w = _num(d.get("wall_s"))
    if w is not None:
        return w
    a, b = _num(d.get("started")), _num(d.get("ended"))
    return b - a if a is not None and b is not None else None


# ---- pure rules ------------------------------------------------------------------------------------------------------

def admit_ok(remaining_s: float | None, task_walltime_s: float, margin_s: float = MARGIN_S) -> bool:
    """The admission gate: the block's remaining walltime is known and covers the task plus the margin."""
    return remaining_s is not None and remaining_s >= task_walltime_s + margin_s


def presumed_lost(*, admitted_at: float, block_seen_at: float | None, task_walltime_s: float, now: float,
                  grace_s: float = PRESUME_GRACE_S) -> bool:
    """MEP only: a task out with no result is presumed lost once task_walltime_s + the grace have passed since BOTH
    its admission and the first evidence a block started — never counted from the submit alone."""
    if block_seen_at is None:
        return False
    return now - max(admitted_at, block_seen_at) > task_walltime_s + grace_s


def uec_hash(rt: ShapeRuntime | dict) -> str:
    """The identity of the block request a task goes out on (its user endpoint config: on SSH its `hpcb_block` token
    makes each confirmation unique) — what a stop or a reap retires."""
    uec = rt if isinstance(rt, dict) else rt.user_endpoint_config
    return hashlib.sha256(json.dumps(uec, sort_keys=True, default=str).encode()).hexdigest()[:24]


def workers_of(rt: ShapeRuntime) -> int | None:
    w = rt.user_endpoint_config.get("max_workers_per_node")
    try:
        return int(w) if w is not None else None
    except (TypeError, ValueError):
        return None


def capacity_for(workers: int | None) -> int:
    """The window: the block's workers less one kept for interactive work; 1 when the count is unknown or 1."""
    return window_for(workers)


@dataclass
class RestResult:
    state: str              # success | failed | pending
    result: Any = None
    error: str = ""


def collect_rest(client: Any, task_ids: list[str]) -> dict[str, RestResult]:
    """Results by REST with the raw `v2.get_task_batch` (Client.get_batch_result drops a failed task silently: S4):
    task id -> success (its deserialized result), failed (the exception text) or pending."""
    out: dict[str, RestResult] = {}
    if not task_ids:
        return out
    r = client._compute_web_client.v2.get_task_batch(list(task_ids))
    results = (r.get("results") if hasattr(r, "get") else r["results"]) or {}
    ser = getattr(client, "fx_serializer", None)
    for tid in task_ids:
        d = results.get(tid) or results.get(str(tid))
        if not isinstance(d, dict):
            out[tid] = RestResult("pending")
            continue
        status = str(d.get("status") or "").lower()
        if "exception" in d or status == "failed":
            out[tid] = RestResult("failed", error=str(d.get("exception") or d.get("reason") or "failed"))
        elif status == "success" and "result" in d:
            try:
                res = ser.deserialize(d["result"]) if ser is not None else d["result"]
            except Exception as exc:  # noqa: BLE001 - an unreadable result is a failed collection, not a crash
                out[tid] = RestResult("failed", error=f"the result could not be read: {exc}")
                continue
            out[tid] = RestResult("success", result=res)
        else:
            out[tid] = RestResult("pending")
    return out


def _shell_fields(res: Any) -> tuple[int | None, str, str]:
    if isinstance(res, dict):
        return res.get("returncode"), str(res.get("stdout") or ""), str(res.get("stderr") or "")
    out, err = getattr(res, "stdout", "") or "", getattr(res, "stderr", "") or ""
    return getattr(res, "returncode", None), str(out), str(err)


# ---- this process's part of a batch ----------------------------------------------------------------------------------

@dataclass
class _Run:
    batch_id: str
    rt: ShapeRuntime | None
    runner: Any = None
    runner_hash: str | None = None     # the block config `runner` sends with (uec_hash at its build)
    old_runners: list[Any] = field(default_factory=list)   # earlier configs' runners, closed once nothing is out
    futures: dict[tuple[int, int], Any] = field(default_factory=dict)
    guards: dict[tuple[int, int], Any] = field(default_factory=dict)
    sent_on: dict[tuple[int, int], ShapeRuntime] = field(default_factory=dict)
    block_end_at: float | None = None
    block_job: str | None = None
    block_seen_at: float | None = None
    workers_seen: int | None = None
    waiting: str | None = None
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    loop: asyncio.Task[None] | None = None
    last_evidence: float = 0.0
    last_rest: float = 0.0
    last_unsent: float = 0.0
    last_unknown_look: float = 0.0
    adopted: bool = False
    # The user's yes (a resume with confirm_spend) covers the NEXT block while the one in front cannot take a row: on an
    # endpoint hpc-bridge stood up, once nothing of ours runs on it, the batch asks for a fresh block (`_maybe_switch`)
    next_block: bool = False
    ensure_up: Any = None
    last_warm: float = 0.0
    # what the block knowledge above is about: the confirmation it was learnt under (a new one forgets it)
    confirmed_at: float | None = None
    sent_job: dict[tuple[int, int], str | None] = field(default_factory=dict)
    # after a reap on SSH: the reaped block's user endpoint (`uep.<eid>.<uep id>`), whose relaunched pilots — parsl's,
    # for the task that was out on the dead block — this batch cancels for a while (no one confirmed them)
    old_uep: str | None = None
    old_uep_until: float = 0.0
    last_release: float = 0.0
    # one pass at a time (the background loop's and a status call's), and no admission while the next block is
    # being confirmed (`_maybe_switch` drops the shape, then awaits the new block's start)
    passing: asyncio.Lock = field(default_factory=asyncio.Lock)
    switching: bool = False
    # the config hash of the reaped block's user endpoint (`old_uep`): a block confirmed with the SAME config after the
    # reap goes to that same user endpoint, and is the user's, never released
    old_uep_hash: str | None = None
    # blocks of ours that can still bill though no shape holds them: one the next-block switch left to run out its
    # last minutes (job, the wall-clock end), and a block the facility started for a task of ours that reached it
    # after the confirmed one went (the wrong-block guard's job)
    switched_left: list[tuple[str | None, float | None]] = field(default_factory=list)
    relaunched: list[str] = field(default_factory=list)
    marker_future: Any = None          # a MEP abort's marker task, while it is out: never a second one
    marker_written: bool = False       # …and once it wrote the marker, none again
    groups_recorded: set[str] = field(default_factory=set)
    # the other batches holding the block's shared window while this one is refused slots (`_held_by_note`)
    held_by: str | None = None
    # batch row sizing: the block as its check measured it from inside (forgotten with the block), and how many rows in
    # a row found no free slot on its node (`slot_busy`)
    measure: sz.BlockMeasure | None = None
    busy_streak: int = 0

    def remaining(self) -> float | None:
        return None if self.block_end_at is None else self.block_end_at - _now()


def ledger_of(app: AppCtx) -> Ledger:
    if app.ledger is None:
        app.ledger = Ledger.open()
    led: Ledger = app.ledger
    return led


def owner_of(app: AppCtx) -> Owner:
    if app.batch_owner is None:
        app.batch_owner = Owner.here()
    own: Owner = app.batch_owner
    return own


def _journal(record: dict[str, Any]) -> None:
    """An event row in the server's journal (HPC_BRIDGE_JOURNAL): `event`, no `tool` — what the harness grades the
    window and the gate from."""
    path = os.environ.get("HPC_BRIDGE_JOURNAL", "").strip()
    if not path:
        return
    row = {"t": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "ts": round(_now(), 6), "pid": os.getpid(), **record}
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as fh:
            fh.write(json.dumps(row, default=str) + "\n")
    except OSError as exc:
        print(f"hpc-bridge: journal write failed ({exc})", file=sys.stderr)


def _note_block_from_canary(app: AppCtx, run: _Run, rt: ShapeRuntime) -> None:
    """What the shape's last check said of the block, from inside it: its job, its remaining walltime (aged by when
    it answered), its worker count — a first evidence a block started."""
    c = rt.last_canary
    if c is None or not c.ok:
        return
    if rt.block_job is not None and c.worker_job is not None and c.worker_job != rt.block_job:
        return
    if rt.confirmed_at is not None and c.answered_at is not None and c.answered_at < rt.confirmed_at:
        return   # an answer from before this block's confirmation: another block's
    age = max(0.0, time.monotonic() - c.answered_at) if c.answered_at else 0.0
    if c.worker_remaining_s is not None:
        run.block_end_at = _now() - age + c.worker_remaining_s
    if c.worker_job:
        run.block_job = c.worker_job
        if run.block_seen_at is None:
            run.block_seen_at = _now() - age
        try:   # a block the batch runs on (or was confirmed for): on the record, as a result naming it would put it
            ledger_of(app).add_block_seen(run.batch_id, c.worker_job)
        except LedgerError:
            pass
    if c.worker_count:
        run.workers_seen = c.worker_count
        _learn_workers(app, run, c.worker_job, c.worker_count, uec=uec_hash(rt))
    if c.block_measure is not None:   # batch row sizing: what the block is, from inside — the block's, on the ledger
        m = c.block_measure
        if m.workers is None and c.worker_count:
            m = dataclasses.replace(m, workers=c.worker_count)
        run.measure = m
        try:
            ledger_of(app).learn_measure(app.state.endpoint_id, uec_hash(rt), c.worker_job, m.to_dict(), now=_now())
        except LedgerError:
            pass


def measure_of(app: AppCtx, rt: ShapeRuntime | None, run: _Run | None = None) -> sz.BlockMeasure | None:
    """The block `rt` as measured from inside: this batch's note of it, else its check's, else the ledger's. A measure
    that names no worker count (no PARSL_WORKER_COUNT where it ran) takes the one PR 1's window used: a check's or a
    result's, else the config's `max_workers_per_node` — every row of a batch waits for this measure now (review G3),
    so its slots are never more than the block's workers less the interactive one."""
    m = _measured(app, rt, run)
    if m is None or m.workers is not None or rt is None:
        return m
    w = (run.workers_seen if run is not None else None) or workers_of(rt)
    return dataclasses.replace(m, workers=w) if w else m


def _measured(app: AppCtx, rt: ShapeRuntime | None, run: _Run | None) -> sz.BlockMeasure | None:
    if run is not None and run.measure is not None:
        return run.measure
    if rt is None:
        return None
    c = rt.last_canary
    if c is not None and c.ok and c.block_measure is not None and (
            rt.confirmed_at is None or c.answered_at is None or c.answered_at >= rt.confirmed_at):
        m = c.block_measure
        return dataclasses.replace(m, workers=c.worker_count) if m.workers is None and c.worker_count else m
    try:
        d = ledger_of(app).block_measure(app.state.endpoint_id, uec_hash(rt), rt.block_job)
    except LedgerError:
        return None
    return sz.BlockMeasure.from_dict(d)


def _learn_workers(app: AppCtx, run: _Run, job: str | None, workers: int, *, uec: str | None = None) -> None:
    """The block's worker count, as a check or a task on it reported it: on the ledger, the block's for every batch on
    it — the window is the smallest of it and each batch's (review round 2: a count one batch had learnt was lost with
    that batch's admission, and a second batch overfilled the block)."""
    uec = uec or run.runner_hash or (uec_hash(run.rt) if run.rt is not None else None)
    if not uec:
        return
    try:
        ledger_of(app).learn_workers(app.state.endpoint_id, uec, job, int(workers), now=_now())
    except (LedgerError, ValueError, TypeError):
        pass


def _sync_block(app: AppCtx, run: _Run, rt: ShapeRuntime) -> None:
    """A new confirmation (a resume after a reap, a switch) is a new block: forget what was known of the old one."""
    if rt.confirmed_at == run.confirmed_at:
        return
    if run.confirmed_at is not None or run.block_job is not None:
        run.block_end_at = run.block_job = run.block_seen_at = None
        run.workers_seen = None
        run.measure, run.busy_streak = None, 0
    run.confirmed_at = rt.confirmed_at
    _note_block_from_canary(app, run, rt)


def _batch_runner(app: AppCtx, rt: ShapeRuntime) -> Any:
    """The batch's own runner: the compute shape's config (the same user endpoint, so the same confirmed block) on an
    Executor of its own, whose task group the service mints at its first submit and whose results nobody else
    consumes (S1). A COPY of the config: the shape's own changes with the next confirmation (a fresh `hpcb_block`)."""
    eid = app.state.endpoint_id
    ceiling = _task_ceiling_s(rt.user_endpoint_config)
    uec = copy.deepcopy(getattr(app.facility, "dispatch_uec", lambda d: d)(rt.user_endpoint_config))
    return app.runner_factory(eid, user_endpoint_config=uec, walltime=ceiling, timeout=5.0)


def _runner_for_block(app: AppCtx, run: _Run, rt: ShapeRuntime) -> Any:
    """The batch's runner for the block the shape is confirmed for NOW: a new one when the shape's config changed (a
    new confirmation's fresh `hpcb_block` is a new user endpoint — tasks sent with the old config would go to the
    reaped block's user endpoint, live 2026-10-31). The old one is kept until its tasks out have settled."""
    h = uec_hash(rt)
    if run.runner is None or run.runner_hash != h:
        if run.runner is not None:
            run.old_runners.append(run.runner)
        run.runner, run.runner_hash = _batch_runner(app, rt), h
    return run.runner


def _close_old_runners(run: _Run) -> None:
    if run.futures or not run.old_runners:
        return
    for r in run.old_runners:
        try:
            r.close()
        except Exception:  # noqa: BLE001
            pass
    run.old_runners.clear()


def _counts(led: Ledger, bid: str) -> dict[str, int]:
    return led.counts(bid)


def _held(c: dict[str, int]) -> int:
    return sum(c.get(s, 0) for s in HOLDING)


def _out_now(c: dict[str, int]) -> int:
    """Tasks that may still be running: in flight or with a submit of unknown fate (a presumed one does not hold a
    stop, as today on a MEP)."""
    return c.get("in_flight", 0) + c.get("submit_unknown", 0)


# ---- pausing ---------------------------------------------------------------------------------------------------------

def _yes_too(reason: str) -> str:
    """What a batch waiting for its size says when the user's yes is owed as well (`needs_yes`)."""
    return f" — and it waits for the user's yes too: {reason}"


def pause(app: AppCtx, bid: str, reason: str) -> None:
    """Admission stops until the user's yes (needs_confirmation). A batch whose size is still owed (needs_sizing, or
    the ledger's `size_owed`) stays at needs_sizing — a reap, a wrong-block refusal, a drain or a restart never turns
    it into a plain yes, which would resume it at the size that was the problem (review R2-B) — and owes the yes too
    (`needs_yes`, with this reason): its resize then moves it to needs_confirmation, never straight to admitting."""
    led = ledger_of(app)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        return
    if b["state"] == "needs_sizing" or b.get("size_owed"):
        old = b.get("needs_yes")
        base = str(b["pause_reason"] or "")
        if old and base.endswith(_yes_too(old)):
            base = base[: -len(_yes_too(old))]
        if old != reason or b["state"] != "needs_sizing":
            led.update_batch(bid, state="needs_sizing", needs_yes=reason, pause_reason=base + _yes_too(reason))
            led.event(bid, "batch.pause", {"reason": reason, "sizing": True})
            _journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    elif b["state"] != "needs_confirmation" or b["pause_reason"] != reason:
        led.update_batch(bid, state="needs_confirmation", pause_reason=reason)
        led.event(bid, "batch.pause", {"reason": reason})
        _journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    run = app.batches.get(bid)
    if run is not None:
        run.next_block = False   # any pause withdraws the user's yes for the next block: it is asked for again
        run.wake.set()


def pause_all(app: AppCtx, reason: str) -> list[str]:
    """Pause every batch this process admits for (stop_endpoint, before anything is released — callers hold
    app.lock). Returns their ids."""
    out = []
    for bid in list(app.batches):
        try:
            if ledger_of(app).batch(bid)["state"] == "admitting":
                pause(app, bid, reason)
                out.append(bid)
        except LedgerError:
            continue
    return out


def retire_all(app: AppCtx, rt: ShapeRuntime | None, why: str) -> None:
    """Retire the block config of every batch this process runs on `rt` (a stop released it, a reap found it gone)."""
    if rt is None or app.state.endpoint_id is None or not app.batches:
        return
    try:
        ledger_of(app).retire(app.state.endpoint_id, uec_hash(rt), why=why)
    except LedgerError:
        pass


def in_flight_note(app: AppCtx, *, then: str = "call stop_endpoint again", paused: bool = True) -> str | None:
    """What of the batches this process runs holds the compute block, and how to end it — for stop_endpoint's busy
    refusal, and a block switch's (`then`: what to do once they are done; `paused`: whether the caller paused their
    admission, as a stop does). None when nothing does. The ledger's batches on this endpoint count too, not only this
    process's: tasks a killed server sent run on (status(id) collects them here), and releasing the block under them
    would have the endpoint relaunch one for them."""
    parts = []
    for bid in _ledger_batch_ids(app):
        run = app.batches.get(bid)
        try:
            c = _counts(ledger_of(app), bid)
        except LedgerError:
            continue
        out = c.get("in_flight", 0)   # the ledger's: a presumed-lost row keeps its future, never the stop
        if out:
            mine = "" if run is not None else " (sent by an earlier hpc-bridge server: status first collects them here)"
            held = (f" (admission is now paused; {c.get('backlog', 0)} row(s) wait in its backlog)" if paused else
                    f" ({c.get('backlog', 0)} row(s) wait in its backlog)")
            parts.append(f"{bid} has {out} task(s) in flight on the block{mine}{held} — end them with "
                         f"cancel('{bid}', 'abort'), or wait for them (status('{bid}', wait_s=60)) and then {then}")
    return "; ".join(parts) or None


def _ledger_batch_ids(app: AppCtx) -> list[str]:
    ids = list(app.batches)
    if app.state.endpoint_id is not None:
        try:
            ids += [b["id"] for b in ledger_of(app).batches(endpoint_id=app.state.endpoint_id, states=ACTIVE_STATES)
                    if b["id"] not in app.batches and not b.get("campaign_id")]   # a campaign's: its own stop
        except LedgerError:
            pass
    return ids


def unknown_note(app: AppCtx) -> str | None:
    """The batches with a submit of unknown fate: its POST may have reached the service — in a task group the client
    never learnt — so the task may be queued, and the endpoint can start a block to run it. A row holds the stop from
    its failure until evidence says where the task could run (`_unknown_evidence`: on SSH, its config retired and its
    user endpoint gone with nothing queued) or its copy's result came back; absence from the groups we know is no
    evidence. A stop is never `down` while one holds it — this names them. None when there is none."""
    parts = []
    ssh = _has_login_shape(app)
    for bid in _ledger_batch_ids(app):
        try:
            rows = ledger_of(app).unknown_holding(bid)
        except LedgerError:
            continue
        if rows:
            idx = ", ".join(str(r["idx"]) for r in rows[:10]) + ("…" if len(rows) > 10 else "")
            parts.append(
                f"{bid} has {len(rows)} submit(s) of unknown fate (row(s) {idx}): the service may have queued them, "
                "and the endpoint can start a block to run them. " + (
                    f"Once this block's config is retired (stop_endpoint does that) and its user endpoint has exited "
                    f"with nothing queued, they can no longer run: status('{bid}', wait_s=60) looks"
                    if ssh else "On a facility endpoint nothing here can tell when they can no longer run"))
    return "; ".join(parts) or None


def shared_worker_note(app: AppCtx, rt: ShapeRuntime | None) -> str | None:
    """A one-worker block that a batch task holds: an interactive command waits behind it — named."""
    if rt is None:
        return None
    for bid, run in app.batches.items():
        if run.rt is rt and run.futures and (run.workers_seen or workers_of(rt) or 1) <= 1:
            return (f"The block has one worker and {bid}'s task holds it: this command waits behind the batch's "
                    f"current task (cancel('{bid}', 'drain') stops further batch tasks).")
    return None


# ---- the run_batch / status / cancel seams ---------------------------------------------------------------------------

# ensure_up(app, confirm_spend, size=None): the compute block's spend floor (server._batch_ensure_up); `size` a block
# derived from a batch's rows (sizing.DerivedBlock), asked for in the same call
EnsureUp = Callable[..., Awaitable[EndpointStatus]]


def _refused(reason: str, *, bid: str | None = None, notice: str | None = None) -> BatchStatus:
    return BatchStatus(batch_id=bid, phase="refused", reason=reason,
                       notice=f"Nothing was recorded or started: {reason}" + (f" {notice}" if notice else ""))


# ---- batch row sizing: the arguments, the facts, the size ------------------------------------------------------------

_SIZE_MAX = 100_000


def _sizing_args(cores: Any, memory_gb: Any, gpus: Any, concurrency: Any, pin: Any, pilot: Any) -> str | None:
    """Why run_batch's sizing arguments are refused (named), or None."""
    for name, v, low in (("cores", cores, 1), ("gpus", gpus, 0), ("concurrency", concurrency, 1)):
        if v is None:
            continue
        if isinstance(v, bool) or not isinstance(v, int):
            return f"{name}={v!r} is not a whole number"
        if not low <= v <= _SIZE_MAX:
            return f"{name}={v!r}: from {low} to {_SIZE_MAX}"
    from .resources import MIN_MEMORY_GB

    if memory_gb is not None and (isinstance(memory_gb, bool) or not isinstance(memory_gb, int | float)
                                  or not MIN_MEMORY_GB <= float(memory_gb) <= _SIZE_MAX):
        return f"memory_gb={memory_gb!r}: GB per row, a number above 0 (at least 1 MB)"
    if not isinstance(pin, bool):
        return f"pin={pin!r}: true or false"
    if isinstance(pilot, bool) or not isinstance(pilot, int) or pilot not in (0, 1, 2):
        return f"pilot={pilot!r}: 0, or 1 or 2 rows to run first"
    return None


def _asked(cores: int | None, memory_gb: float | None, gpus: int | None, concurrency: int | None,
           pin: bool) -> sz.Sizing | None:
    """The size the call gives its rows, or None when it gives none."""
    if cores is None and memory_gb is None and gpus is None and concurrency is None:
        return None
    return sz.Sizing(cores=cores or 1, memory_mb=round(float(memory_gb) * 1024) if memory_gb is not None else None,
                     gpus=gpus or 0, concurrency=concurrency, pin=pin)


def _partition_shape(app: AppCtx) -> Any:
    """What discovery or the registry says of the session's compute partition (models.PartitionShape), or None."""
    from . import resources

    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    fac = app.facility
    parts = getattr(fac, "partitions", None) or getattr(getattr(fac, "profile", None), "partitions", None)
    return resources.shape_of(parts, uec.get("partition"))


def _fixed_workers(app: AppCtx) -> int | None:
    """A facility endpoint's own worker count where its template fixes it (Delta 4, Anvil 128), else None."""
    if _has_login_shape(app):
        return None
    value = getattr(app.facility, "template_value", None)
    try:
        w = value("max_workers_per_node") if callable(value) else None
    except Exception:  # noqa: BLE001 - an unread template fixes nothing we know of
        return None
    return w if isinstance(w, int) and not isinstance(w, bool) and w > 0 else None


def _gb(mb: float | None) -> float | None:
    return None if mb is None else round(mb / 1024, 2)


def facts_of(measure: sz.BlockMeasure | None, shape: Any = None, *, workers_fixed: int | None = None) -> BlockFacts:
    """What a block is (measured), or what one node of its partition would be (the registry's or discovery's)."""
    if measure is not None:
        return BlockFacts(
            source="measured", cpus=measure.cpus, physical_cores=measure.physical_cores,
            threads_per_core=measure.threads_per_core, memory_gb=_gb(measure.mem_limit_mb),
            idle_memory_gb=_gb(measure.idle_mb), gpus=len(measure.gpu_ids), gpu_kind=measure.gpu_kind,
            workers=measure.workers, workers_fixed=workers_fixed is not None, nodes=measure.nodes,
            limits={"cpus_source": measure.cpus_source, "memory_source": measure.mem_source,
                    "rows_per_node": sz.WIDTH_CAP},
            candidates=[SizingCandidate(**c) for c in sz.candidates(
                measure.cpus, _gb(measure.avail_mb), len(measure.gpu_ids),
                workers_fixed=measure.workers if workers_fixed is not None else None)])
    if shape is None:
        return BlockFacts(source="unknown", workers=workers_fixed, workers_fixed=workers_fixed is not None,
                          limits={"rows_per_node": sz.WIDTH_CAP})
    gpus = shape.max_gpus_per_node if shape.max_gpus_per_node is not None else shape.gpus
    limits = {k: v for k, v in (("partition", shape.name), ("kind", shape.kind),
                                ("max_cores_per_job", shape.max_cores_per_job),
                                ("max_cores_per_node", shape.max_cores_per_node),
                                ("max_nodes_per_job", shape.max_nodes_per_job),
                                ("mem_per_core_mb", shape.mem_per_core_mb), ("rows_per_node", sz.WIDTH_CAP))
              if v is not None}
    return BlockFacts(source="partition", cpus=shape.cores, memory_gb=shape.memory_gb, gpus=gpus,
                      workers=workers_fixed, workers_fixed=workers_fixed is not None, limits=limits,
                      candidates=[SizingCandidate(**c) for c in sz.candidates(shape.cores, shape.memory_gb, gpus,
                                                                              workers_fixed=workers_fixed)])


def _sizing_model(s: sz.Sizing | None, *, f: sz.Fit | None = None, defaulted: list[str] | None = None,
                  missing: list[str] | None = None, derived: bool = False) -> BatchSizing:
    mem = f.memory_mb if f is not None and f.memory_mb else (s.memory_mb if s is not None else None)
    return BatchSizing(cores=s.cores if s is not None else None, memory_gb=_gb(mem),
                       gpus=s.gpus if s is not None else None, concurrency=s.concurrency if s is not None else None,
                       pin=s.pin if s is not None else True, slots=f.slots if f is not None else None,
                       bound_by=f.bound_by if f is not None else None, defaulted=list(defaulted or []),
                       missing=list(missing or []), derived=derived)


_HOW_TO_SIZE = ("Size the rows the sbatch way: cores= (CPUs per row, as -c counts them), memory_gb= (per row; a row is "
                "killed at it), gpus= (per row) and concurrency= (at most this many rows at once, as --array=…%N). "
                "`facts` says what the block is (or one node of its partition) and how many rows each size fits — ask "
                "the user in those terms. With no block confirmed, the sized call quotes the block derived from the "
                "rows (its terms, nothing started); then, with the user's yes to those terms, the same call with "
                "confirm_spend=True starts it. Not sure of the size? pilot=1 runs one row alone with the whole block "
                "and proposes cores and memory from what it used.")


def _needs_sizing(*, rows: int, missing: list[str], reason: str, facts: BlockFacts | None = None,
                  sizing: sz.Sizing | None = None, bid: str | None = None, recorded: bool = False) -> BatchStatus:
    lead = "" if recorded else "Nothing was recorded or started. "
    return BatchStatus(batch_id=bid, phase="needs_sizing", tasks=rows, reason=reason, facts=facts,
                       sizing=_sizing_model(sizing, missing=missing), notice=f"{lead}{reason}. {_HOW_TO_SIZE}")


def _would_need(s: sz.Sizing) -> str:
    """The block a sized batch would need, said for the notice (derived as size first would)."""
    n = s.concurrency or 1
    try:
        d = sz.derive_block(dataclasses.replace(s, concurrency=min(n, sz.WIDTH_CAP)))
    except sz.SizingRefusal as exc:
        return str(exc)
    return (f"{n} row(s) at once of {s.cores} CPU(s) would need a block of {d.cores} CPUs and {d.memory_gb} GB"
            + (f" and {d.gpus} GPU(s)" if d.gpus else "") + " — a different block, which needs the user's yes "
            "(stop_endpoint, then run_batch with this size asks for it; or ensure_endpoint_up(cores=…, memory_gb=…))")


def _is_derived(block: Any, derived: sz.DerivedBlock) -> bool:
    """The terms are the derived block: a whole node where it is one, else its cores per node (a size the facility
    refused leaves the terms on the block before it) — the cores asked, where its memory raised them to its per-core
    share (`BlockTerms.cores_asked`: the Anvil live test of 2026-11-10)."""
    if block is None:
        return False
    if derived.whole_node:
        return block.whole_node is True
    asked = block.cores_asked if block.cores_asked is not None else block.cores_per_node
    return asked == derived.cores


def _multi_node(rt: ShapeRuntime, measure: sz.BlockMeasure | None) -> str | None:
    nodes = rt.user_endpoint_config.get("nodes_per_block")
    try:
        n = int(nodes) if nodes is not None else 1
    except (TypeError, ValueError):
        n = 1
    if measure is not None and (measure.nodes or 1) > n:
        n = int(measure.nodes or 1)
    if n > 1:
        return (f"this block has {n} nodes, and a batch runs only on its first node (one worker pool there): its "
                "other nodes would bill and run nothing")
    return None


_MULTI_NODE_NOTE = ("A batch over several nodes is phase 3's campaign pools (not built yet): for now ask for a 1-node "
                    "block (ensure_endpoint_up(nodes=1)), or run the rows with srun from one shell on this block.")


def _new_id() -> str:
    return "batch-" + secrets.token_hex(6)


def _home_warning(results_dir: str | None) -> str:
    if results_dir and under_home(results_dir):
        return (f" The results directory {results_dir} is under $HOME: a full home breaks logins and the "
                "endpoint's own logs — on a facility with project or scratch space, pass results_dir= there.")
    return ""


async def _batch_env(app: AppCtx, env: Any) -> tuple[dict[str, Any] | None, str, BatchStatus | None]:
    """Block environments: the batch's own env (given, else the session's), recorded with it — and its name the batch's
    own (review U8) — with a secret its rows' refusal nonces are made from (`_env_nonce`: a restarted server still
    believes only its own rows' refusals); a built one is built on the login node now (free) — admission waits for it
    — and never changes the block. What its answer says of it is what the session's would (review S14). Returns (the
    record or None, what to say of it, a refusal or None)."""
    env_rec: dict[str, Any] | None = None
    env_said = ""
    env_mod.refresh(app)   # a pending env built meanwhile is the session's now (review R2-S11)
    try:
        espec = env_mod.parse(env) if env is not None else app.env_spec
        if espec is not None and espec.kind != "none":
            env_mod.delivery(espec, access=env_mod.access_of(app), client_python=env_mod.default_python())
            if espec.kind == "requirements":
                k = await env_mod.ensure_built(app, espec)
                if k.info.state == "failed":
                    return None, "", _refused(f"the batch's env {k.key} is not there — "
                                              f"{env_mod.failed_words(k.info, k.fault)} Nothing was recorded")
                env_said = env_mod.built_notice(app, env_mod.info_for(k, espec.name)).strip()
            env_rec = {**env_mod.record(app, espec), "nonce_key": secrets.token_hex(16)}
    except env_mod.EnvRefusal as exc:
        return None, "", _refused(str(exc))
    return env_rec, env_said, None


async def run_batch(app: AppCtx, *, ensure_up: EnsureUp, command: str | None = None, rows: list[Any] | None = None,
                    task_walltime_s: float | None = None, results_dir: str | None = None, session_id: str = "default",
                    shape: str = "compute", idempotent: bool = False, confirm_spend: bool = False,
                    batch_id: str | None = None, cores: int | None = None, memory_gb: float | None = None,
                    gpus: int | None = None, concurrency: int | None = None, pin: bool | None = None,
                    pilot: int = 0, env: Any = None, campaign_id: str | None = None,
                    agent_id: str = "") -> BatchStatus:
    if shape != "compute":
        return _refused(f"run_batch runs on the compute block (shape='compute'); shape {shape!r} is not served")
    try:
        session_shell.Session(session_id, app.scratch_root)
    except ValueError as exc:
        return _refused(str(exc))
    if (why := _sizing_args(cores, memory_gb, gpus, concurrency, True if pin is None else pin, pilot)) is not None:
        return _refused(why)
    if campaign_id is not None:   # batch phase 3a: the rows go to the campaign's own pool (hpc_bridge.pool)
        from . import pool

        if batch_id is not None:
            return _refused("run_batch takes a new batch's rows with campaign_id=, never batch_id= with it",
                            bid=batch_id)
        sized_ = any(v is not None for v in (cores, memory_gb, gpus, concurrency, pin)) or bool(pilot)
        return await pool.run_into(app, campaign_id, command=command, rows=rows, task_walltime_s=task_walltime_s,
                                   results_dir=results_dir, session_id=session_id, idempotent=idempotent, env=env,
                                   sized=sized_, agent_id=agent_id, confirm_spend=confirm_spend)
    if batch_id is not None and env is not None:   # never silently ignored (review U7)
        return _refused(f"a batch's env is fixed when it starts: run_batch(batch_id={batch_id!r}, env=…) cannot change "
                        "it — cancel this batch and run a new one with the env", bid=batch_id)
    if batch_id is not None:   # a resize names only what it changes (review F4): the rest of the stored size stands
        named = {k: v for k, v in (("cores", cores), ("memory_gb", memory_gb), ("gpus", gpus),
                                   ("concurrency", concurrency), ("pin", pin)) if v is not None}
        return await _resume(app, batch_id, ensure_up=ensure_up, confirm_spend=confirm_spend, resize=named or None)
    pin = True if pin is None else pin
    asked = _asked(cores, memory_gb, gpus, concurrency, pin)
    try:
        command, rows, wall, _names = validate(command, rows, task_walltime_s)
    except BatchRefusal as exc:
        return _refused(str(exc))
    if results_dir is not None and not _RESULTS_DIR.match(results_dir):
        return _refused(f"results_dir {results_dir!r} is not a plain absolute path (or one under $HOME / ~)")
    env_rec, env_said, env_refusal = await _batch_env(app, env)
    if env_refusal is not None:
        return env_refusal
    pre = app.shapes.get("compute")
    approved = pre is not None and pre.spend_confirmed and pre.reaped is None
    derived: sz.DerivedBlock | None = None
    if not approved and not pilot:
        # SIZE FIRST, the sbatch way: with no block, its size comes from the rows, before any spend question
        shape_ = _partition_shape(app)
        fixed = _fixed_workers(app)
        if asked is None:
            return _needs_sizing(rows=len(rows), missing=["cores", "memory_gb", "concurrency"],
                                 reason="no block is confirmed yet, and its size comes from the rows",
                                 facts=facts_of(None, shape_, workers_fixed=fixed))
        if not asked.concurrency:
            return _needs_sizing(rows=len(rows), missing=["concurrency"], sizing=asked,
                                 reason="a block derived from the rows needs a concurrency: how many rows at once",
                                 facts=facts_of(None, shape_, workers_fixed=fixed))
        try:
            derived = sz.derive_block(asked, shape=shape_, workers_fixed=fixed)
        except sz.SizingRefusal as exc:
            return _refused(str(exc))
    # a yes starts a block derived from the rows only when an answer of this process quoted exactly it (review round
    # 2: an agent's FIRST call, with the yes the user gave to the session's default terms, had started a derived block
    # no answer named — smaller there; 8 cores × 8 at once is 65 CPUs): otherwise this call quotes it, starting nothing.
    # Exactly it: on this facility, endpoint, partition and account too (`_quote_key`, review round 3)
    unseen = derived is not None and confirm_spend and _quote_key(app, derived) not in app.batch_quoted
    st = await ensure_up(app, confirm_spend and not unseen, size=derived)
    if (derived is not None and st.status in ("needs_confirmation", "needs_account")
            and not _is_derived(st.block, derived)):
        # the facility would not take the derived size (a partition's caps, a facility template that renders none
        # of it): its own refusal, never a spend question about another block — nor one the yes could not answer
        return _refused("the block derived from the rows cannot be asked for here", notice=st.notice)
    if st.status in ("needs_confirmation", "needs_account"):
        out = BatchStatus(phase=st.status, tasks=len(rows), block=st.block, session_spend=st.session_spend,
                          reason="the compute block's spend is not confirmed" if st.status == "needs_confirmation"
                          else "the facility needs an allocation account for the block",
                          notice=f"{st.notice or ''} Nothing was recorded: once the user confirms, call run_batch "
                                 "again (with confirm_spend=True, or after ensure_endpoint_up(confirm_spend=True)).")
        if derived is not None and asked is not None:
            words = derived.words(asked)
            if out.block is not None:
                out.block.derived_from = words
                app.batch_quoted.add(_quote_key(app, derived))   # these terms are now shown: the next yes starts them
            fixed = _fixed_workers(app)
            out.sizing = _sizing_model(asked, derived=True)
            out.sizing.slots = asked.concurrency
            mem = f"{derived.memory_gb} GB" if derived.memory_gb else "the node's memory"
            unsaid = (" This yes was for a block no answer had shown yet, so nothing started: these are its terms — "
                      "with the user's yes to THEM, send the same call again (confirm_spend=True)." if unseen else "")
            b0 = out.block
            held = b0.cores_per_node if b0 is not None and b0.cores_asked == derived.cores else None
            cpus = (f"{derived.cores} CPUs — raised to {held}, its memory's per-core share (the terms below say it)"
                    if held and held > derived.cores else f"{derived.cores} CPUs")
            out.notice = (f"The block derived from the batch: {words} = {cpus}, {mem}"
                          + (f", {derived.gpus} GPU(s)" if derived.gpus else "") + ", one node, "
                          + (f"{derived.workers} workers ({derived.workers - 1} rows at once and one for interactive "
                             "commands)" if derived.workers else
                             f"the facility's own {fixed} workers per node" if fixed else
                             "the facility's own workers per node (measured once it runs)")
                          + f".{unsaid} {out.notice}")
            b = out.block
            if b is not None and b.whole_node and b.cores_per_node:
                fits = min((b.cores_per_node - 1) // asked.cores, sz.WIDTH_CAP)
                out.notice = (f"This partition hands out whole nodes only: the block is a whole node "
                              f"({b.cores_per_node} CPUs) and bills as one — up to {fits} rows of {asked.cores} CPUs "
                              f"would fit it at once (concurrency={fits}), not only the {asked.concurrency} asked. "
                              + out.notice)
        elif pilot:
            out.notice = (f"A pilot of {pilot} row(s) runs alone on this block — the partition's proposed size, said "
                          f"in the terms above — then {_pilot_then(pilot, len(rows))}. {out.notice}")
        return out
    rt = app.shapes.get("compute")
    if st.status not in ("up", "provisioning") or rt is None or app.state.endpoint_id is None:
        return _refused(f"the compute block is not available ({st.status}): {st.notice or ''}".strip())
    block_wall = _parse_hhmmss(rt.user_endpoint_config.get("walltime"))
    if block_wall and wall > block_wall - MARGIN_S:
        fits = int(block_wall - MARGIN_S)
        return _refused(f"task_walltime_s {wall:g} s does not fit the block: its walltime is {int(block_wall)} s, and "
                        f"a task needs task_walltime_s + {MARGIN_S:g} s of it left to be admitted, so this batch would "
                        f"never start a row. Ask for a longer block, or rows of at most {fits} s.")
    measure = measure_of(app, rt)
    if (why := _multi_node(rt, measure)) is not None:
        return _refused(why, notice=_MULTI_NODE_NOTE)
    # the rows' size on an approved block: what the call gave, checked against what the block MEASURED; none given
    # on a CPU-only block: 1 CPU each, pinned, the block's share of memory, as many as fit (said so); a GPU block asks
    defaulted: list[str] = []
    sized = asked
    if asked is None and not pilot:
        if measure is not None and measure.gpu_ids:
            return _needs_sizing(rows=len(rows), missing=["cores", "gpus", "memory_gb"],
                                 reason=f"this block has {len(measure.gpu_ids)} GPU(s): say how many each row takes "
                                        "(gpus=0 for none), and its cores and memory",
                                 facts=facts_of(measure, workers_fixed=_fixed_workers(app)))
        sized = sz.Sizing(cores=1, pin=pin)
        defaulted = ["cores", "memory_gb", "concurrency"]
    elif asked is None:
        sized = sz.Sizing(cores=1, pin=pin)
    elif asked.memory_mb is None:
        defaulted = ["memory_gb"]   # the block's share: a kill at it asks, as any default does
    assert sized is not None
    capped = ""
    memory_mb = sized.memory_mb
    if measure is not None and pilot and asked is not None:
        # the pilot runs with the whole block, but the rows it sizes must fit it at all (review F5c: a GPU pilot on a
        # block with fewer GPUs sat `admitting`, silent)
        f = sz.fit(measure, dataclasses.replace(asked, concurrency=None))
        if f.why_not:
            return _refused(f.why_not, notice=_would_need(asked))
    if measure is not None and not pilot:
        f = sz.fit(measure, sized)
        if f.why_not:
            return _refused(f.why_not, notice=_would_need(sized))
        memory_mb = f.memory_mb
        if sized.concurrency and f.slots < sized.concurrency:
            capped = (f" At most {f.slots} at once fit this block (bound by its {f.bound_by}), not the "
                      f"{sized.concurrency} asked: {_would_need(sized)}.")
    bid = _new_id()
    rd = results_dir or f"{app.scratch_root.rstrip('/')}/batches"
    if not _RESULTS_DIR.match(batch_dir(rd, bid)):
        return _refused(f"the default results directory {rd!r} cannot be used; pass results_dir=")
    led = ledger_of(app)
    # the block's config retired (a stop released it, a reap found it gone) is decided HERE, before anything is recorded
    # (review round 3: the batch was recorded on a block this call's yes had just built, then paused to ask for a
    # second yes while the block billed). The yes counts for the config, as ensure_endpoint_up's yes after a stop
    # starts a block on it and as a resume's yes takes it back; with no yes on the call, nothing is recorded and one
    # question is asked
    if (retired := led.retired(app.state.endpoint_id, uec_hash(rt))) is not None:
        if not confirm_spend:
            return BatchStatus(phase="needs_confirmation", tasks=len(rows), block=st.block,
                               session_spend=st.session_spend, reason="the block's config was retired",
                               notice=f"The block's config was retired ({retired}): a new batch runs on it only with "
                                      "the user's yes — the same call with confirm_spend=True. Nothing was recorded.")
        led.unretire(app.state.endpoint_id, uec_hash(rt))
    owner = owner_of(app)
    run = _Run(bid, rt, runner=_batch_runner(app, rt), runner_hash=uec_hash(rt), ensure_up=ensure_up)
    _note_block_from_canary(app, run, rt)
    cap = capacity_for(run.workers_seen or workers_of(rt))
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall, capacity=cap, results_dir=rd,
                  idempotent=idempotent, endpoint_id=app.state.endpoint_id, uec_hash=uec_hash(rt),
                  session_id=session_id, owner=owner, facility=app.machine,
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], now=_now(),
                  cores=sized.cores, memory_mb=memory_mb, gpus=sized.gpus, concurrency=sized.concurrency,
                  pin=sized.pin, pilot=pilot, sized=asked is not None or bool(pilot), sizing_defaulted=defaulted,
                  env=env_rec)
    if run.block_job:   # the block its first check saw, on the record (a restart's presumption counts from it)
        led.add_block_seen(bid, run.block_job)
    app.batches[bid] = run
    async with app.lock:
        admitted = _admit_locked(app, run)
    _start_loop(app, run)
    out = _status_of(app, bid, detail="summary", offset=0, limit=50)
    out.admitted = admitted
    out.block = st.block
    if out.block is not None and derived is not None and asked is not None:
        out.block.derived_from = derived.words(asked)
        if out.sizing is not None:
            out.sizing.derived = True
    dashed = dash_rows(command, rows, _names)
    if dashed:
        shown = ", ".join(str(i) for i in dashed[:10]) + ("…" if len(dashed) > 10 else "")
        out.notice = ((out.notice or "") + f" Row(s) {shown} give a placeholder a value starting with '-': a command "
                      "may read it as an option. Put `--` before the placeholder (`rm -- {f}`), or give paths as "
                      "`./-name`.")
    s = out.sizing
    if pilot:
        how = f"a pilot first: {pilot} row(s) alone with the whole block, then {_pilot_then(pilot, len(rows))}"
    elif s is not None and s.slots is not None:
        how = (f"at most {s.slots} out at once ({s.cores} CPU{'s' if s.cores != 1 else ''}"
               + (f", {s.memory_gb:g} GB" if s.memory_gb else "") + (f", {s.gpus} GPU(s)" if s.gpus else "")
               + f" each{', pinned' if s.pin else ''}; bound by the block's {s.bound_by}, one worker kept for your "
               "interactive commands)")
    else:
        how = (f"at most {out.capacity} out at once (the block's workers less one kept for your interactive "
               "commands; the block's size is measured when its check answers)")
    if defaulted:
        how += (". Sized by default — 1 CPU per row, pinned, and the block's share of memory: a row that needs more "
                "threads runs slower, and one over its memory is stopped and the batch asks; pass cores= / "
                "memory_gb= to size the rows yourself")
    out.notice = (f"{bid}: {len(rows)} row(s) accepted; {admitted} admitted now, {how}.{capped} Results land in "
                  f"{batch_dir(rd, bid)}. Follow "
                  f"it with status('{bid}', wait_s=60); stop it with cancel('{bid}'). " + (out.notice or "")).strip()
    if env_said:   # the batch's own built env, said as the session's would be (review S14)
        out.notice = f"{out.notice} The batch's env: {env_said}"
    return out


def _merged(b: dict[str, Any], named: dict[str, Any]) -> sz.Sizing:
    """A resize over the stored size: only what the call names changes (review F4: a resize of cores and memory had
    dropped the rows' GPUs, reset their cores, re-enabled the pin); memory, unnamed, is the block's share again (the
    default, as ruled — it was sized for the old rows). While a pilot runs, the batch row holds the WHOLE block's size:
    the user's own (`pilot_saved`) is what a resize merges over (review R2-A)."""
    base = json.loads(b.get("pilot_saved") or "null") or b
    return sz.Sizing(cores=int(named.get("cores", base.get("cores") or 1)),
                     memory_mb=round(float(named["memory_gb"]) * 1024) if "memory_gb" in named else None,
                     gpus=int(named.get("gpus", base.get("gpus") or 0)),
                     concurrency=named.get("concurrency", base.get("concurrency")),
                     pin=bool(named.get("pin", b.get("pin", 1))))


def _rederive(app: AppCtx, b: dict[str, Any], pre: ShapeRuntime | None) -> tuple[sz.DerivedBlock, sz.Sizing] | None:
    """A batch resumed with no block confirmed in this session (a server restart, a stop): when the user sized its rows
    with a concurrency, the block derived from them again (`sizing.derive_block`, as size first derives it) and that
    size — review G2: the yes had confirmed the new session's DEFAULT block, and the batch lost its own. None: the
    session's confirmed block serves (a reaped one keeps the batch's own config), or nothing to derive from (an unsized
    batch, a pilot, no concurrency)."""
    if pre is not None and pre.spend_confirmed:
        return None
    if not b.get("sized") or b.get("cores") is None:
        return None
    base = json.loads(b.get("pilot_saved") or "null") or b
    if not base.get("concurrency") or (b.get("pilot") and not b.get("pilot_saved")):
        return None
    defaulted = json.loads(b.get("sizing_defaulted") or "[]")
    s = sz.Sizing(cores=int(base.get("cores") or 1),
                  memory_mb=None if "memory_gb" in defaulted else base.get("memory_mb"),
                  gpus=int(base.get("gpus") or 0), concurrency=int(base["concurrency"]), pin=bool(b.get("pin", 1)))
    try:
        return sz.derive_block(s, shape=_partition_shape(app), workers_fixed=_fixed_workers(app)), s
    except sz.SizingRefusal:
        return None


def _pilot_then(pilot: int, rows: int) -> str:
    """What a pilot's batch does once its pilot rows ran (review round 2's addendum: a pilot of every row had been said
    to stop for a size, and ran to `done` with no proposal)."""
    if pilot >= rows:
        return ("the batch runs to its end (the pilot is every row): its result reports each row's use (peak_rss_mb, "
                "cpu_s, wall_s) and the size that use suggests (`proposal`) — a size for the next batch")
    return "it stops at needs_sizing with a size proposed from what they used"


def _pilot_done_proposal(app: AppCtx, run: _Run, b: dict[str, Any]) -> None:
    """A pilot batch that ran to its end with its pilot never closed (the pilot was every row): the user's own size
    restored, and the size its rows' use suggests recorded as its `proposal` — the done answer carries it, as a pilot's
    pause does (sizing.pilot_proposal)."""
    led = ledger_of(app)
    bid = run.batch_id
    saved = json.loads(b.get("pilot_saved") or "null")
    if saved:
        _restore_pilot(led, bid, saved)
    measure = measure_of(app, run.rt, run)
    ran = [t for t in led.tasks(bid, states=TERMINAL) if int(t.get("attempt") or 0) > 0]
    if measure is None or not ran:
        return
    p = sz.pilot_proposal([_use_of(t) for t in ran], measure, gpus=int((saved or b).get("gpus") or 0))
    led.update_batch(bid, proposal=json.dumps({"cores": p.cores, "memory_gb": p.memory_gb, "gpus": p.gpus,
                                               "concurrency": p.concurrency, "evidence": p.evidence}, default=str))


def _derived_key(d: sz.DerivedBlock) -> tuple[Any, ...]:
    """A derived block's size, comparable (`_quote_key`)."""
    return (d.cores, d.memory_gb, d.gpus, d.workers, d.nodes, d.whole_node)


def _quote_key(app: AppCtx, d: sz.DerivedBlock) -> tuple[Any, ...]:
    """The terms a yes to a derived block would start it on, comparable: the facility and the endpoint bound, the
    partition and account the block goes out with, and its size — what an answer quoted is what a yes starts
    (`AppCtx.batch_quoted`). Review round 3: keyed by the size alone, a quote outlived its facility, account and
    partition (a yes after a re-bind started 65 CPUs on another account that no answer of that binding had named)."""
    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    return (app.machine or getattr(app.facility, "name", None), app.state.endpoint_id, uec.get("partition"),
            uec.get("account"), *_derived_key(d))


async def _resume(app: AppCtx, bid: str, *, ensure_up: EnsureUp, confirm_spend: bool,
                  resize: dict[str, Any] | None = None) -> BatchStatus:
    if not _ID.match(bid):
        return _refused(f"{bid!r} is not a batch id (batch-<12 hex>)", bid=bid)
    led = ledger_of(app)
    if not led.has_batch(bid):
        return _refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: a campaign's batch resumes with its campaign
        from . import pool

        return await pool.resume_batch(app, bid, confirm_spend=confirm_spend)
    owner = owner_of(app)
    if bid not in app.batches:
        # a batch this process does not run: taken over as a restart's is (`_adopt`) — one that was admitting is paused
        # first, so only the user's yes (confirm_spend) resumes it (rule 4: its spend lived in the dead process)
        if _adopt(app, bid) is None:
            lease = led.holder(bid)
            return _refused(f"{bid} is held by another hpc-bridge server ({lease.holder}, heartbeat "
                            f"{int(_now() - lease.heartbeat)} s ago): only that server admits for it. "
                            f"status('{bid}') reads it from here.", bid=bid)
    elif not led.take_lease(bid, owner, now=_now()).ok:
        app.batches.pop(bid, None)
        return _refused(f"{bid} is held by another hpc-bridge server now: status('{bid}') reads it from here.", bid=bid)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        if resize:   # never ignored without a word (review round 3: a done pilot names "a size for the next batch")
            sizes = ", ".join(f"{k}={v}" for k, v in resize.items())
            return _refused(f"{bid} is {b['state']}: it has no rows left to run, so a size changes nothing there — "
                            f"start a new batch with it: run_batch(command=…, rows=…, {sizes})", bid=bid)
        return _status_of(app, bid)
    if (rec := _env_rec(b)) is not None:
        if rec.get("unbuildable"):   # never another yes that cannot work (review S1): only another env mends it
            return _refused(f"{bid}'s env cannot be used ({rec['unbuildable']}): a yes cannot mend it — the user must "
                            f"change the env: cancel('{bid}', 'abort'), then run the batch again with a working env",
                            bid=bid)
        if confirm_spend and env_mod.record_state(app, rec) == "failed" and env_mod.rebuild_record(app, rec):
            # the user's yes after a failed rebuild tries it ONCE more (review S1); a second failure is final
            led.update_batch(bid, env=json.dumps({**rec, "retried": True}))
            b = led.batch(bid)
    pre = app.shapes.get("compute")
    if resize is not None:
        # the rows' new size, for the backlog (rows out keep what they hold) — merged over the stored one, checked
        # against the block as measured, and recorded BEFORE any spend question: it changes no block (review F8: an
        # unconfirmed block's question had dropped it)
        merged = _merged(b, resize)
        m = measure_of(app, pre, app.batches.get(bid))
        if m is not None and pre is not None:
            if (why := _multi_node(pre, m)) is not None:
                return _refused(why, bid=bid, notice=_MULTI_NODE_NOTE)
            f = sz.fit(m, merged)
            if f.why_not:
                return _refused(f.why_not, bid=bid, notice=_would_need(merged))
        led.update_batch(bid, cores=merged.cores, memory_mb=merged.memory_mb, gpus=merged.gpus,
                         concurrency=merged.concurrency, pin=int(merged.pin), sized=1, pilot=0, proposal=None,
                         pilot_saved=None, size_owed=0,
                         sizing_defaulted=json.dumps(["memory_gb"] if merged.memory_mb is None else []))
        b = led.batch(bid)
    # the size still owed is the LEDGER's — the sizing pause's flag, its pending proposal — never the state alone: a
    # pause that had overwritten needs_sizing let a yes resume the rows at the size that was the problem (review R2-B)
    sizing_wanted = resize is None and (b["state"] == "needs_sizing" or bool(b.get("size_owed"))
                                        or bool(b.get("proposal")))
    # the yes is owed when the block is not confirmed, or when the batch's own record says so (a pause while it waited
    # for its size, a restart's adoption: `needs_yes`) — this process may have confirmed its block for other work
    unconfirmed = pre is None or not pre.spend_confirmed or pre.reaped is not None or bool(b.get("needs_yes"))
    resumes = False
    if resize is not None and b["state"] == "needs_sizing":
        # the size is in: out of needs_sizing NOW, before the block is asked for (review R2-J: a block that did not
        # answer as up left it there, and the yes then asked for the size again) — what is left is the yes, or nothing
        yes = b.get("needs_yes")
        why = (f"its rows' size is recorded; the block needs the user's yes — {yes}" if yes else
               "its rows' size is recorded; the block needs the user's yes" if unconfirmed else
               "its rows' size is recorded, but the block did not answer as up when it was: "
               f"run_batch(batch_id='{bid}', confirm_spend=True) resumes it")
        led.update_batch(bid, state="needs_confirmation", pause_reason=why, needs_yes=None)
        led.event(bid, "batch.pause", {"reason": why})
        resumes = not unconfirmed   # a size that fits the confirmed block needs no new yes
        b = led.batch(bid)
    if sizing_wanted and not confirm_spend:
        out = _status_of(app, bid)
        # never the size and the yes in one call where the block is not confirmed: the size first — its answer quotes
        # the block it needs — then the user's yes for THAT block (review round 1: the one-call form started a block no
        # answer had shown)
        both = (f"its size first, {_resize_call(bid, int(b.get('gpus') or 0))} — the answer quotes the block it needs —"
                f" then the user's yes for that block: run_batch(batch_id='{bid}', confirm_spend=True)" if unconfirmed
                else _resize_call(bid, int(b.get("gpus") or 0)))
        out.notice = (f"{bid} waits for its rows' size ({b['pause_reason']}): {both}. " + (out.notice or "")).strip()
        return out
    # its block gone (no block confirmed in this session: a server restart, a stop), a batch whose rows the user sized
    # asks for the block derived from them again, as size first did — never the session's default (review G2)
    again = _rederive(app, b, pre)
    derived, sized_as = again if again is not None else (None, None)
    quoted = derived is not None and _quote_key(app, derived) in app.batch_quoted
    asked_yes = not confirm_spend and b["state"] == "needs_confirmation" and not resumes
    if derived is not None and sized_as is not None and (asked_yes or (confirm_spend and not quoted)):
        # the yes is asked for THAT block: its terms first, and a yes starts only a block an answer of this process
        # showed (review round 1: after a restart, a new size and the yes in one call had started a 65-CPU block
        # nobody saw) — a yes for another, or for none shown, is answered with the terms
        st0 = await ensure_up(app, False, size=derived)
        if st0.block is None or not _is_derived(st0.block, derived):
            return _refused("the block derived from the batch's rows cannot be asked for here", bid=bid,
                            notice=st0.notice)
        app.batch_quoted.add(_quote_key(app, derived))
        out = _status_of(app, bid)
        out.phase, out.block = "needs_confirmation", st0.block
        out.block.derived_from = derived.words(sized_as)
        kept = " Its new size is recorded." if resize is not None else ""
        unseen = (" This yes was for a block no answer had shown yet, so nothing started." if confirm_spend else "")
        out.notice = (f"{bid}'s block is gone; it resumes on the block derived from its rows again — "
                      f"{derived.words(sized_as)} (`block`: its terms) — once the user says yes to THAT block: "
                      f"run_batch(batch_id='{bid}', confirm_spend=True).{kept}{unseen} {st0.notice or ''}").strip()
        return out
    if asked_yes:
        out = _status_of(app, bid)
        kept = " Its new size is recorded." if resize is not None else ""
        out.notice = (f"{bid} is paused ({b['pause_reason']}); it resumes only on the user's yes: "
                      f"run_batch(batch_id='{bid}', confirm_spend=True).{kept} " + (out.notice or "")).strip()
        return out
    if (confirm_spend and pre is not None and pre.reaped and b["state"] in ("needs_confirmation", "needs_sizing")
            and "reaped" in str(b["pause_reason"] or "")):
        # the batch's own pause already told the user the block was reaped (its reason names it): this yes is for
        # the new block, given knowing the old one is gone — the first call to find the reap was the batch's
        pre.reap_told = True
    st = await ensure_up(app, confirm_spend, size=derived)
    if derived is not None and st.status in ("needs_confirmation", "needs_account") and not _is_derived(st.block,
                                                                                                       derived):
        return _refused("the block derived from the batch's rows cannot be asked for here", bid=bid,
                        notice=st.notice)
    if derived is not None and sized_as is not None and st.block is not None:
        st.block.derived_from = derived.words(sized_as)
    if st.status in ("needs_confirmation", "needs_account"):
        if resumes:   # the block was confirmed when the size came, and is not now: the size is in, the yes is not
            pause(app, bid, "its rows' size is recorded; the block needs the user's yes")
        out = _status_of(app, bid)
        out.phase, out.block = st.status, st.block
        kept = (f" Its new size is recorded: run_batch(batch_id='{bid}', confirm_spend=True) resumes it once the user "
                "says yes." if resize is not None else "")
        out.notice = f"{st.notice or ''} {bid} stays paused until the block is confirmed.{kept}".strip()
        return out
    rt = app.shapes.get("compute")
    if st.status not in ("up", "provisioning") or rt is None or app.state.endpoint_id is None:
        out = _status_of(app, bid)
        out.notice = f"the compute block is not available ({st.status}): {st.notice or ''}".strip()
        return out
    if sizing_wanted:   # the yes came (the block is confirmed), but not the size: the batch still waits for it
        # the yes is given: what is owed now is the size alone (needs_sizing, whatever a pause had said)
        base, yes = str(b["pause_reason"] or ""), b.get("needs_yes")
        if yes and base.endswith(_yes_too(yes)):
            base = base[: -len(_yes_too(yes))]
        led.update_batch(bid, state="needs_sizing", pause_reason=base, needs_yes=None, size_owed=1)
        out = _status_of(app, bid)
        out.block = st.block
        out.notice = (f"The block is confirmed; {bid} still waits for its rows' size ({base}): "
                      f"{_resize_call(bid, int(b.get('gpus') or 0))}. " + (out.notice or "")).strip()
        return out
    h = uec_hash(rt)
    if confirm_spend:
        led.unretire(app.state.endpoint_id, h)   # the user's yes is consent to this block's config again
    run = app.batches.get(bid)
    if run is None or run.rt is not rt:
        old = run
        run = _Run(bid, rt, runner=_batch_runner(app, rt), runner_hash=uec_hash(rt))
        if old is not None:   # results of tasks sent on the old block still settle through their own futures
            run.futures, run.guards, run.sent_on = old.futures, old.guards, old.sent_on
            run.sent_job, run.old_runners = old.sent_job, old.old_runners + ([old.runner] if old.runner else [])
            run.adopted = old.adopted   # rows a dead server queued are still reconciled after the resume
            run.old_uep, run.old_uep_until, run.old_uep_hash = old.old_uep, old.old_uep_until, old.old_uep_hash
            run.switched_left, run.relaunched = old.switched_left, old.relaunched
            if old.loop is not None and not old.loop.done():
                old.loop.cancel()
        app.batches[bid] = run
    run.ensure_up = ensure_up
    if run.block_end_at is None:   # never over what a result said since: a check can be older than that
        _note_block_from_canary(app, run, rt)
    led.update_batch(bid, state="admitting", pause_reason=None, uec_hash=h, endpoint_id=app.state.endpoint_id,
                     cancel_requested=None, needs_yes=None)
    led.event(bid, "batch.resume", {"by": str(owner)})
    _journal({"event": "batch.resume", "batch_id": bid})
    wall = float(led.batch(bid)["task_walltime_s"])
    if confirm_spend and run.remaining() is not None and not admit_ok(run.remaining(), wall):
        run.next_block = True   # the block in front cannot take a row: the yes is for the next one
        receipt = await _maybe_switch(app, run)
        if receipt is not None:
            st = receipt
    async with app.lock:
        admitted = _admit_locked(app, run)
    _start_loop(app, run)
    out = _status_of(app, bid)
    out.admitted, out.block = admitted, st.block
    out.notice = f"{bid} resumed: {admitted} admitted now. " + (out.notice or "")
    return out


async def status(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50,
                 wait_s: float = 0.0) -> BatchStatus:
    if not isinstance(bid, str) or not _ID.match(bid):
        kind = bid.split("-", 1)[0] if isinstance(bid, str) and "-" in bid else ""
        return _refused(f"{bid!r} is no batch id (batch-<12 hex>)" + (f"; {kind}- ids come with a later phase"
                                                                       if kind == "job" else ""), bid=None)
    if detail not in ("summary", "failed", "page"):
        return _refused(f"detail must be summary, failed or page, not {detail!r}", bid=bid)
    try:
        led = ledger_of(app)
    except LedgerError as exc:
        return _refused(str(exc), bid=bid)
    if not led.has_batch(bid):
        return _refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: its campaign's pool runs it (hpc_bridge.pool)
        from . import pool

        return await pool.status_batch(app, bid, detail=detail, offset=offset, limit=limit, wait_s=wait_s)
    run = app.batches.get(bid)
    if run is None:
        run = _adopt(app, bid)
    if run is not None:
        wait = max(0.0, min(float(wait_s or 0.0), MAX_WAIT_S))
        deadline = time.monotonic() + wait + CALL_BUDGET_S
        busy = False
        # the baseline is the batch as the call found it: a change the call's own first pass makes (its last rows
        # collected, the batch done) ends the wait too (review round 1)
        before = _change_key(led, bid)
        try:
            await tick(app, bid, deadline=deadline, lock_wait_s=min(CALL_BUDGET_S, LOCK_WAIT_S))
        except PassBusy:
            busy = True
        if app.batches.get(bid) is run and isinstance(run, _Run):
            _start_loop(app, run)   # the steps a tool call leaves (a switch, a block check) are the loop's
            if wait > 0 and not busy:
                busy = await _wait_for_change(app, run, wait, deadline, before)
        out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
        if busy:
            out.notice = (out.notice or "") + _BUSY_NOTE
        return out
    return _status_of(app, bid, detail=detail, offset=offset, limit=limit)


def _change_key(led: Ledger, bid: str) -> tuple[Any, ...]:
    """What status(wait_s) waits to see change: the phase (a pause, a drain, the batch's end), and the rows that need
    the agent — failed, lost (or presumed so), of unknown fate. A row that completes, or one admitted, does not end
    the wait: the demo of 2026-11-03 spent one status call, and one agent turn, per row of a 20-row batch."""
    c = led.counts(bid)
    return (led.batch(bid)["state"], *(c.get(k, 0) for k in ("failed", "lost", "presumed_lost", "submit_unknown")))


def _settled(led: Ledger, run: _Run) -> bool:
    """Nothing more can happen without the user: the batch admits nothing (done, cancelled, paused or drained) and
    nothing of it is out (review round 1: a drained or aborted batch's last rows settle `done` / `cancelled`, which
    `_change_key` does not watch, so its wait slept to the end)."""
    bid = run.batch_id
    return led.batch(bid)["state"] != "admitting" and not _out_now(led.counts(bid)) and not run.futures


async def _wait_for_change(app: AppCtx, run: _Run, wait: float, deadline: float,
                           before: tuple[Any, ...] | None = None) -> bool:
    """Until the phase changes or a row needs the agent (`_change_key`, against `before`: the batch as the call found
    it), or nothing more can happen (`_settled`), or `wait` is up — rows that complete cleanly are reported, never
    waited on. The background loop does the passes when it runs; otherwise this call does, as the loop would. Returns
    whether a pass was found busy (the answer says so)."""
    led = ledger_of(app)
    bid = run.batch_id
    if before is None:
        before = _change_key(led, bid)
    if _change_key(led, bid) != before or _settled(led, run):
        return False
    end = time.monotonic() + wait
    while (left := end - time.monotonic()) > 0 and app.batches.get(bid) is run:
        looping = run.loop is not None and not run.loop.done()
        run.wake.clear()
        try:
            await asyncio.wait_for(run.wake.wait(), timeout=min(left, 0.5 if looping else TICK_S))
        except TimeoutError:
            pass
        if not looping:
            try:
                await tick(app, bid, deadline=deadline)
            except PassBusy:
                return True
        if _change_key(led, bid) != before or _settled(led, run):
            return False
    return False


def _adopt(app: AppCtx, bid: str) -> _Run | None:
    """A batch this process does not run: take its lease when the holder is gone (a stale heartbeat, a dead pid on
    this host) — to collect, never to admit: a batch that was admitting asks again (spend lived in that process)."""
    led = ledger_of(app)
    lease = led.take_lease(bid, owner_of(app), now=_now())
    if not lease.ok:
        return None
    b = led.batch(bid)
    run = _Run(bid, None, adopted=True)
    app.batches[bid] = run
    if b["state"] in ("admitting", "needs_sizing"):
        # one waiting for its size owes the yes as well (`pause` keeps it at needs_sizing): a resize alone never
        # resumes it on whatever block this process has confirmed for other work (review R2-I)
        pause(app, bid, f"the hpc-bridge server that ran {bid} stopped (a restart): its spend confirmation lived in "
                        "that process, so admission resumes only on the user's yes")
    _start_loop(app, run)   # what the dead server sent is collected (or presumed) without a tool call
    return run


async def cancel(app: AppCtx, bid: str, *, mode: str = "drain") -> CancelResult:
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(bid), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    if not isinstance(bid, str) or not _ID.match(bid):
        return CancelResult(id=str(bid), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{bid!r} is no batch id (batch-<12 hex>)")
    led = ledger_of(app)
    if not led.has_batch(bid):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"no batch {bid} in the ledger")
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: that batch alone, in its campaign
        from . import pool

        return await pool.cancel_batch(app, bid, mode)
    run = app.batches.get(bid) or _adopt(app, bid)
    b = led.batch(bid)
    if run is None:   # another live server holds it: ask it (any process may — a cancel only lowers spend)
        led.update_batch(bid, cancel_requested=mode)
        c = _counts(led, bid)
        return CancelResult(id=bid, status="draining" if _out_now(c) else "down", mode=mode,  # type: ignore[arg-type]
                            in_flight=_out_now(c),
                            notice=f"{bid} is held by another hpc-bridge server ({b['owner_host']} pid "
                                   f"{b['owner_pid']}); the {mode} was recorded in the ledger and that server applies "
                                   "it at its next pass.")
    deadline = time.monotonic() + CALL_BUDGET_S
    dropped, marker = await _apply_cancel(app, run, mode, deadline=deadline)
    busy = False
    try:
        await tick(app, bid, deadline=deadline, lock_wait_s=min(CALL_BUDGET_S, LOCK_WAIT_S))
    except PassBusy:
        busy = True
    _start_loop(app, run)
    c = _counts(led, bid)
    out = _out_now(c)
    left = _blocks_left(app, run)
    wall = int(float(b["task_walltime_s"]))
    if mode == "abort" and out and marker is None:
        how = (f"each one's wrapper sees the {CANCEL_MARKER} marker within ~2 s and kills its command (rc 143); call "
               "cancel again or status to see them settle")
    elif mode == "abort" and out:
        how = (f"the {CANCEL_MARKER} marker was not written ({marker}), so nothing has told them to stop: each runs to "
               f"its end — at most task_walltime_s ({wall} s), when its wrapper kills it — or until the block ends")
    if mode == "abort":
        word = f"aborted: {dropped} backlog row(s) cancelled; " + (
            f"{out} task(s) still in flight — {how}" if out else "nothing of it is in flight")
    else:
        word = (f"drained: admission stopped, {c.get('backlog', 0)} row(s) kept in the backlog (resume with "
                f"run_batch(batch_id='{bid}', confirm_spend=True)); " +
                (f"{out} task(s) in flight finish on their own" if out else "nothing of it is in flight"))
    tail = (f" {len(left)} block(s) of ours can still bill (the session's until stop_endpoint, or its idle release): "
            "see blocks_left." if left else "")
    return CancelResult(id=bid, status="draining" if out else "down", mode=mode,  # type: ignore[arg-type]
                        backlog_dropped=dropped, in_flight=out, blocks_left=left,
                        notice=f"{bid} {word}.{tail}" + (_BUSY_NOTE if busy else ""))


async def _apply_cancel(app: AppCtx, run: _Run, mode: str, *, deadline: float | None = None) -> tuple[int, str | None]:
    """Apply a drain or an abort. Returns (backlog rows dropped, why the CANCELLED marker was not written — None when
    it was, or when nothing was out to need it)."""
    led = ledger_of(app)
    bid = run.batch_id
    b = led.batch(bid)
    led.update_batch(bid, cancel_requested=None)
    run.next_block = False   # a cancel never asks for another block
    if mode == "drain":
        if b["state"] not in ("done", "cancelled"):
            pause(app, bid, f"drained by cancel('{bid}', 'drain'): the backlog is kept")
        return 0, None
    dropped = led.cancel_backlog(bid, now=_now())
    led.update_batch(bid, state="cancelled", pause_reason="aborted by cancel")
    led.event(bid, "batch.abort", {"backlog_dropped": dropped})
    _journal({"event": "batch.pause", "batch_id": bid, "reason": "abort"})
    if _out_now(_counts(led, bid)) or run.futures:
        ok, why = await write_cancel_marker(app, run, batch_dir(str(b["results_dir"]), bid), deadline=deadline)
        return dropped, None if ok else why
    return dropped, None


def _marker_block_why_not(app: AppCtx, run: _Run) -> str | None:
    """Why a MEP marker task may NOT be sent now, or None when it may. It is a submit: it may only go to the block the
    batch's tasks run on, while that block is confirmed, live and not ending, its config not retired, with a worker the
    batch keeps free — else it would revive the user endpoint and start a block nobody confirmed (#204's pattern), or
    wait behind the very row it is meant to end."""
    rt = app.shapes.get("compute")
    if run.runner is None or rt is None or run.rt is not rt:
        return "no confirmed block of this batch's is bound here (a restart, a stop or a switch)"
    if not rt.spend_confirmed or rt.reaped:
        return "the block's spend is no longer confirmed" + (f" (reaped: {rt.reaped})" if rt.reaped else "")
    if run.runner_hash != uec_hash(rt) or (app.state.endpoint_id is not None
                                           and ledger_of(app).retired(app.state.endpoint_id, uec_hash(rt))):
        return "the block's config was retired"
    rem = run.remaining()
    if rem is None or rem < MARKER_MIN_REMAINING_S:
        return "the block's remaining walltime is unknown or nearly gone"
    if (run.workers_seen or workers_of(rt) or 1) <= 1:
        return ("the block has one worker, which the batch's task holds: a marker task would wait behind the very row "
                "it is meant to end")
    return None


async def write_cancel_marker(app: AppCtx, run: _Run, results_dir: str, *,
                              deadline: float | None = None) -> tuple[bool, str]:
    """The CANCELLED marker in the batch's own directory, which each running wrapper watches: over the free login shape
    on an SSH endpoint; on a facility MEP as ONE small task on the batch's confirmed, live block
    (`_marker_block_why_not`) — never a second while one is out. Returns (written, why not)."""
    cmd = f"mkdir -p {quoted_dir(results_dir)} && touch {quoted_dir(results_dir)}/{CANCEL_MARKER} && echo HPCB_MARKED"
    try:
        if _has_login_shape(app) and login_runner is not None:
            out = await login_runner(app)(cmd)
            if "HPCB_MARKED" in (out.stdout or ""):
                return True, ""
            return False, "the login shape did not answer for it"
        if run.marker_written:   # a marker is never taken back: no second task for it
            return True, ""
        fut = run.marker_future
        if fut is None:
            if (why := _marker_block_why_not(app, run)) is not None:
                return False, why
            rt = app.shapes.get("compute")
            guard = warmth._new_guard(rt) if rt is not None else None
            fut = run.marker_future = run.runner.submit(session_shell.guard_prefix(guard) + cmd)
        budget = MARKER_WAIT_S if deadline is None else max(0.0, min(MARKER_WAIT_S, deadline - time.monotonic()))
        try:
            res = await asyncio.to_thread(fut.result, budget)
        except TimeoutError:
            return False, (f"its task was sent to the block but has not run within {int(budget)} s — no other is "
                           "sent; it lands once a worker frees")
        run.marker_future = None
        if "HPCB_MARKED" in _shell_fields(res)[1]:
            run.marker_written = True
            return True, ""
        return False, "its task ran but did not write it (another block answered, or the results dir is unwritable)"
    except Exception as exc:  # noqa: BLE001 - the marker is best effort; the answer says the tasks are still out
        run.marker_future = None
        print(f"hpc-bridge: the cancel marker could not be written ({type(exc).__name__}: {exc})", file=sys.stderr)
        return False, f"{type(exc).__name__}: {exc}"


def _iso(wall: float | None) -> str | None:
    return None if wall is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(wall))


def _blocks_left(app: AppCtx, run: _Run) -> list[BlockLeft]:
    """Every block of ours that can still bill: the session's confirmed block; the ones a stop, detach, reconnect or
    switch left draining on this endpoint (`app.left_blocks`, a facility endpoint's); the one the batch's next-block
    switch left to run out its last minutes; a block the facility started for a task of ours after the confirmed one
    went; and, for a while after a reap, the reaped block's user endpoint, which may start a pilot for the task that
    was out on it."""
    out: list[BlockLeft] = []
    named: set[str] = set()
    ssh = _has_login_shape(app)
    rt = app.shapes.get("compute")
    if rt is not None and rt.spend_confirmed:
        job = rt.block_job or run.block_job
        how = ("stop_endpoint() releases it" if ssh else
               "the facility idle-releases it once no work is sent (nothing here can cancel it); the user's own "
               f"scancel {job} ends it now" if job else "the facility idle-releases it once no work is sent")
        out.append(BlockLeft(job_id=job, bill_until=_iso(run.block_end_at), how_to_end=how))
        if job:
            named.add(str(job))
    now_m, now_w = time.monotonic(), _now()
    for left in warmth._prune_left(app):
        if left.endpoint_id not in (None, app.state.endpoint_id) or (left.job and left.job in named):
            continue
        until = None if left.until is None else now_w + (left.until - now_m)
        what = "a check of ours still queued there" if left.kind == "check" else f"left draining by a {left.how}"
        out.append(BlockLeft(job_id=left.job, bill_until=_iso(until), how_to_end=(
            f"{what}: the facility idle-releases it once no work is sent (nothing here can cancel it)"
            + (f"; the user's own scancel {left.job} ends it now" if left.job else ""))))
        if left.job:
            named.add(str(left.job))
    for job, end in run.switched_left:   # a job unknown here is never taken for another block: always listed
        if (end is None or end > now_w) and not (job and str(job) in named):
            out.append(BlockLeft(job_id=job, bill_until=_iso(end), how_to_end=(
                "the block in front when the batch moved to the next one: it runs out its last minutes with nothing of "
                "ours on it" + ("; stop_endpoint() cancels it" if ssh else f"; the user's own scancel {job} ends it"))))
            if job:
                named.add(str(job))
    for job in run.relaunched:
        if job not in named:
            out.append(BlockLeft(job_id=job, how_to_end=(
                "the facility started it for a task of ours that reached it after the confirmed block went; it "
                "idle-releases once no work is sent" + ("; stop_endpoint() cancels it" if ssh else
                                                        f"; the user's own scancel {job} ends it now"))))
            named.add(job)
    if run.old_uep and now_w < run.old_uep_until:
        out.append(BlockLeft(job_id=None, bill_until=_iso(run.old_uep_until), how_to_end=(
            f"the reaped block's user endpoint ({run.old_uep}) may start a pilot for the task that was out on it: "
            f"hpc-bridge cancels its pilots by that marker until {_iso(run.old_uep_until)}")))
    return out


# ---- one pass: collect, settle, admit -------------------------------------------------------------------------------

def _start_loop(app: AppCtx, run: _Run) -> None:
    if not app.batch_autoloop or (run.loop is not None and not run.loop.done()):
        return
    run.loop = asyncio.get_running_loop().create_task(_loop(app, run.batch_id))


async def _loop(app: AppCtx, bid: str) -> None:
    while True:
        run = app.batches.get(bid)
        if run is None:
            return
        try:
            await tick(app, bid)
            b = ledger_of(app).batch(bid)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a pass that fails is logged; the next one tries again
            print(f"hpc-bridge: batch {bid} pass failed: {type(exc).__name__}: {exc}", file=sys.stderr)
            b = {"state": "admitting"}
        idle = not run.futures and b["state"] != "admitting" and not _still_settling(app, run)
        if idle and b["state"] in ("done", "cancelled", "needs_confirmation", "needs_sizing"):
            if run.runner is not None and b["state"] in ("done", "cancelled"):
                try:
                    run.runner.close()
                except Exception:  # noqa: BLE001
                    pass
            return
        run.wake.clear()
        try:
            await asyncio.wait_for(run.wake.wait(), timeout=TICK_S if run.futures else IDLE_TICK_S)
        except TimeoutError:
            pass


def _still_settling(app: AppCtx, run: _Run) -> bool:
    """Something of the batch may still settle without this process's futures — a row in flight it did not send (a
    restart), a submit of unknown fate — or the reaped block's user endpoint is still watched: the loop keeps going."""
    if run.old_uep and _now() < run.old_uep_until:
        return True
    try:
        c = _counts(ledger_of(app), run.batch_id)
        holding = bool(_has_login_shape(app) and ledger_of(app).unknown_holding(run.batch_id))
    except LedgerError:
        return False
    return bool(c.get("in_flight", 0) + c.get("submit_unknown", 0)) or holding


class PassBusy(Exception):
    """A tool call's pass could not start within its budget: the background loop's pass holds the batch (a block being
    confirmed, a slow lookup). The call answers from the ledger instead."""


LOCK_WAIT_S = 10.0   # the most a tool call waits for the loop's pass to finish before answering from the ledger


async def tick(app: AppCtx, bid: str, *, deadline: float | None = None, lock_wait_s: float = LOCK_WAIT_S) -> int:
    """One pass over a batch this process holds: settle what came back, reconcile unknown submits, presume or look for
    evidence, then admit what the window, the gate and the lease allow. Returns how many it admitted. `deadline`
    (monotonic): a TOOL CALL's pass — it waits for a running pass at most until then (PassBusy), never starts a
    next-block switch or a block check (the background loop's, which has no budget to keep), and skips the lookups
    that could outlast it."""
    run = app.batches.get(bid)
    if run is None:
        return 0
    if deadline is None:
        async with run.passing:
            return await _tick(app, bid, run, None)
    try:
        await asyncio.wait_for(run.passing.acquire(),
                               timeout=max(0.0, min(lock_wait_s, deadline - time.monotonic())))
    except TimeoutError:
        raise PassBusy(bid) from None
    try:
        return await _tick(app, bid, run, deadline)
    finally:
        run.passing.release()


_BUSY_NOTE = (" A pass of this batch's background loop is still running (a block being confirmed, or a slow lookup), "
              "so this answer is the ledger's view as of now.")


def _room(deadline: float | None, need_s: float) -> bool:
    return deadline is None or deadline - time.monotonic() >= need_s


async def _tick(app: AppCtx, bid: str, run: _Run, deadline: float | None = None) -> int:
    led = ledger_of(app)
    if not led.heartbeat(bid, owner_of(app)):
        app.batches.pop(bid, None)   # another process took the lease: this one reads, never admits
        return 0
    b = led.batch(bid)
    if b.get("cancel_requested"):
        await _apply_cancel(app, run, str(b["cancel_requested"]), deadline=deadline)
    _collect(app, run)
    if _room(deadline, 20):
        await _rest_pull(app, run)
        await _reconcile_unsent(app, run)
        await _reconcile(app, run)
    _presume(app, run)
    if _room(deadline, 40):
        await _evidence(app, run)
        await _release_old_uep(app, run)
        await _unknown_evidence(app, run)
    if deadline is None:   # the background loop's alone: a switch confirms a block and may take minutes
        await _maybe_switch(app, run)
        await _maybe_warm(app, run)
    async with app.lock:
        n = _admit_locked(app, run)
    _maybe_done(app, run)
    _close_old_runners(run)
    run.wake.set()
    return n


def _admit_locked(app: AppCtx, run: _Run) -> int:
    """Admit what may go now (callers hold app.lock: a stop, a switch, a teardown cannot interleave)."""
    led = ledger_of(app)
    bid = run.batch_id
    b = led.batch(bid)
    if b["state"] != "admitting" or run.switching:
        return 0
    rt = app.shapes.get("compute")
    if rt is None or (run.rt is not None and rt is not run.rt):
        pause(app, bid, "the compute block this batch ran on was released (stop_endpoint, a switch or a teardown)")
        return 0
    if run.rt is None:
        run.rt = rt
    if rt.reaped:
        pause(app, bid, f"the block is gone (reaped): {rt.reaped}")
        return 0
    if not rt.spend_confirmed:
        pause(app, bid, "the block's spend is no longer confirmed")
        return 0
    _runner_for_block(app, run, rt)
    _sync_block(app, run, rt)
    if run.block_end_at is None:
        _note_block_from_canary(app, run, rt)
    if not led.counts(bid).get("backlog", 0):
        return 0   # nothing left to admit: the gate has nothing to hold back, and asks for no block
    if (rec := _env_rec(b)) is not None:   # block environments: rows go only once their env is there
        if rec.get("unbuildable"):
            pause(app, bid, f"the batch's env {rec.get('key')} cannot be used: {rec['unbuildable']}")
            return 0
        state = env_mod.record_state(app, rec)
        if state == "building":
            run.waiting = (f"the batch's env {rec.get('key')} is being built on the login node (free): nothing is "
                           "admitted until it is ready")
            return 0
        if state == "failed":
            why = env_mod.record_error(app, rec)
            if rec.get("retried"):   # the user's one retry failed too: final, said as such (review S1)
                _env_unusable(app, bid, rec, f"its rebuild on the login node failed again — {why}")
            else:
                pause(app, bid, f"the batch's env {rec.get('key')} could not be rebuilt on the login node — {why} The "
                                "user's yes tries the build once more; if it fails again, only another env mends it")
            return 0
        if (now := env_mod.current_record(app, rec)) != rec:
            led.update_batch(bid, env=json.dumps(now))
            b = led.batch(bid)   # the rows sent below carry the record as it stands now: its arch included (SS3)
    remaining = run.remaining()
    need = float(b["task_walltime_s"]) + MARGIN_S
    if remaining is None:
        run.waiting = ("the block's remaining walltime is not known yet (its first check has not answered from inside "
                       "it): nothing is admitted until it is")
        return 0
    run.waiting = None
    if not admit_ok(remaining, float(b["task_walltime_s"])) and run.next_block:
        run.waiting = (f"the block in front (job {run.block_job or '?'}) has ~{max(0, int(remaining))} s of walltime "
                       "left, too little for a row; the next block, which the user confirmed, is asked for once the "
                       "tasks on this one finish" + ("" if _fresh_ok(app) else " and this one ends"))
        return 0
    if not admit_ok(remaining, float(b["task_walltime_s"])):
        job = f" (job {run.block_job})" if run.block_job else ""
        pause(app, bid, f"the block{job} has ~{max(0, int(remaining))} s of walltime left, under task_walltime_s + "
                        f"the {MARGIN_S:g} s margin ({int(need)} s): the rest needs a new block, which needs the "
                        f"user's yes — run_batch(batch_id='{bid}', confirm_spend=True)")
        return 0
    slot: Slot | None = None
    measure = measure_of(app, rt, run) if b.get("cores") is not None else None
    if b.get("cores") is not None and measure is None:
        # sized or not (review G3: an unsized row admitted before the measure ran with no slot and no memory watch):
        # every row of a batch recorded with a size waits for the block's own measure
        run.waiting = ("the block's size is not measured yet (its first check has not answered from inside it): "
                       "nothing is admitted until it is — each row then runs in a slot of its own, watched at its "
                       "memory")
        return 0
    if measure is not None:   # batch row sizing: the rows' slots on the block as it measured
        sized = _sized_now(app, run, rt, b, measure)
        if sized is None:
            return 0
        b = led.batch(bid)
        f = sz.fit(measure, sized)
        cap = f.slots
        # the node lock directory's name carries the block's token: every row of every batch on it the same one
        slot = Slot(cores=sized.cores, cpu_ids=measure.cpu_ids, gpus=sized.gpus, gpu_ids=measure.gpu_ids,
                    gpu_kind=measure.gpu_kind, memory_mb=sized.memory_mb, pin=sized.pin,
                    token=led.slot_token(app.state.endpoint_id, uec_hash(rt), now=_now()))
    else:
        cap = capacity_for(run.workers_seen or workers_of(rt))
    if cap != int(b["capacity"] or 0):
        led.update_batch(bid, capacity=cap)
    try:
        # on a facility endpoint a gone server's row can still be delivered late and run: it holds its slot there
        rows = led.reserve(bid, owner_of(app), cap, uec_hash=uec_hash(rt), now=_now(), block_job=run.block_job,
                           margin_s=HOLD_MARGIN_S, by_sender=_has_login_shape(app))
    except RetiredConfig as exc:
        pause(app, bid, f"the block's config was retired ({exc}): a new block needs the user's yes")
        return 0
    except NotLeaseHolder:
        app.batches.pop(bid, None)
        return 0
    # refused slots its own window had room for: name the batches holding the block's, and the remedy
    run.held_by = _held_by_note(led, rows.holders, ssh=_has_login_shape(app))
    if run.held_by and not _held(led.counts(bid)):
        run.waiting = run.held_by
    names = {"index"}
    for row in led.tasks(bid):
        r = json.loads(row["row_json"])
        names |= set(r) if isinstance(r, dict) else {"row"}
    session = session_shell.Session(str(b["session_id"] or "default"), app.scratch_root)
    sent = 0
    for t in rows:
        if _send(app, run, rt, b, t.index, t.attempt, t.row, names, session, remaining, need, slot=slot):
            sent += 1
    return sent


def _sized_now(app: AppCtx, run: _Run, rt: ShapeRuntime, b: dict[str, Any],
               measure: sz.BlockMeasure) -> sz.Sizing | None:
    """The batch's row size on this measured block, as admission uses it — or None after pausing it: a block of several
    nodes (refused), a row that cannot fit (needs_sizing, with the numbers), a defaulted size on a block with GPUs
    (asks), a pilot whose rows have all run (needs_sizing, with the proposal). A pilot's rows run with the whole block;
    a default memory is the block's share, resolved here once."""
    led = ledger_of(app)
    bid = run.batch_id
    if (why := _multi_node(rt, measure)) is not None:
        pause_sizing(app, bid, f"{why}. {_MULTI_NODE_NOTE}")
        return None
    defaulted = json.loads(b.get("sizing_defaulted") or "[]")
    if "cores" in defaulted and measure.gpu_ids:
        pause_sizing(app, bid, f"this block has {len(measure.gpu_ids)} GPU(s): say how many each row takes "
                               "(gpus=0 for none), and its cores and memory")
        return None
    pilot = int(b.get("pilot") or 0)
    if pilot and not b.get("proposal"):
        saved = json.loads(b.get("pilot_saved") or "null") or {
            "cores": b.get("cores"), "memory_mb": b.get("memory_mb"), "gpus": b.get("gpus"),
            "concurrency": b.get("concurrency")}
        user = sz.Sizing(cores=int(saved.get("cores") or 1), memory_mb=saved.get("memory_mb"),
                         gpus=int(saved.get("gpus") or 0), pin=bool(b.get("pin", 1)))
        if (f := sz.fit(measure, user)).why_not:   # the rows the pilot sizes cannot fit this block at all
            _restore_pilot(led, bid, saved)
            pause_sizing(app, bid, f"{f.why_not}: {_would_need(user)}")
            return None
        tasks = led.tasks(bid)
        # run = out or settled; a row sent back (a busy slot, a reap's requeue) runs again (review F5a)
        ran = [t for t in tasks if int(t.get("attempt") or 0) > 0 and t["state"] in (*HOLDING, *TERMINAL)]
        settled = [t for t in ran if t["state"] in TERMINAL]
        if len(settled) >= min(pilot, len(tasks)):
            _restore_pilot(led, bid, saved)
            p = sz.pilot_proposal([_use_of(t) for t in settled], measure, gpus=user.gpus)
            cores = (f"{p.cores} CPU(s)" if p.cores is not None else
                     "no CPU count (their CPU-seconds could not be read, or they were killed before their end: "
                     "ask the user for cores=)")
            pause_sizing(app, bid, f"the pilot's {len(settled)} row(s) ran: their use suggests {cores} and "
                                   f"{p.memory_gb:g} GB per row, {p.concurrency} at once on this block — confirm or "
                                   f"change it with the user, then {_resize_call(bid, user.gpus)}", proposal=p)
            return None
        # the pilot's rows hold the whole block — its CPUs, its memory, its GPUs — the user's own size kept aside
        whole = (measure.cpus, measure.avail_mb, len(measure.gpu_ids))
        if not b.get("pilot_saved"):
            led.update_batch(bid, pilot_saved=json.dumps(saved))
        if (b.get("cores"), b.get("memory_mb"), b.get("gpus"), b.get("concurrency")) != (*whole, pilot):
            led.update_batch(bid, cores=whole[0], memory_mb=whole[1], gpus=whole[2], concurrency=pilot)
        if pilot - len(ran) <= 0:
            return None   # the pilot's rows are out: nothing else of the batch runs beside them
        return sz.Sizing(cores=whole[0], memory_mb=whole[1], gpus=whole[2], concurrency=pilot,
                         pin=bool(b.get("pin", 1)))
    sized = sz.Sizing(cores=int(b["cores"]), memory_mb=b.get("memory_mb"), gpus=int(b.get("gpus") or 0),
                      concurrency=b.get("concurrency"), pin=bool(b.get("pin", 1)))
    f = sz.fit(measure, sized)
    if f.why_not:
        pause_sizing(app, bid, f"{f.why_not}: {_would_need(sized)}; or size the rows to fit it: "
                               f"{_resize_call(bid, sized.gpus)}")
        return None
    if sized.memory_mb is None and f.memory_mb:
        led.update_batch(bid, memory_mb=f.memory_mb)
        sized = dataclasses.replace(sized, memory_mb=f.memory_mb)
    return sized


def _restore_pilot(led: Ledger, bid: str, saved: dict[str, Any]) -> None:
    """The pilot is over: the batch's size is the user's own again (a resize merges over it)."""
    led.update_batch(bid, cores=saved.get("cores"), memory_mb=saved.get("memory_mb"), gpus=saved.get("gpus"),
                     concurrency=saved.get("concurrency"), pilot_saved=None)


def _resize_call(bid: str, gpus: int | None) -> str:
    """The call that sizes the batch's backlog — naming gpus= where its rows have GPUs (a resize keeps what it does not
    name, but the user should see the GPUs are part of the size)."""
    return f"run_batch(batch_id='{bid}', cores=…, memory_gb=…" + (", gpus=…" if gpus else "") + ")"


def _use_of(t: dict[str, Any]) -> dict[str, Any]:
    """A settled row's own use, as the pilot proposal reads it."""
    return {"index": t.get("idx"), "cpu_s": t.get("cpu_s"), "wall_s": t.get("wall_s"),
            "peak_rss_kb": t.get("peak_rss_kb"), "nproc": t.get("nproc"), "rc": t.get("rc"), "why": t.get("why")}


def pause_sizing(app: AppCtx, bid: str, reason: str, *, proposal: sz.Proposal | None = None) -> None:
    """Admission stops at needs_sizing: the rows' size is the user's to give (run_batch(batch_id=…, cores=…, …)); rows
    out run to their end. No spend is involved: the block stays the confirmed one — unless the batch already waited for
    the user's yes (paused, adopted after a restart): that is owed still (`needs_yes`). The size owed is the ledger's
    (`size_owed`), cleared only by a resize."""
    led = ledger_of(app)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        return
    fields: dict[str, Any] = {"state": "needs_sizing", "pause_reason": reason, "size_owed": 1}
    yes = b.get("needs_yes") or (b["pause_reason"] if b["state"] == "needs_confirmation" else None)
    if yes:
        fields["needs_yes"], fields["pause_reason"] = yes, reason + _yes_too(yes)
    if proposal is not None:
        fields["proposal"] = json.dumps({"cores": proposal.cores, "memory_gb": proposal.memory_gb,
                                         "gpus": proposal.gpus, "concurrency": proposal.concurrency,
                                         "evidence": proposal.evidence}, default=str)
    if b["state"] != "needs_sizing" or b["pause_reason"] != fields["pause_reason"] or not b.get("size_owed"):
        led.update_batch(bid, **fields)
        led.event(bid, "batch.pause", {"reason": reason, "sizing": True})
        _journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    run = app.batches.get(bid)
    if run is not None:
        run.next_block = False
        run.wake.set()


def _held_by_note(led: Ledger, holders: dict[str, int], *, ssh: bool) -> str | None:
    """Which other batches hold the block's shared window while this batch is refused slots (`reserve`'s own count,
    `Reserved.holders`), and what frees them — never silently. A row in flight frees its slot as it settles, and
    cancel(abort) ends it; a row of unknown fate holds until evidence, which no cancel gives: on SSH, a stop or reap
    that retires its config once its user endpoint has exited (`_unknown_evidence`); on a facility endpoint only its
    result arriving (nothing here can tell when it no longer can run)."""
    if not holders:
        return None
    unknown = {h: sum(1 for r in led.unknown_holding(h) if r.get("state") == "submit_unknown") for h in holders}
    named = ", ".join(f"{h} ({n} row(s) out" + (f", {unknown[h]} of them of unknown fate" if unknown[h] else "")
                      + f", {led.batch(h)['state']})" for h, n in list(holders.items())[:5])
    text = f" The block's window is shared, and other batches hold its slots: {named}."
    if any(n > unknown[h] for h, n in holders.items()):
        text += (" Rows in flight free their slots as they settle, and rows here are admitted then. status('<id>') "
                 "shows such a batch; cancel('<id>', 'abort') ends its rows in flight if the user no longer wants it.")
    if any(unknown.values()):
        text += (" A row of unknown fate (its submit failed; the service may still have queued it) holds its slot "
                 "until there is evidence it cannot run, and cancelling its batch does not free it: "
                 + ("a stop_endpoint (or the block's reap) that retires its config frees it once its user endpoint has "
                    "exited." if ssh else
                    "on a facility endpoint it frees only when its result arrives; until then the window stays smaller "
                    "by that row."))
    return text


def _send(app: AppCtx, run: _Run, rt: ShapeRuntime, b: dict[str, Any], index: int, attempt: int, row: Any,
          names: set[str], session: session_shell.Session, remaining: float, need: float, *,
          slot: Slot | None = None) -> bool:
    led = ledger_of(app)
    bid = run.batch_id
    guard = warmth._new_guard(rt)
    env_sh = None
    nonce = None
    if (rec := _env_rec(b)) is not None:   # block environments: the batch's own env, activated in the row
        nonce = _env_nonce(bid, rec, index, attempt)
        env_sh = env_mod.activation_sh(env_mod.activation_of(rec), nonce)
    script = task_script(substitute(str(b["command"]), row, index, names),
                         results_dir=batch_dir(str(b["results_dir"]), bid), index=index, attempt=attempt,
                         task_walltime_s=float(b["task_walltime_s"]), session=session, guard=guard,
                         fields=row_values(row, index, names), slot=slot, env_sh=env_sh, env_nonce=nonce)
    try:
        fut = run.runner.submit(script)
    except Exception as exc:  # noqa: BLE001 - the Executor refused before sending (shut down): never sent
        led.settle(bid, index, attempt, "backlog", only_from=("in_flight",))
        rt.runner_stale = True
        run.runner = None
        print(f"hpc-bridge: batch {bid} row {index} was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
        return False
    key = (index, attempt)
    run.futures[key] = fut
    run.guards[key] = guard
    run.sent_on[key] = rt
    run.sent_job[key] = run.block_job
    rt.batch_inflight += 1
    tid = getattr(fut, "task_id", None)
    if tid:
        led.settle(bid, index, attempt, "in_flight", only_from=("in_flight",), sent_job=run.block_job,
                   sent_uec=run.runner_hash, task_id=str(tid))
    else:
        led.settle(bid, index, attempt, "in_flight", only_from=("in_flight",), sent_job=run.block_job,
                   sent_uec=run.runner_hash)
    try:
        loop = asyncio.get_running_loop()
        fut.add_done_callback(lambda _f, ev=run.wake: loop.call_soon_threadsafe(ev.set))
    except RuntimeError:
        pass
    c = _counts(led, bid)
    _journal({"event": "batch.admit", "batch_id": bid, "index": index, "attempt": attempt, "task_id": tid,
              "in_flight": _held(c), "capacity": int(led.batch(bid)["capacity"] or 1),
              "remaining_s": round(remaining, 1), "need_s": round(need, 1), "job_id": run.block_job,
              # batch row sizing: what the row holds of the block's pool (None: an unsized row, a worker)
              "cores": slot.cores if slot else None, "memory_mb": slot.memory_mb if slot else None,
              "gpus": slot.gpus if slot else None})
    return True


def _env_rec(b: dict[str, Any]) -> dict[str, Any] | None:
    """The batch's env as the ledger records it (block environments: envs.record), or None."""
    try:
        rec = json.loads(b.get("env") or "null")
    except ValueError:
        return None
    return rec if isinstance(rec, dict) and rec.get("key") else None


def _env_nonce(bid: str, rec: dict[str, Any], index: int, attempt: int) -> str:
    """The activation nonce of one attempt's row (block environments: envs.nonce_for, from the batch record's own
    secret), so this server — or one restarted on the same ledger — believes a refusal only from that attempt's
    activation (review N12), and keeps no table of them (review U9)."""
    return env_mod.nonce_for(rec, bid, int(index), int(attempt))


def _fresh_ok(app: AppCtx) -> bool:
    """A new block can be asked for beside the one in front: an endpoint hpc-bridge stood up, whose each confirmation
    gets its own compute user endpoint (`fresh_ueps`); a facility MEP keeps one user endpoint, max_blocks 1."""
    return _has_login_shape(app) and getattr(app.facility, "fresh_ueps", False) is True


async def _maybe_switch(app: AppCtx, run: _Run) -> EndpointStatus | None:
    """The confirmed next block, once nothing of ours runs on the one in front: drop that shape (its block runs out its
    last minutes on its own — no task of ours left on it) and confirm a fresh one (a new user endpoint, a new block).
    Returns the confirming answer (its receipt), or None when nothing was switched."""
    rt = app.shapes.get("compute")
    led = ledger_of(app)
    b = led.batch(run.batch_id)
    rem = run.remaining()
    c = led.counts(run.batch_id)
    if not c.get("backlog", 0) or b["state"] != "admitting":
        run.next_block = False   # nothing left for a next block to run, or the batch was paused, drained or stopped
        return None
    if (not run.next_block or run.ensure_up is None or rt is None or rt is not run.rt or not _fresh_ok(app)
            or rem is None or admit_ok(rem, float(b["task_walltime_s"])) or run.futures or rt.inflight
            or rt.batch_inflight or c.get("submit_unknown", 0) or c.get("in_flight", 0)
            or warmth._live_task_handles(app, "compute")):
        return None
    old_job = run.block_job
    async with app.lock:
        if app.shapes.get("compute") is not rt or led.batch(run.batch_id)["state"] != "admitting":
            return None
        # the block in front runs out its last minutes on its own: banked to its end, and named while it can bill
        warmth._bank_warm_interval(rt, app)
        if rem > 0:
            rt.spend_accrued += warmth.node_hours(rem, warmth._block_nodes(rt, app))
        run.switched_left.append((old_job, _now() + max(0.0, rem)))
        warmth._drop_compute_shape_locked(app)
        run.switching = True
    try:
        st: EndpointStatus = await run.ensure_up(app, True)
    finally:
        run.switching = False
    if st.status in ("needs_confirmation", "needs_account", "down"):
        pause(app, run.batch_id, f"the next block could not be confirmed ({st.status}): {st.notice or ''}".strip())
        return st
    new = app.shapes.get("compute")
    run.rt = new
    if new is not None:
        _runner_for_block(app, run, new)
    run.block_end_at = run.block_job = run.block_seen_at = None
    run.workers_seen, run.next_block = None, False
    run.measure, run.busy_streak = None, 0
    if new is not None:
        _note_block_from_canary(app, run, new)
        led.update_batch(run.batch_id, uec_hash=uec_hash(new))
    led.event(run.batch_id, "batch.next_block", {"after": old_job})
    _journal({"event": "batch.resume", "batch_id": run.batch_id, "reason": f"the next block, after job {old_job}"})
    return st


async def _maybe_warm(app: AppCtx, run: _Run) -> None:
    """Nothing known of the block yet (it is still starting, or a new one was just asked for) and nothing of the batch
    out: check it, as a run_shell would, at most every 10 s, so the batch learns when it answers."""
    if run.futures or run.remaining() is not None or _now() - run.last_warm < 10.0:
        return
    rt = app.shapes.get("compute")
    if rt is None or not rt.spend_confirmed or ledger_of(app).batch(run.batch_id)["state"] != "admitting":
        return
    run.last_warm = _now()
    async with app.lock:
        if app.shapes.get("compute") is rt:
            await warmth._ensure_warm_runner(app, "compute")
    if app.shapes.get("compute") is rt:
        _note_block_from_canary(app, run, rt)


def _drop(run: _Run, key: tuple[int, int]) -> None:
    run.futures.pop(key, None)
    run.guards.pop(key, None)
    run.sent_job.pop(key, None)
    rt = run.sent_on.pop(key, None)
    if rt is not None and rt.batch_inflight > 0:
        rt.batch_inflight -= 1


def _collect(app: AppCtx, run: _Run) -> None:
    led = ledger_of(app)
    for r in [run.runner, *run.old_runners]:
        tg = getattr(r, "task_group_id", None) if r is not None else None
        if tg and str(tg) not in run.groups_recorded:
            # on the record as soon as the service minted it: every runner's (reconciliation reads them all, and a
            # server that restarts too)
            led.add_task_group(run.batch_id, str(tg))
            run.groups_recorded.add(str(tg))
    for key, fut in list(run.futures.items()):
        index, attempt = key
        tid = getattr(fut, "task_id", None)
        if tid:
            t = led.task(run.batch_id, index)
            if t is not None and t.get("attempt") == attempt and not t.get("task_id"):
                led.set_task_id(run.batch_id, index, attempt, str(tid))
        if not fut.done():
            continue
        guard = run.guards.get(key)
        _drop(run, key)
        if fut.cancelled():
            led.settle(run.batch_id, index, attempt, "backlog", only_from=("in_flight",))
            continue
        exc = fut.exception()
        if exc is not None and tid and _client_side(exc):
            # the SDK's own machinery failed (its result watcher quit: a laptop asleep, a network down) — not the task,
            # which runs on in the block. It keeps its slot (nothing is refilled on it), the runner is rebuilt, and its
            # result is pulled by REST (`_rest_pull`: a row out with a task id and no future here)
            _runner_broken(run, exc)
            continue
        if exc is not None:
            _settle_failure(app, run, index, attempt, exc, sent=bool(tid))
            continue
        _settle_result(app, run, index, attempt, fut.result(), guard)


def _client_side(exc: BaseException) -> bool:
    """A future's exception that is the SDK's own (its AMQP result watcher gave up and failed every open future: "SDK
    thread quit unexpectedly.", a connection it could not reopen, a channel it could not keep) — not the task's result,
    which a TaskExecutionFailed is (a ManagerLost / WorkerLost included)."""
    return not (type(exc).__name__ == "TaskExecutionFailed" or _LOST.search(str(exc)))


def _runner_broken(run: _Run, exc: BaseException) -> None:
    if run.runner is not None:
        print(f"hpc-bridge: batch {run.batch_id}: the SDK's result channel failed ({type(exc).__name__}: {exc}); "
              "rebuilding its runner, results by REST", file=sys.stderr)
        run.old_runners.append(run.runner)
        run.runner, run.runner_hash = None, None
    run.last_rest = 0.0


def _settle_failure(app: AppCtx, run: _Run, index: int, attempt: int, exc: BaseException | str, *, sent: bool) -> None:
    led = ledger_of(app)
    bid = run.batch_id
    text = exc if isinstance(exc, str) else f"{type(exc).__name__}: {exc}"
    if not sent:   # the submit itself failed: the POST may still have reached the service (S4)
        led.settle(bid, index, attempt, "submit_unknown", only_from=("in_flight",),
                   evidence=f"the submit failed: {text[:300]}", unknown_since=_now(), unheld=None)
        _event(bid, "batch.settle", index, attempt, "submit_unknown")
        return
    holding = list(HOLDING)
    if _LOST.search(text):
        if led.batch(bid)["idempotent"]:
            led.settle(bid, index, attempt, "backlog", only_from=holding,
                       evidence=f"retry on evidence: {text[:300]}")
            _event(bid, "batch.settle", index, attempt, "retry")
        else:
            led.settle(bid, index, attempt, "lost", only_from=holding, settled_by="evidence: " + text[:200],
                       evidence=text[:1000])
            _event(bid, "batch.settle", index, attempt, "lost")
        return
    led.settle(bid, index, attempt, "failed", only_from=holding, settled_by="result", tail=text[-4000:],
               evidence=text[:1000])
    _event(bid, "batch.settle", index, attempt, "failed")


def _event(bid: str, kind: str, index: int, attempt: int, state: str, **extra: Any) -> None:
    _journal({"event": kind, "batch_id": bid, "index": index, "attempt": attempt, "state": state, **extra})


def _settle_result(app: AppCtx, run: _Run, index: int, attempt: int, res: Any, guard: Any) -> None:
    led = ledger_of(app)
    bid = run.batch_id
    rc, out, err = _shell_fields(res)
    holding = list(HOLDING)
    refused = None
    if guard is not None and rc is not None:
        refused = session_shell.refusal(rc, err, guard)
    elif rc == session_shell.WRONG_BLOCK_EXIT and session_shell.WRONG_BLOCK_MARKER in err:
        refused = session_shell.Refusal(None)
    if refused is not None:   # it reached ANOTHER block than the confirmed one and ran nothing: the block is gone
        led.settle(bid, index, attempt, "backlog", only_from=holding, evidence="refused on a replacement block")
        rt = app.shapes.get("compute")
        if refused.job and refused.job not in run.relaunched and refused.job != run.block_job:
            run.relaunched.append(refused.job)
            led.add_block_seen(bid, refused.job)
        why = (f"the confirmed block (job {run.block_job or '?'}) is gone: a task of {bid} reached another block "
               f"({'job ' + refused.job if refused.job else 'a job hpc-bridge cannot read'}) and refused to run there")
        if rt is not None and rt is run.rt and rt.reaped is None:
            warmth._mark_reaped(app, rt, why, warmth._release_bound(app, "compute", rt), kicked=True)
        retire_all(app, run.rt, why)
        pause(app, bid, f"the block was reaped — {why}")
        return
    rep = parse_result(out)
    if rep is None:
        led.settle(bid, index, attempt, "failed", only_from=holding, rc=rc, settled_by="result",
                   tail=(out or "")[-TAIL_BYTES:], stderr_tail=(err or "")[-STDERR_TAIL_BYTES:],
                   evidence="the task's wrapper printed no result line")
        _event(bid, "batch.settle", index, attempt, "failed")
        return
    _learn_block(app, run, rep)
    if rep.rc == env_mod.ENV_RC and (rec := _env_rec(led.batch(bid))) is not None:
        nonce = _env_nonce(bid, rec, index, attempt)
        ref = env_mod.refusal(rep.rc, rep.stderr_tail or err, nonce) or env_mod.refusal_mark(rep.env_refused, nonce)
        if ref is not None:   # its env refused it on its node, before its command: it ran nothing
            _env_refused(app, run, index, attempt, rec, ref)
            return
    if rep.duplicate:   # this task was a second copy of an attempt that already ran: its own result is elsewhere
        led.settle(bid, index, attempt, "submit_unknown", only_from=("in_flight",),
                   evidence="a duplicate of this attempt answered; the one that ran is reconciled from the task group",
                   unknown_since=_now(), unheld=None)
        return
    if rep.slot_busy:
        _slot_busy(app, run, index, attempt)
        return
    if rep.why == "lock_dir" and rep.ran is not True:
        _lock_dir_refused(app, run, index, attempt, rep)
        return
    run.busy_streak = 0
    fields: dict[str, Any] = {"rc": rep.rc, "tail": rep.tail, "stderr_tail": rep.stderr_tail,
                              "stdout_path": rep.stdout_path, "stdout_bytes": rep.stdout_bytes,
                              "truncated": int(rep.truncated), "job_id": rep.job, "host": rep.host,
                              "workers": rep.workers, "remaining_s": rep.remaining_s, "started_at": rep.started,
                              # batch row sizing: the attempt's own use, from inside its block
                              "peak_rss_kb": rep.peak_rss_kb, "cpu_s": rep.cpu_s, "wall_s": rep.wall_s,
                              "nproc": rep.nproc, "cpus": rep.cpus, "gpu_ids": rep.gpu_ids, "why": rep.why,
                              "threads": rep.threads, "oom_kills": rep.oom_kills,
                              "pinned": None if rep.pinned is None else int(rep.pinned),
                              "r_samples": rep.r_samples, "r_over": rep.r_over,
                              "srun": None if rep.srun is None else int(rep.srun)}
    if rep.cancelled:
        state, by = "cancelled", f"evidence: the {CANCEL_MARKER} marker (cancel abort)"
    elif rep.no_space:
        state, by = "failed", "result: too little free space in the results directory"
    elif rep.error:
        state, by = "failed", f"result: {rep.error}"
    elif rep.why == "memory":
        state, by = "failed", f"result: killed at its memory (rc {MEMORY_RC})"
    else:
        state = "done" if rep.rc == 0 else "failed"
        by = "result: the wrapper's own timeout (rc 124)" if rep.timed_out else "result"
    b = led.batch(bid)
    # whether THIS attempt's memory was the default is its own record (review F6: a row still out at the default when
    # the user resized was judged by the batch's new flags, and failed for good)
    held = led.task(bid, index) or {}
    default_kill = rep.why == "memory" and bool(held.get("req_mem_default"))
    # a pilot row holds the whole block: killed at that memory, the pilot is over (review R2-A2)
    pilot_kill = rep.why == "memory" and bool(b.get("pilot_saved"))
    if (default_kill or pilot_kill) and b.get("idempotent"):
        # killed at a memory hpc-bridge chose, not the user: it runs again at the size the user picks
        state, by = "backlog", (f"retry at the size the user picks: killed at the "
                                f"{'pilot' if pilot_kill else 'default'} memory (rc {MEMORY_RC})")
    led.settle(bid, index, attempt, state, only_from=holding, settled_by=by, **fields)
    _event(bid, "batch.settle", index, attempt, state, rc=rep.rc, job_id=rep.job, remaining_s=rep.remaining_s)
    if pilot_kill:
        _pilot_killed(app, run, index, b, rep)
    elif default_kill and "memory_gb" in json.loads(b.get("sizing_defaulted") or "[]"):
        _default_memory_killed(app, run, index, b, rep)   # the batch's memory is still a default: ask for a size


def _slot_busy(app: AppCtx, run: _Run, index: int, attempt: int) -> None:
    """The row found no free slot on its node and ran nothing: back to the backlog, after a backoff that grows with the
    block's busy streak (never a spin); the third in a row pauses the batch, saying why — a slot the server does not
    know of is held (a row an earlier server left, a process left running)."""
    led = ledger_of(app)
    bid = run.batch_id
    run.busy_streak += 1
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence="no free slot on its node within the claim wait: it ran nothing",
               not_before=_now() + SLOT_BUSY_BACKOFF_S * run.busy_streak)
    _event(bid, "batch.settle", index, attempt, "slot_busy")
    if run.busy_streak >= SLOT_BUSY_PAUSE:
        job = f" (job {run.block_job})" if run.block_job else ""
        pause(app, bid, f"{run.busy_streak} rows in a row found no free slot on the block's node{job}, though the "
                        "ledger has room: something hpc-bridge does not know of holds its CPUs or GPUs — a row an "
                        "earlier server sent, or a process a row left running. Find it (run_shell: ps -eo "
                        "pid,pgid,etime,args), end it, then resume with "
                        f"run_batch(batch_id='{bid}', confirm_spend=True)")
        run.busy_streak = 0


def _env_refused(app: AppCtx, run: _Run, index: int, attempt: int, rec: dict[str, Any],
                 ref: env_mod.Refused) -> None:
    """The row's env refused it on its node (block environments): it ran nothing, so it goes back to the backlog, never
    failed. A built env gone from its root (a scratch purge) is rebuilt on the login node (free) and admission waits
    for it; one whose build failed there is rebuilt on the user's yes, once (review S1). What no rebuild and no yes can
    mend — built only for another architecture than the node's, the user's line failing there, a directory not the
    user's alone, a record whose text this server does not hold — pauses the batch for good, saying the env must change
    (`_env_unusable`)."""
    led = ledger_of(app)
    bid = run.batch_id
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence=f"its env {ref.key} refused it on its node ({ref.why}): it ran nothing")
    _event(bid, "batch.settle", index, attempt, "env_refused")
    # what the node said is believed as run_shell's refusal is (review R2-S2: one path) — a `.failed` mark makes the
    # env failed here, so the user's yes sends the build once
    env_mod.believe_refusal(app, env_mod._known_of(app, rec), ref.why)
    if ref.why == "gone":
        if not env_mod.rebuild_record(app, rec):
            _env_unusable(app, bid, rec, "it is gone from its node, and its requirements carry an index's credentials, "
                                         "which hpc-bridge never keeps on disk: this server cannot rebuild it")
        return
    if ref.why == "failed":
        pause(app, bid, f"the batch's env {ref.key} failed to build on the node (its mark there says so) — the user's "
                        "yes tries the build once more; if it fails again, only another env mends it")
        return
    if ref.why == "arch":
        here, *built = ref.detail.split() or ["?"]
        why = (f"it was built for {', '.join(built) or 'another architecture'}; the block's node is {here}: building "
               "an env on a node of another architecture needs per-architecture endpoint venvs (a follow-up, not "
               "built) — run the batch with an existing env there (env={\"activate\": …})")
    elif ref.why == "unsafe":
        why = (f"it is in a directory that is not the user's alone ({env_mod.said(ref.detail)!r}: owned by another "
               "user, or writable by its group or anyone)")
    elif (nomodule := env_mod.module_words(ref.detail, rec.get("line"))):
        why = f"its line could not activate it on the block's node — {nomodule}"
    else:
        why = (f"its line could not activate it on the block's node ({env_mod.said(ref.detail)}) — run the batch with "
               "a line that works on the compute nodes")
    _env_unusable(app, bid, rec, why)


def _env_unusable(app: AppCtx, bid: str, rec: dict[str, Any], why: str) -> None:
    """The batch's env cannot be used, and a yes cannot mend it (review S1: never ask for a yes that cannot work): the
    record says so (`unbuildable`), the batch pauses, and its status tells the agent the user must change the env."""
    led = ledger_of(app)
    led.update_batch(bid, env=json.dumps({**rec, "unbuildable": env_mod.said(why, 600)}))
    pause(app, bid, f"the batch's env {rec.get('key')} cannot be used: {why}")


def _lock_dir_refused(app: AppCtx, run: _Run, index: int, attempt: int, rep: TaskReport) -> None:
    """The row's node refused its slot lock directory (`why: lock_dir`: it could not be made — a full or read-only
    /tmp — or it is not this user's private one): it ran nothing, so it goes back to the backlog, never failed; and the
    batch pauses naming the directory and the cause, as a busy slot's pause does — every row sent to that node would be
    refused the same way until someone fixes it (review R2-C)."""
    led = ledger_of(app)
    bid = run.batch_id
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence=f"refused by its node's slot lock directory, it ran nothing: {rep.error or 'no reason given'}")
    _event(bid, "batch.settle", index, attempt, "lock_dir")
    on = f" on {rep.host}" if rep.host else ""
    job = f" (job {rep.job or run.block_job})" if (rep.job or run.block_job) else ""
    pause(app, bid, f"a row could not claim its slot{on}{job}: {rep.error or 'its slot lock directory is unusable'}. "
                    "Look at it there (run_shell: ls -ld it; df -h the node's TMPDIR), fix it, then resume with "
                    f"run_batch(batch_id='{bid}', confirm_spend=True)")


# a proposal from rows killed before their end: their CPU time is lost with them (no evidence), never "1 CPU"
_NO_CPU = "no CPU count (a row killed before its end leaves no evidence of its CPUs: ask the user for cores=)"


def _use_of_report(index: int, rep: TaskReport) -> dict[str, Any]:
    """A row's own use, from its result, as the proposal reads it."""
    return {"index": index, "cpu_s": rep.cpu_s, "wall_s": rep.wall_s, "peak_rss_kb": rep.peak_rss_kb,
            "nproc": rep.nproc, "rc": rep.rc, "why": rep.why}


def _pilot_killed(app: AppCtx, run: _Run, index: int, b: dict[str, Any], rep: TaskReport) -> None:
    """A pilot row killed at its memory — the WHOLE block's: the pilot is over, as a pilot ends (`_sized_now`): the
    user's own size restored (a resize merges over it), the batch at needs_sizing with a proposal from that row
    (review R2-A2)."""
    led = ledger_of(app)
    bid = run.batch_id
    saved = json.loads(b.get("pilot_saved") or "null") or {}
    _restore_pilot(led, bid, saved)
    gpus = int(saved.get("gpus") or 0)
    whole = f"{int(b['memory_mb']) / 1024:.2f} GB" if b.get("memory_mb") else "all of it"
    again = ("it runs again at the size the user picks" if b.get("idempotent") else
             "it is not run again (not idempotent: run it again yourself if it is safe to)")
    measure = measure_of(app, run.rt, run)
    if measure is None:
        pause_sizing(app, bid, f"pilot row {index} was killed at its memory, the block's whole ({whole}); {again}. "
                               f"Size the rows with the user: {_resize_call(bid, gpus)}")
        return
    p = sz.pilot_proposal([_use_of_report(index, rep)], measure, gpus=gpus)
    cores = f"{p.cores} CPU(s)" if p.cores is not None else _NO_CPU
    fits = (f"{p.concurrency} at once on this block" if p.concurrency else
            "none of which fits this block: a bigger block, or rows that need less")
    pause_sizing(app, bid, f"pilot row {index} was killed at its memory, the block's whole ({whole}); {again}. Its use "
                           f"suggests {cores} and {p.memory_gb:g} GB per row, {fits} — confirm or change it with the "
                           f"user, then {_resize_call(bid, gpus)}", proposal=p)


def _default_memory_killed(app: AppCtx, run: _Run, index: int, b: dict[str, Any], rep: TaskReport) -> None:
    """A row killed at a DEFAULT memory (the block's share, which the user did not choose): the batch stops at
    needs_sizing with a size measured from that row — never killing row after row on a default."""
    measure = measure_of(app, run.rt, run)
    if measure is None:
        return
    gpus = int(b.get("gpus") or 0)
    p = sz.pilot_proposal([_use_of_report(index, rep)], measure, gpus=gpus)
    limit = f"{int(b['memory_mb']) / 1024:.2f} GB" if b.get("memory_mb") else "its default"
    again = ("it runs again at the size the user picks" if b.get("idempotent") else
             "it is not run again (not idempotent: run it again yourself if it is safe to)")
    cores = f"{p.cores} CPU(s)" if p.cores is not None else _NO_CPU
    pause_sizing(app, run.batch_id, f"row {index} was killed at the default memory ({limit}, the block's share — not "
                                    f"a size the user chose); {again}. Its own use suggests {cores} and "
                                    f"{p.memory_gb:g} GB per row, {p.concurrency} at once on this block — confirm or "
                                    f"change it with the user, then {_resize_call(run.batch_id, gpus)}",
                 proposal=p)


def _learn_block(app: AppCtx, run: _Run, rep: TaskReport) -> None:
    led = ledger_of(app)
    if rep.remaining_s is not None:
        run.block_end_at = _now() + rep.remaining_s
    if rep.job:
        if run.block_job != rep.job:
            run.block_job = rep.job
        if run.block_seen_at is None:
            run.block_seen_at = _now()
        led.add_block_seen(run.batch_id, rep.job)
    if rep.workers:
        run.workers_seen = rep.workers
        _learn_workers(app, run, rep.job, rep.workers)
    rt = run.rt
    if rt is not None and app.shapes.get("compute") is rt:
        rt.warm_confirmed_at = time.monotonic()   # a worker of the block answered: liveness, as a task result is


def _maybe_done(app: AppCtx, run: _Run) -> None:
    led = ledger_of(app)
    c = _counts(led, run.batch_id)
    if c.get("backlog", 0) == 0 and _held(c) == 0 and not run.futures:
        b = led.batch(run.batch_id)
        if b["state"] not in ("done", "cancelled"):
            if b.get("pilot") and not b.get("proposal"):   # a pilot of every row: its size, on the done answer
                _pilot_done_proposal(app, run, b)
            led.update_batch(run.batch_id, state="done", pause_reason=None)
            led.event(run.batch_id, "batch.done", c)


def _lookup_client(app: AppCtx, run: _Run | None = None) -> Any:
    candidates = [run.runner] if run is not None and run.runner is not None else []
    candidates += [getattr(app.shapes.get(n), "runner", None) for n in ("login", "compute")]
    for r in candidates:
        client = getattr(r, "task_client", lambda: None)() if r is not None else None
        if client is not None:
            return client
    return None


async def _rest_pull(app: AppCtx, run: _Run) -> None:
    """Rows in flight whose future this process does not hold (a restart): pulled by REST, results first."""
    led = ledger_of(app)
    held = {t for (t, _a) in run.futures}
    rows = [t for t in led.tasks(run.batch_id, states=HOLDING) if t.get("task_id") and t["idx"] not in held]
    if not rows or (run.last_rest and _now() - run.last_rest < REST_EVERY_S):
        return
    client = _lookup_client(app, run)
    if client is None:
        return
    run.last_rest = _now()
    try:
        got = await asyncio.to_thread(collect_rest, client, [str(t["task_id"]) for t in rows])
    except Exception as exc:  # noqa: BLE001 - the service unreachable: try again next pass
        print(f"hpc-bridge: batch {run.batch_id}: REST pull failed ({exc})", file=sys.stderr)
        return
    for t in rows:
        r = got.get(str(t["task_id"]))
        if r is None or r.state == "pending":
            continue
        if r.state == "failed":
            _settle_failure(app, run, int(t["idx"]), int(t["attempt"]), r.error, sent=True)
        else:
            _settle_result(app, run, int(t["idx"]), int(t["attempt"]), r.result, None)


async def _reconcile_unsent(app: AppCtx, run: _Run) -> None:
    """After a restart: a row the dead server admitted whose task id it never recorded (it died between its queueing and
    the service's answer). The batch's task group says what was sent: a task in it the ledger does not know, once it
    answers, settles the row its HPCB_RESULT names; while one is still pending nothing is decided; once every task of
    the group is accounted for, a row still without one was never sent — the server that queued it is dead, so it never
    will be — and it goes back to the backlog (no attempt of it ever ran)."""
    if not run.adopted:
        return
    led = ledger_of(app)
    mine = set(run.futures)   # this process's own sends: their ids come with the service's answer
    unsent = [t for t in led.tasks(run.batch_id, states=("in_flight",))
              if not t.get("task_id") and (int(t["idx"]), int(t["attempt"])) not in mine]
    groups = led.task_groups(run.batch_id)
    client = _lookup_client(app, run)
    # no group on the record (the server died before the service's first answer): nothing can be reconciled — those
    # rows are presumed in time instead (`_presume`)
    if not unsent or not groups or client is None or (run.last_unsent and _now() - run.last_unsent < REST_EVERY_S):
        return
    run.last_unsent = _now()
    ids = await _group_tasks(client, run.batch_id, groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for t in led.tasks(run.batch_id) if t.get("task_id")}
    strays = [i for i in ids if i not in known]
    got = await asyncio.to_thread(collect_rest, client, strays) if strays else {}
    pending = False
    for tid, res in got.items():
        if res.state == "pending":
            pending = True
            continue
        rep = parse_result(_shell_fields(res.result)[1]) if res.state == "success" else None
        if rep is None or rep.duplicate:
            continue
        row = led.task(run.batch_id, rep.index)
        if row is not None and row["state"] == "in_flight" and int(row["attempt"]) == rep.attempt:
            led.set_task_id(run.batch_id, rep.index, rep.attempt, tid)
            _settle_result(app, run, rep.index, rep.attempt, res.result, None)
    if pending:
        return
    for t in led.tasks(run.batch_id, states=("in_flight",)):
        if not t.get("task_id") and (int(t["idx"]), int(t["attempt"])) not in mine:
            led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "backlog", only_from=("in_flight",),
                       evidence="never sent: the server that queued it died first, and its task group lists nothing "
                                "for it")
            _event(run.batch_id, "batch.settle", int(t["idx"]), int(t["attempt"]), "never_sent")


async def _reconcile(app: AppCtx, run: _Run) -> None:
    """submit_unknown rows: the batch's task group, asked for every task in it. A task the ledger does not know is
    pulled and, once it has a result, settles the row its HPCB_RESULT names; while one is still pending, nothing is
    sent again. With none left, an idempotent row goes back to the backlog (a new attempt); a non-idempotent one
    never does — it keeps its slot until the user cancels."""
    led = ledger_of(app)
    unknown = led.tasks(run.batch_id, states=("submit_unknown",))
    if not unknown:
        return
    groups = led.task_groups(run.batch_id)
    client = _lookup_client(app, run)
    if not groups or client is None:
        return
    ids = await _group_tasks(client, run.batch_id, groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for t in led.tasks(run.batch_id) if t.get("task_id")}
    strays = [i for i in ids if i not in known]
    pending = False
    if strays:
        got = await asyncio.to_thread(collect_rest, client, strays)
        for tid, res in got.items():
            if res.state == "pending":
                pending = True
                continue
            if res.state != "success":
                continue
            rep = parse_result(_shell_fields(res.result)[1])
            if rep is None or rep.duplicate:
                continue
            row = led.task(run.batch_id, rep.index)
            if row is not None and row["state"] == "submit_unknown" and int(row["attempt"]) == rep.attempt:
                led.settle(run.batch_id, rep.index, rep.attempt, "submit_unknown", task_id=tid,
                           unheld="its copy's result came back (the batch's task group)")
                _settle_result(app, run, rep.index, rep.attempt, res.result, None)
    if pending or not led.batch(run.batch_id)["idempotent"]:
        return   # a non-idempotent row is never sent again, nor called lost on absence: the failed POST may have
        # queued its task in a group of its own, which no runner ever learnt
    for t in led.tasks(run.batch_id, states=("submit_unknown",)):
        # idempotent: sent again. Its first copy may still be queued in a group we never learnt, so the row keeps
        # holding the stop (`unknown_since`) until evidence clears it
        led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "backlog", only_from=("submit_unknown",),
                   evidence="reconciled: no task of ours in the batch's known task groups answers for it; sent again "
                            "(idempotent)")


async def _group_tasks(client: Any, bid: str, groups: list[str]) -> list[str] | None:
    """Every task in the batch's task groups (each runner's), or None when one could not be read (try again later)."""
    ids: list[str] = []
    for tg in groups:
        try:
            r = await asyncio.to_thread(client._compute_web_client.v2.get_task_group, tg)
        except Exception as exc:  # noqa: BLE001 - try again next pass
            print(f"hpc-bridge: batch {bid}: task-group read failed ({exc})", file=sys.stderr)
            return None
        ids += [str(x.get("id")) for x in (r.get("tasks") or []) if x.get("id")]
    return ids


def _presume(app: AppCtx, run: _Run) -> None:
    """A task out past its clock (block evidence + task_walltime_s + the grace) is presumed lost — never retried, it
    only unblocks a stop or a cancel; a later result still wins. On a MEP every row out (no evidence channel exists
    there); on SSH only a row this process holds no future for (a dead server sent it: its evidence may never come).
    Never a submit of unknown fate: its task may be queued where no clock of ours can see it (`_unknown_evidence`). The
    block evidence is this process's, else the ledger's (a block seen before the restart: any admission needed one).

    Its slot (Ledger.reserve): on SSH it follows the server that SENT it — held while that sender runs and the row was
    sent to the block in front; a gone sender's row, past task_walltime_s + HOLD_MARGIN_S since its admission, holds
    nothing (its wrapper has ended), whoever holds the lease now. On a facility endpoint it holds its slot for the
    batch's own window whoever sent it, as before the sender was recorded: a late delivery there can still run."""
    led = ledger_of(app)
    wall = float(led.batch(run.batch_id)["task_walltime_s"])
    seen = run.block_seen_at
    held = set(run.futures)
    ssh = _has_login_shape(app)
    any_seen = bool(json.loads(led.batch(run.batch_id).get("blocks_seen") or "[]"))
    for t in led.tasks(run.batch_id, states=("in_flight",)):
        key = (int(t["idx"]), int(t["attempt"]))
        if ssh and key in held:
            continue
        if not t.get("admitted_at"):
            continue
        evidence = seen if seen is not None else (float(t["admitted_at"]) if any_seen else None)
        if presumed_lost(admitted_at=float(t["admitted_at"]), block_seen_at=evidence, task_walltime_s=wall,
                         now=_now()):
            led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "presumed_lost", only_from=("in_flight",),
                       settled_by="presumption", evidence="no result past task_walltime_s + the grace since a block "
                                                          "was seen; it keeps its slot and is never retried")
            _event(run.batch_id, "batch.settle", int(t["idx"]), int(t["attempt"]), "presumed_lost")


RELEASE_OLD_UEP_S = 300.0   # how long the reaped block's user endpoint is watched for a relaunched pilot
RELEASE_EVERY_S = 15.0


async def _release_old_uep(app: AppCtx, run: _Run) -> None:
    """After a reap on SSH: parsl starts a block for the task that was out on the dead one (it stays outstanding until
    the interchange declares its manager lost, ~105 s: S8) — a block nobody confirmed (#204's pattern). That user
    endpoint's config is retired and nothing of ours runs there any more (the batch and the interactive shape wait for
    the user's yes, which asks for a fresh one), so its pilots are cancelled, by its own `uep.<eid>.<uep id>` marker —
    never the endpoint-wide one, which would take the new block too."""
    if (not run.old_uep or _now() > run.old_uep_until or login_runner is None or not _has_login_shape(app)
            or _now() - run.last_release < RELEASE_EVERY_S):
        return
    cur = app.shapes.get("compute")
    if cur is not None and cur.spend_confirmed and run.old_uep_hash is not None and uec_hash(cur) == run.old_uep_hash:
        # the block the user confirmed after the reap went to the SAME user endpoint (the same config: no fresh one per
        # confirmation here): its pilot carries that marker and is the user's block — never released
        run.old_uep = None
        return
    run.last_release = _now()
    mark = shlex.quote(run.old_uep)
    cmd = (f"ids=$(squeue -h -u \"$USER\" -o '%i|%o' 2>/dev/null | awk -F'|' -v m={mark} 'index($2,m){{print $1}}'); "
           '[ -n "$ids" ] && scancel $ids 2>/dev/null; echo "HPCB_RELEASED $ids"')
    try:
        res = await login_runner(app)(cmd)
    except Exception:  # noqa: BLE001 - try again next pass
        return
    m = re.search(r"HPCB_RELEASED ?(.*)", res.stdout or "")
    jobs = [j for j in (m.group(1).split() if m else []) if session_shell._JOB_ID.fullmatch(j)]
    led = ledger_of(app)
    for j in jobs:
        led.add_block_seen(run.batch_id, j)
        led.event(run.batch_id, "batch.release", {"job": j, "uep": run.old_uep})
        _journal({"event": "batch.release", "batch_id": run.batch_id, "job_id": j, "uep": run.old_uep})


async def _unknown_evidence(app: AppCtx, run: _Run) -> None:
    """SSH only: an unknown submit stops holding the stop once evidence says its task can never run nor start a block
    — the config it went out with is retired (a stop or a reap: nothing of ours submits with it again), and the user
    endpoint that config targets has exited, with no pilot of it queued, in two looks a few seconds apart. A task
    left pending at the service does not start a user endpoint again; only a new submit with its config would (spike
    S5). Counted from the failure (`unknown_since`), never the admission: the POST is long over by then. The row stays
    what it was in the ledger (its fate is still unknown), with that evidence (`unheld`)."""
    if not _has_login_shape(app) or login_runner is None or app.state.endpoint_id is None:
        return
    now = _now()
    if now - run.last_unknown_look < EVIDENCE_EVERY_S:
        return
    led = ledger_of(app)
    rows = [r for r in led.unknown_holding(run.batch_id)
            if r.get("unknown_since") and now - float(r["unknown_since"]) >= UNKNOWN_SETTLE_S
            and r.get("sent_uec") and led.retired(app.state.endpoint_id, str(r["sent_uec"]))]
    if not rows:
        return
    run.last_unknown_look = now
    seen = json.loads(led.batch(run.batch_id).get("blocks_seen") or "[]")
    by_job: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        job = str(r.get("sent_job") or (seen[-1] if seen else ""))
        if session_shell._JOB_ID.fullmatch(job):
            by_job.setdefault(job, []).append(r)
    for job, group in by_job.items():
        q = shlex.quote(job)
        cmd = (f"u=$(sacct -X -n -P -j {q} -o SubmitLine%800 2>/dev/null | grep -o 'uep\\.[0-9a-f.-]*' | head -n 1); "
               'if [ -z "$u" ]; then echo "HPCB_UEPX none"; else '
               'a=$(ps -eo args 2>/dev/null); sleep 3; b=$(ps -eo args 2>/dev/null); '
               'q=$(squeue -h -u "$USER" -o %o 2>/dev/null | grep -cF "$u"); '
               "echo \"HPCB_UEPX $u $(printf '%s\\n' \"$a\" | grep -cF \"$u\") "
               "$(printf '%s\\n' \"$b\" | grep -cF \"$u\") $q ${#a} ${#b}\"; fi")
        try:
            res = await login_runner(app)(cmd)
        except Exception:  # noqa: BLE001 - no evidence this pass
            continue
        m = re.search(r"HPCB_UEPX (uep\.[0-9a-f-]{36}\.[0-9a-f-]{36}) (\d+) (\d+) (\d+) (\d+) (\d+)", res.stdout or "")
        if not m or m.group(2) != "0" or m.group(3) != "0" or m.group(4) != "0" or "0" in (m.group(5), m.group(6)):
            continue
        why = (f"its user endpoint ({m.group(1)}) has exited with no pilot of it queued, and the config it went out "
               "with is retired: a task left pending at the service does not start it again (only a new submit with "
               "that config would), so this submit can neither run nor start a block")
        for r in group:
            led.settle(run.batch_id, int(r["idx"]), int(r["attempt"]), str(r["state"]), unheld=why)
            _event(run.batch_id, "batch.unheld", int(r["idx"]), int(r["attempt"]), str(r["state"]), reason=why)


_ENDED = ("CANCELLED", "TIMEOUT", "FAILED", "COMPLETED", "NODE_FAIL", "PREEMPTED", "OUT_OF_MEMORY", "BOOT_FAIL",
          "DEADLINE", "F")


async def _evidence(app: AppCtx, run: _Run) -> None:
    """SSH only: while tasks are out, look up the job(s) they were sent to on the free login shape now and then; a job
    the scheduler says has ended settles the tasks out on it `lost`, on that evidence (a reaped block: sacct says
    CANCELLED). The rows are the ledger's — a dead server's too — and each one's job is the one it was sent to (this
    process's record, else the ledger's `sent_job`, else the last block the batch saw)."""
    if not _has_login_shape(app) or login_runner is None:
        return
    now = _now()
    led = ledger_of(app)
    out_rows = led.tasks(run.batch_id, states=("in_flight",))
    if not out_rows:
        return
    oldest = min((float(t["admitted_at"]) for t in out_rows if t.get("admitted_at")), default=None)
    if oldest is None or now - oldest < EVIDENCE_AFTER_S or now - run.last_evidence < EVIDENCE_EVERY_S:
        return
    run.last_evidence = now
    seen = json.loads(led.batch(run.batch_id).get("blocks_seen") or "[]")
    fallback = run.block_job or (str(seen[-1]) if seen else None)
    by_job: dict[str, list[tuple[int, int]]] = {}
    for t in out_rows:
        key = (int(t["idx"]), int(t["attempt"]))
        job = run.sent_job.get(key) if key in run.sent_job else (t.get("sent_job") or None)
        job = job or fallback
        if job and session_shell._JOB_ID.fullmatch(str(job)):
            by_job.setdefault(str(job), []).append(key)
    for job, keys in by_job.items():
        await _evidence_for(app, run, job, keys, now)


async def _evidence_for(app: AppCtx, run: _Run, job: str, keys: list[tuple[int, int]], now: float) -> None:
    led = ledger_of(app)
    q = shlex.quote(job)
    cmd = (f"s=$(squeue -h -j {q} -o %T 2>/dev/null | head -n 1); "
           f"a=$(sacct -X -n -P -j {q} -o State 2>/dev/null | head -n 1 | awk '{{print $1}}'); "
           f"u=$(sacct -X -n -P -j {q} -o SubmitLine%800 2>/dev/null | grep -o 'uep\\.[0-9a-f.-]*' | head -n 1); "
           f"p=$(qstat -x -f {q} 2>/dev/null | sed -n 's/^ *job_state = //p' | head -n 1); "
           'echo "HPCB_JOB_STATE squeue=$s sacct=$a pbs=$p uep=$u"')
    assert login_runner is not None
    try:
        res = await login_runner(app)(cmd)
    except Exception:  # noqa: BLE001 - no evidence this pass
        return
    m = re.search(r"HPCB_JOB_STATE squeue=(\S*) sacct=(\S*) pbs=(\S*) uep=(\S*)", res.stdout or "")
    if not m:
        return
    sq, sa, pb = m.group(1), m.group(2), m.group(3)
    if sq in ("RUNNING", "COMPLETING", "PENDING", "CONFIGURING", "SUSPENDED") or pb in ("R", "Q", "E", "H"):
        return
    state = sa if sa in _ENDED else ("F" if pb == "F" else "")
    if not state:
        return
    why = f"sacct says the block's job {job} is {state}" if state != "F" else f"PBS says the block's job {job} finished"
    rt = run.rt
    if re.fullmatch(r"uep\.[0-9a-f-]{36}\.[0-9a-f-]{36}", m.group(4) or "") and job == run.block_job:
        run.old_uep, run.old_uep_until = m.group(4), now + RELEASE_OLD_UEP_S
        run.old_uep_hash = run.runner_hash or (uec_hash(rt) if rt is not None else None)
    for key in keys:
        index, attempt = key
        _drop(run, key)
        if led.batch(run.batch_id)["idempotent"]:
            led.settle(run.batch_id, index, attempt, "backlog", only_from=list(HOLDING),
                       evidence=f"retry on evidence: {why}")
        else:
            led.settle(run.batch_id, index, attempt, "lost", only_from=list(HOLDING), settled_by=f"evidence: {why}",
                       evidence=why)
        _event(run.batch_id, "batch.settle", index, attempt, "lost", reason=why)
    full = f"the block (job {job}) ended under the batch — {why}"
    if job == run.block_job and rt is not None:
        if app.shapes.get("compute") is rt and rt.reaped is None:
            warmth._mark_reaped(app, rt, full, warmth._release_bound(app, "compute", rt), kicked=False)
        retire_all(app, rt, full)
    if led.batch(run.batch_id)["state"] in PAUSABLE_STATES:
        pause(app, run.batch_id, f"the block was reaped — {full}; its tasks out were settled lost, the backlog is kept")


# ---- the answer ------------------------------------------------------------------------------------------------------

def _over(t: dict[str, Any], b: dict[str, Any] | None) -> list[str]:
    """What a settled row ran over (sizing.over_size), from its own use and what its attempt held."""
    if t.get("state") not in TERMINAL or b is None or b.get("cores") is None:
        return []
    return sz.over_size(cores=t.get("req_cores") or b.get("cores"), memory_mb=t.get("req_memory_mb") or
                        b.get("memory_mb"), pinned=_ran_pinned(t, b), cpu_s=t.get("cpu_s"), wall_s=t.get("wall_s"),
                        threads=t.get("threads"), peak_rss_kb=t.get("peak_rss_kb"), why=t.get("why"),
                        r_over=t.get("r_over"), r_samples=t.get("r_samples"))


def _ran_pinned(t: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether the attempt REALLY ran pinned — the wrapper's own word (taskset missing or refusing leaves it unpinned);
    the batch's asked pin only where the attempt said nothing (review W8)."""
    return bool(t["pinned"]) if t.get("pinned") is not None else bool(b.get("pin", 1))


def _task_result(t: dict[str, Any], b: dict[str, Any] | None = None) -> BatchTaskResult:
    pk = t.get("peak_rss_kb")
    return BatchTaskResult(
        index=int(t["idx"]), state=t["state"], attempt=int(t["attempt"] or 0), row=json.loads(t["row_json"]),
        exit_code=t.get("rc"), tail=t.get("tail") or "", stderr_tail=t.get("stderr_tail") or "",
        stdout_path=t.get("stdout_path"), stdout_bytes=t.get("stdout_bytes"), truncated=bool(t.get("truncated")),
        job_id=t.get("job_id"), host=t.get("host"), started_at=t.get("started_at"), settled_by=t.get("settled_by"),
        task_id=t.get("task_id"), peak_rss_mb=round(pk / 1024, 1) if isinstance(pk, int) else None,
        cpu_s=t.get("cpu_s"), wall_s=t.get("wall_s"), nproc=t.get("nproc"), cpus=t.get("cpus"),
        gpu_ids=t.get("gpu_ids"), why=t.get("why"),
        pinned=None if t.get("pinned") is None else bool(t["pinned"]), over_size=_over(t, b),
        srun_steps=None if t.get("srun") is None else bool(t["srun"]))


def gpu_note(app: AppCtx, run: _Run | None, b: dict[str, Any]) -> str:
    """A batch of 0-GPU rows on a GPU block whose kind documents no value that hides every device (all but CUDA's
    empty CUDA_VISIBLE_DEVICES): its rows are NOT kept off the GPUs, and the answer says so (review W7)."""
    if b.get("cores") is None or int(b.get("gpus") or 0) > 0:
        return ""
    m = measure_of(app, run.rt if run is not None else app.shapes.get("compute"), run)
    if m is None or not m.gpu_ids or m.gpu_kind in GPU_HIDE_KINDS:
        return ""
    return (f" GPU visibility is not restricted for this batch's rows: the block's {len(m.gpu_ids)} GPU(s) are of "
            f"kind {m.gpu_kind or 'unknown'}, which has no value documented to hide every device — its rows can see "
            "them (pass gpus= to give each row its own).")


def _proposal_of(b: dict[str, Any]) -> SizingProposal | None:
    try:
        d = json.loads(b.get("proposal") or "null")
    except ValueError:
        return None
    return SizingProposal(**d) if isinstance(d, dict) else None


def _sizing_of(app: AppCtx, run: _Run | None, b: dict[str, Any]) -> BatchSizing | None:
    """A sized batch's rows and what the block (as measured) gives them."""
    if b.get("cores") is None:
        return None
    s = sz.Sizing(cores=int(b["cores"]), memory_mb=b.get("memory_mb"), gpus=int(b.get("gpus") or 0),
                  concurrency=b.get("concurrency"), pin=bool(b.get("pin", 1)))
    m = measure_of(app, run.rt if run is not None else app.shapes.get("compute"), run)
    f = sz.fit(m, s) if m is not None else None
    return _sizing_model(s, f=f if f is not None and not f.why_not else None,
                         defaulted=json.loads(b.get("sizing_defaulted") or "[]"))


def _over_note(led: Ledger, bid: str, b: dict[str, Any]) -> str:
    """The settled rows that ran over their size, named, with the resize that fits the rest."""
    if b.get("cores") is None:
        return ""
    over: dict[str, list[int]] = {}
    loose: list[int] = []
    steps: list[int] = []
    for t in led.tasks(bid, states=TERMINAL):
        for what in _over(t, b):
            over.setdefault(what, []).append(int(t["idx"]))
        if b.get("pin", 1) and t.get("pinned") is not None and not t["pinned"]:
            loose.append(int(t["idx"]))
        if t.get("srun"):
            steps.append(int(t["idx"]))

    def rows(idx: list[int]) -> str:
        return ", ".join(str(i) for i in idx[:8]) + ("…" if len(idx) > 8 else "")

    text = ""
    if loose:
        text += (f" Row(s) {rows(loose)} ran NOT pinned (taskset was missing on the node or refused the mask): they "
                 "could use every CPU of the block.")
    if steps:
        text += (f" Row(s) {rows(steps)} ran srun steps: a step runs on CPUs Slurm picks within the block, not the "
                 "row's slot (it may share another row's), and outside the row's memory watch.")
    if over:
        said = "; ".join(f"{what}: row(s) {rows(idx)}" for what, idx in over.items())
        text += (f" Rows ran over their size ({said}) — each result carries its peak_rss_mb, cpu_s and nproc. "
                 f"{_resize_call(bid, int(b.get('gpus') or 0))} sizes the rows still in the backlog.")
    return text


def _status_of(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50) -> BatchStatus:
    led = ledger_of(app)
    b = led.batch(bid)
    c = led.counts(bid)
    run = app.batches.get(bid)
    total = sum(c.values())
    limit = max(1, min(int(limit or 50), 500))
    offset = max(0, int(offset or 0))
    if detail == "page":
        rows = led.tasks(bid, offset=offset, limit=limit)
        nxt = offset + len(rows) if offset + len(rows) < total else None
    elif detail == "failed":
        rows = led.tasks(bid, states=("failed", "lost", "presumed_lost", "submit_unknown"), offset=offset, limit=limit)
        nxt = offset + len(rows) if len(rows) == limit else None
    else:
        rows, nxt = [], None
    state = str(b["state"])
    phase: Any
    if state in ("done", "cancelled", "needs_confirmation", "needs_sizing"):
        phase = state
    elif _held(c) == 0 and c.get("done", 0) + c.get("failed", 0) == 0 and run is not None and run.waiting:
        phase = "waiting"
    else:
        phase = "admitting"
    owner = None
    gone = None
    if run is None and state not in ("done", "cancelled"):
        beat = int(_now() - float(b["heartbeat"] or 0))
        owner = f"pid {b['owner_pid']} on {b['owner_host']} (heartbeat {beat} s ago)"
        holder = led.holder(bid).holder
        heartbeating = time.time() - float(b["heartbeat"] or 0) <= led.lease_stale_s and led.pid_alive(holder.pid)
        if not heartbeating and not led.holder_alive(holder):
            # its server is gone (that pid is dead here): nothing admits for it, whatever its last state said; this
            # server takes the lease over once the heartbeat is stale, and then asks again before sending more
            phase = "needs_confirmation"
            gone = (f"the hpc-bridge server that ran this batch is gone ({owner}); this server takes it over once "
                    f"its heartbeat is {int(led.lease_stale_s)} s old, collects what finished, and sends nothing more "
                    "before the user's yes")
    reason = gone or (b.get("pause_reason") if phase in ("needs_confirmation", "needs_sizing", "cancelled") else (
        run.waiting if run is not None and phase == "waiting" else None))
    parts = [f"{bid}: {c.get('done', 0)} done, {c.get('failed', 0)} failed, {_held(c)} out "
             f"({c.get('in_flight', 0)} in flight), {c.get('backlog', 0)} in the backlog of {total}"]
    for k in ("lost", "presumed_lost", "submit_unknown", "cancelled"):
        if c.get(k):
            parts.append(f"{c[k]} {k.replace('_', ' ')}")
    text = "; ".join(parts) + "."
    if c.get("presumed_lost") and c.get("backlog") and state not in ("done", "cancelled") and not _has_login_shape(app):
        # by design (Ledger.reserve's by_sender): a facility endpoint can still deliver it late, and then it runs
        text += (" On a facility endpoint a presumed-lost row keeps its slot (a late delivery can still run it): while "
                 f"such rows fill this batch's window nothing more is admitted — cancel('{bid}') or stop_endpoint ends "
                 "the wait.")
    rec = _env_rec(b)
    if phase == "needs_confirmation" and rec is not None and rec.get("unbuildable") and not gone:
        # block environments: a yes cannot mend it — never ask for one that cannot work (review S1)
        text += (f" Paused: {reason}. A yes cannot mend this: the user must change the env — cancel('{bid}', 'abort'), "
                 "then run the batch again with a working env.")
    elif phase == "needs_confirmation":
        text += (f" Paused: {reason}. It resumes only with run_batch(batch_id='{bid}', confirm_spend=True) — ask the "
                 "user first.")
    elif phase == "needs_sizing" and b.get("needs_yes"):
        text += (f" Paused for its size: {reason}. Resume with run_batch(batch_id='{bid}', cores=…, memory_gb=…, "
                 "gpus=…, concurrency=…, confirm_spend=True) once the user has said both — the size and the yes.")
    elif phase == "needs_sizing":
        text += (f" Paused for its size: {reason}. Resume with run_batch(batch_id='{bid}', cores=…, memory_gb=…, "
                 "gpus=…, concurrency=…) once the user has said it; a size that fits this block needs no new yes.")
    text += _over_note(led, bid, b) + gpu_note(app, run, b)
    if phase == "done" and b.get("pilot") and (p := _proposal_of(b)) is not None:
        cores = f"{p.cores} CPU(s)" if p.cores is not None else "no CPU count (no row's CPU-seconds could be read)"
        text += (f" Its rows' use suggests {cores} and {p.memory_gb:g} GB per row (`proposal`; {p.concurrency} at once "
                 "on this block): a size for the next batch.")
    if owner:
        text += f" Another hpc-bridge server holds this batch ({owner}): this is a read of the ledger."
    if c.get("failed") and detail == "summary":
        text += f" status('{bid}', detail='failed') lists the failed rows with their exit codes."
    if run is not None and run.held_by and state == "admitting" and c.get("backlog", 0):
        text += run.held_by
    if run is not None and run.waiting and phase == "admitting" and c.get("backlog", 0) and not run.held_by:
        text += f" Not admitting now: {run.waiting}."
    text += _home_warning(b.get("results_dir"))
    return BatchStatus(
        batch_id=bid, phase=phase, tasks=total, chunk=int(b.get("chunk") or 1), capacity=int(b["capacity"] or 1),
        counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
        results=[_task_result(t, b) for t in rows], offset=offset, next_offset=nxt,
        sizing=_sizing_of(app, run, b), proposal=_proposal_of(b),
        results_dir=batch_dir(str(b["results_dir"]), bid) if b.get("results_dir") else None,
        blocks_seen=json.loads(b.get("blocks_seen") or "[]"), owner=owner, reason=reason, notice=text,
        env=env_mod.info_of_record(app, rec))


# ---- status() with no id: the ledger's listing -----------------------------------------------------------------------

LIST_MAX = 200                 # entries in one listing page
PREVIEW_CHARS = 60             # a command's preview
STALE_READING_S = 3600.0       # an active job or envelope whose meter reading is older than this is said to be stale
_ACTIVE_ENVELOPE = ("open", "exhausted", "draining")


def _ago(secs: float) -> str:
    s = max(0, int(secs))
    return (f"{s // 86400} d" if s >= 86400 else f"{s // 3600} h" if s >= 3600 else f"{s // 60} min" if s >= 60
            else f"{s} s")


def _preview(text: Any) -> str | None:
    line = " ".join(str(text or "").split())
    return (line if len(line) <= PREVIEW_CHARS else line[:PREVIEW_CHARS - 1] + "…") or None


def _batch_stale(app: AppCtx, led: Ledger, b: dict[str, Any], now: float) -> str | None:
    """Why an active batch looks abandoned, from the ledger alone: its server is gone (the lease's pid dead, its
    heartbeat stale), or its block's config was retired (a stop or a reap). Never acted on here."""
    if b["id"] in app.batches:
        return None   # this server runs it
    why = []
    beat = float(b.get("heartbeat") or 0.0)
    holder = Owner(str(b.get("owner_host") or ""), int(b.get("owner_pid") or 0), b.get("owner_start"))
    if now - beat > led.lease_stale_s and not led.holder_alive(holder):
        why.append(f"its server ({holder}) is gone, last heard from {_ago(now - beat)} ago")
    if b.get("endpoint_id") and b.get("uec_hash") and (r := led.retired(str(b["endpoint_id"]), str(b["uec_hash"]))):
        why.append(f"the block it ran on is gone (its config was retired: {r})")
    return "; ".join(why) or None


def _reading_stale(read_at: Any, now: float) -> str | None:
    if read_at is None:
        return "never read by the meter"
    age = now - float(read_at)
    return f"the meter last read it {_ago(age)} ago" if age > STALE_READING_S else None


def listing(app: AppCtx, *, offset: int = 0, limit: int = 50, facility: str | None = None,
            active_only: bool = False) -> BatchStatus:
    """status() with no id: every batch, Jobs-mode job and envelope in the ledger, active first, then newest first —
    one page of at most LIST_MAX. A READ of the ledger: nothing is ticked, admitted, collected or leased, so a listing
    never starts work, and a record that looks abandoned is said to be (`stale`), never changed."""
    try:
        led = ledger_of(app)
    except LedgerError as exc:
        return _refused(str(exc))
    now = _now()
    out: list[tuple[float, LedgerEntry]] = []
    for b in led.batches():
        c = led.counts(b["id"])
        active = b["state"] not in ("done", "cancelled") or _held(c) > 0
        counts = {"done": c.get("done", 0), "failed": c.get("failed", 0), "cancelled": c.get("cancelled", 0),
                  "in_flight": _held(c)}
        if c.get("lost"):
            counts["lost"] = c["lost"]
        out.append((float(b["created_at"]), LedgerEntry(
            id=b["id"], kind="batch", facility=b.get("facility"), state=str(b["state"]), active=active,
            created_at=_iso(float(b["created_at"])) or "", tasks=sum(c.values()), counts=counts,
            command=_preview(b.get("command")), stale=_batch_stale(app, led, b, now) if active else None,
            env=env_mod.label(_env_rec(b)))))
    envs = {e["id"]: e for e in led.envelopes()}
    for e in envs.values():
        active = e["state"] in _ACTIVE_ENVELOPE
        why = [w for w in (
            f"its deadline passed {_ago(now - float(e['deadline']))} ago" if float(e["deadline"]) < now else None,
            _reading_stale(e.get("metered_at"), now)) if w] if active else []
        out.append((float(e["created_at"]), LedgerEntry(
            id=e["id"], kind="envelope", facility=e.get("facility"), state=str(e["state"]), active=active,
            created_at=_iso(float(e["created_at"])) or "", spent=round(float(e.get("spent") or 0.0), 4),
            committed=round(float(e.get("committed") or 0.0), 4), cap=float(e["cap"]), unit=e.get("unit"),
            stale="; ".join(why) or None)))
    for cp in led.campaigns():
        cc = led.campaign_counts(cp["id"])
        held_c = sum(cc.get(k, 0) for k in HOLDING)
        out.append((float(cp["created_at"]), LedgerEntry(
            id=cp["id"], kind="campaign", facility=cp.get("facility"), state=str(cp["state"]),
            active=cp["state"] != "closed", created_at=_iso(float(cp["created_at"])) or "", tasks=sum(cc.values()),
            counts={"done": cc.get("done", 0), "failed": cc.get("failed", 0), "cancelled": cc.get("cancelled", 0),
                    "in_flight": held_c},
            command=_preview(f"up to {cp['max_blocks']} block(s), envelope {cp.get('envelope_id')}"))))
    for j in led.jobs():
        if j.get("source") == "campaign":   # a campaign's reservation: listed as its campaign
            continue
        active = j["state"] in JOB_LIVE
        what = [str(j.get("source") or "submit_job")]   # the ledger keeps a job's script, not its command
        if j.get("array_spec"):
            what.append(f"array {j['array_spec']}")
        if j.get("partition"):
            what.append(f"partition {j['partition']}")
        out.append((float(j["created_at"]), LedgerEntry(
            id=j["id"], kind="job", facility=(envs.get(j["envelope_id"]) or {}).get("facility"),
            state=str(j.get("sched_state") or j["state"]), active=active, created_at=_iso(float(j["created_at"])) or "",
            tasks=int(j.get("tasks") or 1), counts=json.loads(j.get("array_counts") or "{}"),
            command=_preview(", ".join(what)), stale=_reading_stale(j.get("metered_at"), now) if active else None,
            env=env_mod.label(_env_rec(j)))))
    rows = [e for _at, e in sorted(out, key=lambda x: (not x[1].active, -x[0]))
            if (facility is None or e.facility == facility) and (e.active or not active_only)]
    limit = max(1, min(int(limit or 50), LIST_MAX))
    offset = max(0, int(offset or 0))
    page = rows[offset:offset + limit]
    nxt = offset + len(page) if offset + len(page) < len(rows) else None
    stale = [e for e in rows if e.stale]
    text = (f"The ledger holds {len(rows)} record(s)" + (f" on {facility}" if facility else "")
            + f", {sum(e.active for e in rows)} active (listed first, then newest first); this page shows "
            + (f"{offset + 1}–{offset + len(page)}" if page else "none") + "."
            + (f" More with status(offset={nxt})." if nxt is not None else ""))
    if stale:
        text += (" Active but stale (nothing was changed by listing them): "
                 + "; ".join(f"{e.id} — {e.stale}" for e in stale[:5]) + ("…" if len(stale) > 5 else "")
                 + ". status('<id>') reads one again (a batch whose server is gone is taken over: it collects what "
                   "finished and asks before sending anything more); cancel('<id>') ends it.")
    return BatchStatus(kind="list", phase="listed", entries=page, total=len(rows), offset=offset, next_offset=nxt,
                       notice=text)


# ---- poll_task by Globus task id -------------------------------------------------------------------------------------

def is_task_uuid(task_id: str) -> bool:
    return bool(_UUID.match(str(task_id or "")))


async def poll_uuid(app: AppCtx, task_id: str) -> ShellOutcome | None:
    """poll_task with a Globus task id: a batch row (this process's future, else the ledger), or an interactive task
    the ledger recorded at send — its result by REST. None when the ledger knows nothing of it."""
    try:
        led = ledger_of(app)
    except LedgerError:
        return None
    t = led.task_by_tid(task_id)
    if t is not None:
        run = app.batches.get(str(t["batch_id"]))
        if run is not None:
            _collect(app, run)
            await _rest_pull(app, run)
            t = led.task_by_tid(task_id) or t
        if t["state"] in TERMINAL:
            return ShellOutcome(phase="complete" if t["state"] in ("done", "failed") else "failed",
                                exit_code=t.get("rc"), stdout=t.get("tail") or "",
                                stderr_snippet=t.get("stderr_tail") or "", block_state="warm",
                                notice=f"row {t['idx']} of {t['batch_id']}: {t['state']}"
                                       + (f" ({t['settled_by']})" if t.get("settled_by") else "")
                                       + (f"; the whole stdout is at {t['stdout_path']}"
                                          if t.get("stdout_path") else ""))
        return ShellOutcome(phase="running", block_state="warm", task_id=task_id, globus_task_id=task_id,
                            notice=f"row {t['idx']} of {t['batch_id']} is {t['state'].replace('_', ' ')}; "
                                   f"status('{t['batch_id']}') follows the whole batch")
    it = led.itask(task_id)
    if it is None:
        return None
    client = _lookup_client(app)
    got: RestResult | None = None
    if client is not None:
        try:
            got = (await asyncio.to_thread(collect_rest, client, [task_id])).get(task_id)
        except Exception as exc:  # noqa: BLE001 - the service unreachable: the session dir may still answer
            print(f"hpc-bridge: poll_task {task_id}: REST failed ({exc})", file=sys.stderr)
    if got is not None and got.state == "failed":
        return ShellOutcome(phase="failed", exit_code=1, stderr_snippet=got.error[-4000:], block_state="warm",
                            notice="the task failed (its result from the service)")
    if got is not None and got.state == "success":
        rc, out, err = _shell_fields(got.result)
        return dispatch.complete_outcome(SimpleNamespace(returncode=rc, stdout=out, stderr=err), "warm")
    # the service cannot answer (no client yet, unreachable, or it has no result: past its window, or not yet
    # delivered) — the session dir the command wrote its rc and tail to may (session_shell.wrap(result_key=…))
    kept = await _session_result(app, it)
    if kept is not None and kept.ended:
        return ShellOutcome(phase="complete", exit_code=kept.rc, stdout=kept.tail, block_state="warm",
                            notice="read from the session dir on the facility (the service had no result for it): the "
                                   "exit code and the output's last 4 kB")
    if kept is not None and kept.over:
        return ShellOutcome(phase="failed", exit_code=None, stdout=kept.tail, block_state="warm",
                            notice=("No exit status, and it cannot be running any more: the service has no result for "
                                    "it (past its window, or never delivered), and the session dir on the facility "
                                    "holds none — the command was killed at its ceiling (its shell with it, before it "
                                    "could write one), or its block ended under it. Its output's last 4 kB as it "
                                    "stood are above. Its cwd and env changes were not saved; before running it "
                                    "again, check what it already did."))
    if client is None:
        return ShellOutcome(phase="running", block_state="cold", task_id=task_id, globus_task_id=task_id,
                            notice="the ledger knows this task, but no Globus client is up yet to look it up: "
                                   "connect_facility first, then poll_task again")
    return ShellOutcome(phase="running", block_state="warm", task_id=task_id, globus_task_id=task_id,
                        notice="the service lists the task as still pending")


@dataclass
class _Kept:
    """What an interactive task left in its session dir: `ended` — its shell wrote its exit status (`rc`) —, `over` —
    it wrote none, and its `until` (a billed shape's: its ceiling plus the kill's margin, session_shell.wrap) has
    passed on the facility's clock, so it cannot be running any more —, and its output's last 4 kB."""

    rc: int | None
    tail: str
    ended: bool
    over: bool


async def _session_result(app: AppCtx, it: dict[str, Any]) -> _Kept | None:
    """An interactive task's rc and output tail from its session dir, read over the free login shape (an SSH
    endpoint's; a facility MEP has no free channel to read it): None when there is none, or no channel."""
    key, root, sid = it.get("result_key"), it.get("state_dir"), it.get("session_id") or "default"
    if not key or not root or login_runner is None or not _has_login_shape(app):
        return None
    try:
        d = f"{session_shell.Session(str(sid), str(root)).quoted_state_dir()}/results/{shlex.quote(str(key))}"
    except ValueError:
        return None
    cmd = (f'if [ -f {d}/rc ]; then echo "HPCB_RC $(cat {d}/rc)"; fi; '
           f'if [ -f {d}/until ]; then echo "HPCB_UNTIL $(cat {d}/until) $(date +%s)"; fi; '
           f'if [ -f {d}/tail ]; then echo "HPCB_TAIL $(base64 < {d}/tail 2>/dev/null | tr -d \'\\n\')"; fi')
    try:
        res = await login_runner(app)(cmd)
    except Exception:  # noqa: BLE001 - no answer from the files either
        return None
    text = res.stdout or ""
    m = re.search(r"^HPCB_RC (\S*)", text, re.M)
    u = re.search(r"^HPCB_UNTIL (\d+) (\d+)", text, re.M)
    over = m is None and u is not None and int(u.group(2)) > int(u.group(1))
    if m is None and not over:
        return None
    t = re.search(r"^HPCB_TAIL (\S*)", text, re.M)
    rc = int(m.group(1)) if m is not None and m.group(1).lstrip("-").isdigit() else None
    return _Kept(rc=rc, tail=_b64(t.group(1)) if t else "", ended=m is not None, over=over)


def record_interactive(app: AppCtx, task_id: str | None, *, shape: str, session_id: str, result_key: str | None,
                       handle: str | None) -> None:
    """An interactive task the agent may poll by its Globus id after a restart."""
    if not task_id:
        return
    try:
        ledger_of(app).record_itask(str(task_id), endpoint_id=app.state.endpoint_id, shape=shape,
                                    session_id=session_id, result_key=result_key, state_dir=app.scratch_root,
                                    handle=handle)
    except LedgerError:
        pass


_ = (UnknownBatch,)
