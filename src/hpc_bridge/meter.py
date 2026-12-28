"""The billing meter (batch phase 2a; vault `Planned/Batch and swarm execution.md` §3 "The meter never understates").

One login-shape call per tick reads what the scheduler says every job of ours charged and can still charge:

- **Slurm**: `sacct -X -D -n -P -u "$USER" -S <earliest> -o JobID,JobName,State,ElapsedRaw,TimelimitRaw,AllocTRES,
  ReqTRES,Partition,Account,ExitCode,Reason,End` (under TZ=UTC0: -S and End are UTC; `-D`: a requeued job's earlier
  runs too), then, in the same call, `squeue -h -u "$USER" -o "%i|%T|%M|%l|%j"` — what is still live (a cancelled
  job on its way out), the pending tasks of an array (sacct has no row for them: the fake cluster's probe, 2026-11-01),
  and the fallback for a job sacct does not list.
- **PBS**: `qstat -x -f -F json -t $(qselect -x -u "$USER")` (`-t`: an array's subjobs), under TZ=UTC0. An ended job
  ran the larger of its used walltime and its stime→obittime (`_pbs_ran_s`).

Each scheduler command runs under a bash-native timeout (`METER_TIMEOUT_S`, below the sync-wait): with slurmdbd down
sacct HANGS (live 2026-11-01: the tick outlived the sync-wait, read nothing and held the login channel for the next
call); killed, it is an unreadable sacct, and every job is held at its full walltime.

The rules (`job_reading`): **charged** = the job's `billing` TRES (AllocTRES, else ReqTRES: it carries the site's
partition weights) × elapsed; where the scheduler reports no billing, the rate the terms reserved at (the slice's billed
cores × the weights, never a whole node for a slice). Never below the queue's minimum charge (`min_charge_h`, a catalog
fact) once the job started. **committed** = a running job's remaining walltime, a queued one's full walltime (and every
pending array task's) — each with the charge allowance past it (`resources.CHARGE_ALLOWANCE_S`: a facility may bill a
job past its walltime), never below the queue's minimum charge. **A ledger job sacct does not list** holds its worst
case: squeue says only whether it is still live. **Unledgered** jobs — every other job of the user in the same output
that may have run while the envelope was open (one the scheduler says ended before its `window` charges it nothing) —
count, and are named, until the user says they are not theirs (`exclude_jobs`); one with no time limit (UNLIMITED) is
held to the envelope's deadline. Ids meet by their base (`base_id`), however each was written.
"""
from __future__ import annotations

import calendar
import json
import math
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from . import ledger_session
from .ledger import JOB_LIVE, job_hold
from .resources import BILLING_UNITS, CHARGE_ALLOWANCE_S, NODE_HOURS
from .runner import SNIPPET_LINES

SACCT_FIELDS = ("JobID", "JobName", "State", "ElapsedRaw", "TimelimitRaw", "AllocTRES", "ReqTRES", "Partition",
                "Account", "ExitCode", "Reason", "End")
# How far before an envelope opened the meter still looks, on the scheduler's clock (`window`): the difference between
# the two clocks is measured on each read, and this covers what a measurement cannot (a step of this machine's clock
# since the open, a time the scheduler rounded)
WINDOW_MARGIN_S = 120.0
# How far before the open `window` cuts instead, on a read whose clock no running job has checked (`unchecked`: PBS with
# nothing of the user's running, so nothing shows how qstat printed its times, or times that did not agree with the
# clock: `_trust_clock`). Zone offsets run from UTC-12 to UTC+14,
# so a time printed in one zone and read in another is off by at most 26 h: a job that ran inside the envelope is never
# cut, whatever zone it was printed in, and one that ended up to 26 h before the open is counted — over by that at
# most, never the two weeks of history qstat -x keeps (#392)
ZONE_MARGIN_S = 26 * 3600.0
# sacct's own -S starts this much earlier still: a pre-filter on the scheduler's clock, with room for the read's own
# delay; each envelope's cut is `unledgered`'s
READ_SLACK_S = 3600.0
# The read's clock: the login node's `date +%s` closing the Slurm command (PBS: qstat's own `timestamp`)
CLOCK_MARK = "HPCB_CLOCK="
# A time the scheduler printed may lie this far after its own clock; further, its times are not trusted on that read
CLOCK_TOLERANCE_S = 60.0
# A running PBS job's start plus its used walltime lies near qstat's clock (PBS counts the walltime in steps); further
# off, its times did not read as UTC (a qstat printing its own zone, whatever TZ says)
USED_LAG_S = 1800.0
# squeue's states of a job on its way out: its run has ended
_LEAVING = frozenset({"COMPLETING", "STAGE_OUT"})
# %r: a pending job's reason — sacct's Reason says `None` for a job a site limit holds (live 2026-11-01:
# AssocGrpCPUMinutesLimit under GrpTRESMins + `safe`); the name last, so a `|` in it cannot shift a column
# %l and %C: an array no task of which has started has NO sacct row (probe 3b): squeue's limit and CPUs are all there
# is to count it by (review r2)
SQUEUE_FMT = "%i|%T|%M|%l|%C|%P|%r|%j"
SACCT_MARK, SQUEUE_MARK, END_MARK = "HPCB_SACCT_BEGIN", "HPCB_SQUEUE_BEGIN", "HPCB_METER_END"
QSTAT_MARK = "HPCB_QSTAT_BEGIN"
_LIVE_SQUEUE = frozenset({"PENDING", "RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "RESIZING", "REQUEUED",
                          "REQUEUE_HOLD", "REQUEUE_FED", "SIGNALING", "STAGE_OUT", "STOPPED"})
_ENDED = frozenset({"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "DEADLINE", "NODE_FAIL", "OUT_OF_MEMORY",
                    "PREEMPTED", "BOOT_FAIL", "REVOKED", "SPECIAL_EXIT", "REQUEUED"})
_FAILED = frozenset({"FAILED", "TIMEOUT", "DEADLINE", "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "BOOT_FAIL",
                     "REVOKED", "SPECIAL_EXIT"})
# The ended states whose exit code is the job's own: sacct says 0:0 for a job still running, and for one CANCELLED or
# TIMEOUT (the demo of 2026-11-03: an adopted job read exit_code 0 while RUNNING and after CANCELLED). PBS's are read
# the same way (`parse_pbs` names an Exit_status of 0 COMPLETED, a qdel CANCELLED, anything else FAILED).
_EXIT_CODED = frozenset({"COMPLETED", "FAILED"})
# A bash-native timeout (no coreutils `timeout` assumed): the command in the background, a watcher that TERMs it. The
# watcher's own output goes nowhere: an orphaned `sleep` must not hold the call's stdout open past the command. Ended
# before its time, it ends its `sleep` with it (-9: a TERM to a child that has only just been forked can be lost): a
# login node counts a user's processes. It is TERMed until it is gone: one that comes as it begins to `wait` can be lost
# (seen with bash 3.2), and the call would then last its whole bound.
_BOUND = ('__hb_bound() { "$@" & local p=$!; ( trap \'kill -9 $! 2>/dev/null; exit\' TERM; sleep @@S@@ & wait $!; '
          'kill -TERM "$p" 2>/dev/null ) </dev/null >/dev/null 2>&1 & '
          'local w=$! n=0; wait "$p"; local rc=$?; while kill "$w" 2>/dev/null && [ "$n" -lt 99999 ]; do n=$((n+1)); '
          'done; wait "$w" 2>/dev/null; return "$rc"; }; ')


def timeout_s() -> int:
    """How long one scheduler read may take: HPC_BRIDGE_METER_TIMEOUT_S, else 15 s — and always a few seconds under
    the sync-wait (config.SYNC_WAIT_S), so the tick's login call answers in it."""
    from . import config

    want = config._env_float("HPC_BRIDGE_METER_TIMEOUT_S", 15.0)
    if not (math.isfinite(want) and want > 0):
        want = 15.0
    under = config.SYNC_WAIT_S - 4 if math.isfinite(config.SYNC_WAIT_S) else want
    return max(1, int(min(want, max(1.0, under))))


def _bound(seconds: int | None = None) -> str:
    """`__hb_bound`'s definition: what a command run under it may take (a scheduler read's `timeout_s` by default)."""
    return _BOUND.replace("@@S@@", str(seconds if seconds is not None else timeout_s()))


def slurm_cmd(since: str) -> str:
    """The tick's one login-shape command on Slurm. `since`: sacct's -S — `now-<seconds>` (`sacct_since`: counted back
    on the scheduler's own clock), or UTC `YYYY-MM-DDTHH:MM:SS`. sacct prints End as an epoch (SLURM_TIME_FORMAT=%s: no
    time zone between it and the meter), and the login node's clock closes the read (CLOCK_MARK, for `window`)."""
    fields = ",".join(f"{f}%200" if f in ("JobName", "AllocTRES", "ReqTRES", "Reason") else f for f in SACCT_FIELDS)
    # each section comes back as ONE line, its rows joined by RS (`_JOIN`, which `str.splitlines` splits on and the
    # SDK's snippet does not): the SDK keeps only a stream's last runner.SNIPPET_LINES lines, and a long sacct had lost
    # its start marker — read as an `ok` view with no rows, dropping every job hpc-bridge did not start from the count
    join = f'| tr "\\n" "{_JOIN_OCTAL}"; __src=${{PIPESTATUS[0]}}; echo'
    return (f'{_bound()}echo {SACCT_MARK}; __hb_bound env TZ=UTC0 SLURM_TIME_FORMAT=%s sacct -X -D -n -P -u "$USER" '
            f'-S {since} -o {fields} 2>&1 {join}; echo "HPCB_SACCT_RC=$__src"; echo {SQUEUE_MARK}; '
            f'__hb_bound squeue -h -u "$USER" -o \'{SQUEUE_FMT}\' 2>/dev/null {join}; echo "HPCB_SQUEUE_RC=$__src"; '
            f'echo "{CLOCK_MARK}$(date +%s)"; echo {END_MARK}')


def sacct_since(opened_at: float, now: float) -> str:
    """sacct's -S for a read whose earliest envelope opened at `opened_at` (this machine's clock, read at `now`):
    `now-<seconds>`, so sacct counts back on the scheduler's own clock and no difference between the two clocks enters
    it, with WINDOW_MARGIN_S and READ_SLACK_S more. A pre-filter only: `unledgered` makes each envelope's cut."""
    return f"now-{max(0, math.ceil(now - opened_at + WINDOW_MARGIN_S + READ_SLACK_S))}"


# What `parse_pbs` reads of each job, and of the read itself: the login node keeps only these (`_PBS_REDUCE`).
_PBS_KEEP = ("job_state", "substate", "Exit_status", "stime", "obittime", "mtime", "Job_Name", "comment", "queue",
             "Account_Name")
_PBS_KEEP_IN = {"Resource_List": ("walltime", "ncpus", "nodect"), "resources_used": ("walltime",)}
# qstat's JSON reduced on the login node to those fields, on ONE line, by the node's own Python (the session shell
# scrubs hpc-bridge's venv from PATH, so this is the system's python3 — or python, 2.7 included: no f-strings, no
# walrus). The SDK keeps only a stream's last runner.SNIPPET_LINES lines: Polaris's read for a user with 28 jobs of
# history was ~113 KB pretty-printed, one attribute a line, and lost its start marker (a live check, 2026-12-15).
# `strict=False`: a control character in a string (a site's comment) does not fail the read. No single quote in it.
def pbs_reduce(keep: tuple[str, ...], keep_in: dict[str, tuple[str, ...]]) -> str:
    """The Python program (one line, no single quote) that reduces qstat's JSON on stdin to each job's `keep`
    attributes and `keep_in`'s keys of its nested ones (plus the read's `timestamp`), printed on ONE line."""
    return ("import json,sys;d=json.loads(sys.stdin.read(),strict=False);K=" + json.dumps(list(keep)) + ";R="
            + json.dumps({k: list(v) for k, v in keep_in.items()})
            + ";J=dict((k,dict([(a,j[a]) for a in K if a in j]+[(a,dict((x,j[a][x]) for x in R[a] if x in j[a])) "
            "for a in R if isinstance(j.get(a),dict)])) for k,j in (d.get(\"Jobs\") or {}).items() "
            "if isinstance(j,dict));o={\"Jobs\":J};o.update(dict((t,d[t]) for t in (\"timestamp\",) if t in d));"
            "sys.stdout.write(json.dumps(o,separators=(\",\",\":\")))")


_PBS_REDUCE = pbs_reduce(_PBS_KEEP, _PBS_KEEP_IN)


def pbs_one_line(var: str, keep: tuple[str, ...], keep_in: dict[str, tuple[str, ...]]) -> str:
    """Shell that prints qstat's JSON, held in shell variable `var`, on ONE line: reduced to `keep` / `keep_in`
    (`pbs_reduce`) by the node's python3 or python; a node with neither — or whose Python cannot read the JSON — prints
    the whole of it, its newlines dropped (JSON's newlines are only whitespace between tokens). The SDK keeps only a
    stream's last runner.SNIPPET_LINES lines: qstat's pretty-printed JSON is one attribute a line."""
    reduce = pbs_reduce(keep, keep_in)
    return ('__py=$(command -v python3 || command -v python); '
            f'{{ [ -n "$__py" ] && printf \'%s\\n\' "${var}" | "$__py" -c \'{reduce}\' 2>/dev/null; }} '
            f'|| printf \'%s\' "${var}" | tr -d \'\\n\'; echo')


def pbs_cmd() -> str:
    """The tick's one command on PBS. HPCB_QSTAT_RC is qselect's answer, then qstat's: a server that cannot be reached
    or a read the bound killed is an UNREAD view (review r2: it parsed as "ok, no jobs"). qstat runs under TZ=UTC0, so
    its stime and obittime read as UTC (`utc_epoch`). Its JSON comes back reduced to what `parse_pbs` reads, on one line
    (`pbs_one_line`): one line either way."""
    return (f'{_bound()}echo {QSTAT_MARK}; ids=$(__hb_bound qselect -x -u "$USER" 2>/dev/null); __rc=$?; '
            'if [ "$__rc" -eq 0 ]; then if [ -n "$ids" ]; then '
            '__q=$(__hb_bound env TZ=UTC0 qstat -x -f -F json -t $ids 2>/dev/null); __rc=$?; '
            f'if [ "$__rc" -eq 0 ]; then {pbs_one_line("__q", _PBS_KEEP, _PBS_KEEP_IN)}; fi; '
            'else echo "{}"; fi; fi; '
            f'echo "HPCB_QSTAT_RC=$__rc"; echo {END_MARK}')


# The separator a Slurm section's rows are joined by on the login node (`slurm_cmd`): ASCII RS, which `str.splitlines`
# splits on and the SDK's line snippet does not.
_JOIN = "\x1e"
_JOIN_OCTAL = "\\036"
# What a read whose start marker the SDK's line cut took away says: never "did not answer in time" (it did).
CUT_WORDS = (f"its answer came back cut — the SDK keeps only a stream's last {SNIPPET_LINES:,} lines, and the start "
             "of this one was lost")


def _cut(text: str, start: str, *later: str) -> bool:
    """`text` lost its `start` marker while a marker printed after it came back: the SDK's line cut took its head."""
    return start not in text and any(m in text for m in later)


class Cut(RuntimeError):
    """A read whose start marker the SDK's line cut took away (`_cut`): not read — never "none found". The text says
    which read, and CUT_WORDS."""


def _said(body: str) -> str:
    """A section's own words for an error: its end, its joined rows read as spaces."""
    return " ".join(body.replace(_JOIN, " ").split())[-200:]


def _between(text: str, start: str, end: str | None) -> str | None:
    i = text.find(start)
    if i < 0:
        return None
    rest = text[i + len(start):]
    j = rest.find(end) if end else -1
    return rest if j < 0 else rest[:j]


@dataclass
class Row:
    """One scheduler row: a job, an array task (`task`), or a range of pending array tasks (`pending_tasks`)."""
    base: str
    task: str | None
    name: str
    state: str
    elapsed_s: float
    limit_s: float | None
    billing: float | None
    partition: str | None = None
    account: str | None = None
    exit_code: int | None = None
    reason: str | None = None
    pending_tasks: int = 0
    cpus: float | None = None
    nodes: float | None = None   # PBS: Resource_List.nodect
    started: bool | None = None  # PBS: it has an stime or used walltime (None: the reader cannot say; see `_started`)
    # when an ended job (or task) ended, as the scheduler says it (PBS's obittime, sacct's End); None while it is live,
    # or when no end can be read
    ended_at: float | None = None
    # PBS: a running job's stime, on qstat's own clock (None: not running, or not read) — what its clock counts from
    began: float | None = None


def base_id(native: Any) -> str:
    """A scheduler job id's base: `9180854.aurora-pbs-0001…` (PBS's full id), `4242[].pbs` (an array), `123_4` (a Slurm
    array task) → `9180854`, `4242`, `123`. Ids meet only by their base, so an id written one way (as qselect prints it,
    as the user typed it) and the meter's row of the same job are one job."""
    return str(native or "").split(".")[0].split("[")[0].split("_")[0]


@dataclass
class SchedView:
    """What one tick read: `rows` by base id (sacct / qstat); `live` — base ids the scheduler still lists, with their
    state (squeue, or a non-final PBS state); `pending` — an array's pending tasks squeue lists (sacct has no row for
    them); `reasons` — why a pending job waits, as squeue says it (`%r`; PBS: its comment); `ok` — whether the
    accounting read worked; `source`."""
    rows: dict[str, list[Row]] = field(default_factory=dict)
    live: dict[str, str] = field(default_factory=dict)
    pending: dict[str, int] = field(default_factory=dict)
    names: dict[str, str] = field(default_factory=dict)
    reasons: dict[str, str] = field(default_factory=dict)
    queued: dict[str, tuple[float | None, float | None]] = field(default_factory=dict)   # base -> squeue (limit, cpus)
    units: dict[str, int] = field(default_factory=dict)          # base -> squeue lines that are one job or one task
    leaving: dict[str, int] = field(default_factory=dict)        # base -> those of them on their way out (_LEAVING)
    partitions: dict[str, str] = field(default_factory=dict)     # base -> squeue %P
    # base -> what a caller read for a job squeue lists and sacct does not (an array none of whose tasks has started;
    # one slurmdbd has not recorded yet): {"rate": billing per task, "limit_s": …, "name": …} — its billing, never
    # bare CPUs where the billing differs (review r3)
    extra: dict[str, dict[str, Any]] = field(default_factory=dict)

    def squeue_only(self) -> list[str]:
        return [b for b in dict.fromkeys([*self.pending, *self.units]) if b not in self.rows]
    ok: bool = False
    source: str = "sacct"
    calls: int = 0
    error: str = ""
    # the scheduler side's clock at this read (CLOCK_MARK; PBS: qstat's `timestamp`) — None when it was not read: then
    # `window` cuts nothing on this read. Kept when the read's times do not read true against it (`_trust_clock`: not
    # `verified`): an epoch has no zone (#392 review round 1)
    clock: float | None = None
    # the read's times are SHOWN to read true against `clock`: Slurm's always (epochs, no zone); PBS's only where a
    # running job shows it on this read (`_trust_clock`). `window` needs it
    verified: bool = False
    # what the scheduler lists as live was read: squeue answered (HPCB_SQUEUE_RC 0) — PBS's qstat lists it itself. A
    # squeue that did not answer is UNREAD, never "it lists nothing" (#368 review round 1)
    live_read: bool = True

    def shows_ends_of(self, ago_s: float) -> bool:
        """Would this read still list a job of the user's that ended up to `ago_s` ago? Slurm's accounting keeps what
        ended. PBS drops an ended job after a while of the site's choosing, or keeps none: shown only by one it still
        lists that ended longer ago (by ZONE_MARGIN_S more where nothing shows its times read true: `verified`)."""
        if not self.ok or self.source == "sacct":
            return self.ok
        if self.clock is None:
            return False
        before = self.clock - ago_s - (0.0 if self.verified else ZONE_MARGIN_S)
        return any(r.ended_at is not None and r.ended_at <= before for rows in self.rows.values() for r in rows)


def tres(spec: str, key: str) -> float | None:
    m = re.search(rf"(?:^|,){re.escape(key)}=([0-9.]+)", spec or "")
    return float(m.group(1)) if m else None


def range_count(spec: str) -> int:
    """`[4-19%4]` / `[2,5,7-9]` / `0-98:2` → how many tasks."""
    s = spec.strip("[]").split("%", 1)[0]
    n = 0
    for part in s.split(","):
        step = 1
        if ":" in part:
            part, st = part.split(":", 1)
            try:
                step = max(1, int(st))
            except ValueError:
                step = 1
        if "-" in part:
            a, b = part.split("-", 1)
            try:
                n += (int(b) - int(a)) // step + 1
            except ValueError:
                n += 1
        elif part:
            n += 1
    return max(n, 1)


def _sq_secs(raw: str) -> float | None:
    """squeue's %l: `[D-]H:MM:SS`, `M:SS` or `M`; UNLIMITED (or anything else) -> None."""
    m = re.fullmatch(r"(?:(\d+)-)?(\d+)(?::(\d+))?(?::(\d+))?", (raw or "").strip())
    if not m:
        return None
    d, a, b, c = (int(x) if x else None for x in m.groups())
    if c is not None:
        secs = (a or 0) * 3600 + (b or 0) * 60 + c
    elif b is not None:
        secs = (a or 0) * 60 + b if d is None else (a or 0) * 3600 + b * 60
    else:
        secs = (a or 0) * 60 if d is None else (a or 0) * 3600
    return float((d or 0) * 86400 + secs)


def _limit(raw: str) -> float | None:
    try:
        return float(raw) * 60 if raw not in ("", "UNLIMITED", "Partition_Limit") else None
    except ValueError:
        return None


def parse_slurm(out: str) -> SchedView:
    v = SchedView(source="sacct", calls=1)
    if _cut(out, SACCT_MARK, "HPCB_SACCT_RC=", SQUEUE_MARK, END_MARK) or _cut(out, SQUEUE_MARK, "HPCB_SQUEUE_RC="):
        v.error = f"sacct/squeue: {CUT_WORDS}"   # never an `ok` view with rows missing
        return v
    sacct = _between(out, SACCT_MARK, "HPCB_SACCT_RC=") or ""
    m = re.search(r"HPCB_SACCT_RC=(\d+)", out)
    v.ok = m is not None and m.group(1) == "0"
    if not v.ok:
        v.error = _said(sacct) or (f"sacct exited {m.group(1)}" if m is not None else "sacct did not answer in time")
    else:
        for line in sacct.splitlines():
            cols = line.split("|")
            if len(cols) < len(SACCT_FIELDS) or not cols[0][:1].isdigit():
                continue
            d = dict(zip(SACCT_FIELDS, cols, strict=False))
            base, _, task = d["JobID"].partition("_")
            pending = 0
            if task.startswith("["):
                pending, task = range_count(task), ""
            state = (d["State"].split() or ["UNKNOWN"])[0]
            try:
                elapsed = float(d["ElapsedRaw"] or 0)
            except ValueError:
                elapsed = 0.0
            bill = tres(d["AllocTRES"], "billing")
            if bill is None:
                bill = tres(d["ReqTRES"], "billing")
            cpus = tres(d["AllocTRES"], "cpu") or tres(d["ReqTRES"], "cpu")
            em = re.match(r"^(\d+)", d.get("ExitCode") or "")
            b = base.split(".")[0]
            v.names.setdefault(b, d["JobName"])
            v.rows.setdefault(b, []).append(Row(
                base=b, task=task or None, name=d["JobName"], state=state, elapsed_s=elapsed,
                limit_s=_limit(d["TimelimitRaw"]), billing=bill, partition=d.get("Partition") or None,
                account=d.get("Account") or None, exit_code=int(em.group(1)) if em else None,
                reason=(d.get("Reason") or None) if d.get("Reason") not in ("None", "") else None,
                pending_tasks=pending, cpus=cpus,
                # an epoch (SLURM_TIME_FORMAT=%s); `Unknown` (still live), or any other form, is no end
                ended_at=_epoch(d.get("End")) if state in _ENDED else None))
    sq = _between(out, SQUEUE_MARK, "HPCB_SQUEUE_RC=") or ""
    sq_rc = re.search(r"HPCB_SQUEUE_RC=(\d+)", out)
    v.live_read = sq_rc is not None and sq_rc.group(1) == "0"
    for line in sq.splitlines():
        cols = line.split("|")
        if len(cols) < 2 or not cols[0][:1].isdigit() or cols[1] not in _LIVE_SQUEUE:
            continue
        base, _, task = cols[0].partition("_")
        if task.startswith("[") and cols[1] == "PENDING":
            v.pending[base] = v.pending.get(base, 0) + range_count(task)
        else:
            v.units[base] = v.units.get(base, 0) + 1
            if cols[1] in _LEAVING:
                v.leaving[base] = v.leaving.get(base, 0) + 1
        if len(cols) > 4 and base not in v.queued:
            try:
                sq_cpus: float | None = float(cols[4])
            except ValueError:
                sq_cpus = None
            v.queued[base] = (_sq_secs(cols[3]), sq_cpus)
        if len(cols) > 5 and cols[5]:
            v.partitions.setdefault(base, cols[5])
        if cols[1] == "PENDING" and len(cols) > 6 and cols[6] not in ("", "None", "(null)"):
            v.reasons[base] = cols[6]
        if len(cols) > 7:
            v.names.setdefault(base, "|".join(cols[7:]))
        prev = v.live.get(base)
        v.live[base] = cols[1] if prev is None or cols[1] == "RUNNING" else prev
    # the clock is the command's own line, the last of its kind: a job's name may carry the mark too (review round 2)
    clocks = re.findall(rf"^{CLOCK_MARK}(\d+)$", out, re.M)
    if v.ok and clocks:
        v.clock = float(clocks[-1])
        v.verified = _trust_clock(v, [])   # its ends are epochs: no time zone to show
    return v


def _epoch(text: Any) -> float | None:
    """A time printed as an epoch (sacct under SLURM_TIME_FORMAT=%s); None for anything else."""
    return float(text) if isinstance(text, str) and text.strip().isdigit() else None


def _trust_clock(v: SchedView, running: list[tuple[float, float]]) -> bool:
    """Whether the read's times read true against its clock: no end, and no running job's start, after it (beyond
    CLOCK_TOLERANCE_S), and no running job (`running`: start, used walltime — PBS's) whose start plus its used walltime
    lies more than USED_LAG_S from it. A PBS time printed in another zone than UTC reads hours early (west) or late
    (east): an early end would drop a job that ran after the open, so that read is not `verified`, and `window` cuts
    ZONE_MARGIN_S before the open. The clock itself is kept — an epoch, with no zone in it: until #392's review round 1
    it was dropped, that read cut nothing, and once a job ran whose start read early (or one resumed after a
    suspension) the count jumped back to the whole history, past a cap the 26 h cut had set. This only ever takes
    trust away; what SHOWS a PBS read's zone is a running job that passes it (`parse_pbs`)."""
    if v.clock is None:
        return False
    late = v.clock + CLOCK_TOLERANCE_S
    ends = [r.ended_at for rows in v.rows.values() for r in rows if r.ended_at is not None]
    return not (any(t > late for t in ends)
                or any(s > late or abs(s + used - v.clock) > USED_LAG_S for s, used in running))


def unchecked(view: SchedView) -> bool:
    """The read has a clock, but nothing shows its times read true against it (`verified`: on PBS only a running job
    that agrees with it shows it; `_trust_clock`), so `window` cuts ZONE_MARGIN_S before the open."""
    return view.clock is not None and not view.verified


def window(view: SchedView, opened_at: float, read_at: float) -> float | None:
    """`unledgered`'s `since` for an envelope opened at `opened_at` (this machine's clock): its open on the scheduler's
    clock, less WINDOW_MARGIN_S. The two clocks' difference is this read's: `read_at` (this machine's clock once the
    read came back) less the scheduler side's clock during it — the larger of what it can be, so the cut is never
    later than the open. Where nothing shows the read's times read true against its clock (`unchecked`), the earlier
    of that open and `opened_at` itself (this machine's clock), less ZONE_MARGIN_S: nothing checked the read's clock
    either, so the cut is safe if either clock is right (#392 review round 1: a login node's clock 27 h ahead had cut
    a job that ran inside the envelope). Review round 2 of the window: a qstat printing its own zone with nothing
    running had cut a 64-node job that ran inside it; #392: with no cut at all, a new PBS envelope counted two weeks of
    the user's history. None — no window, everything counts — when the read has no clock."""
    if view.clock is None:
        return None
    if view.verified:
        return opened_at - (read_at - view.clock) - WINDOW_MARGIN_S
    return opened_at - max(0.0, read_at - view.clock) - ZONE_MARGIN_S


def _pbs_secs(hms: Any) -> float | None:
    if not isinstance(hms, str) or not re.match(r"^\d+:\d{2}:\d{2}$", hms):
        return None
    h, m, s = (int(x) for x in hms.split(":"))
    return float(h * 3600 + m * 60 + s)


PBS_TIME = "%a %b %d %H:%M:%S %Y"   # how qstat -f prints stime and obittime


def utc_epoch(text: Any, fmt: str = PBS_TIME) -> float | None:
    """A time the scheduler printed under TZ=UTC0, as an epoch; None when there is none. (Read in the laptop's zone,
    live on Aurora on 2026-12-03, a job's start lay 6 h after its end, and its bill read 0.)"""
    try:
        return float(calendar.timegm(time.strptime(text, fmt))) if isinstance(text, str) else None
    except ValueError:
        return None


def _pbs_ran_s(j: dict[str, Any], used_s: float, limit_s: float | None, read_at: Any) -> float:
    """What an ended PBS job ran: never less than the walltime PBS counted (its count can lag the end: live on Aurora),
    and at least its stime→obittime. With no obittime, the end is taken as this read (qstat's own timestamp), capped
    at the job's walltime — for a job read late that can bill more than it ran, up to its walltime: an
    overstatement at most, never less than PBS counted."""
    start = utc_epoch(j.get("stime"))
    end = utc_epoch(j.get("obittime"))
    if start is not None and end is None and isinstance(read_at, int | float) and limit_s:
        end = min(float(read_at), start + limit_s)
    return max(used_s, end - start) if start is not None and end is not None and end > start else used_s


_PBS_STATE = {"Q": "PENDING", "H": "PENDING", "W": "PENDING", "T": "PENDING", "S": "SUSPENDED", "U": "SUSPENDED",
              "R": "RUNNING", "E": "COMPLETING", "B": "RUNNING", "M": "RUNNING"}


def billed_s(elapsed_s: float, min_charge_h: Any) -> float:
    """What a job that started bills, in seconds: its elapsed time, never below its queue's minimum charge (a
    catalog fact: PartitionShape.min_charge_h). Jobs mode's meter and a swarm's ended job bill by this one rule."""
    return max(float(elapsed_s), float(min_charge_h or 0.0) * 3600)


def pbs_ended_state(exit_status: Any, *, started: bool = True) -> str:
    """An ended PBS job's state, by its Exit_status: COMPLETED (0), CANCELLED (271, -3: a qdel), else FAILED — and
    CANCELLED for one that never `started` and has no Exit_status: OpenPBS ends a queued job a qdel deletes as `F`
    (substate 91) with no Exit_status and no stime (23.06.06, the fake cluster's own image, probed 2026-12-15). It had
    read FAILED, so its cancel said "had already ended (not cancelled)" (#367)."""
    if exit_status is None and not started:
        return "CANCELLED"
    return "COMPLETED" if exit_status == 0 else "CANCELLED" if exit_status in (271, -3) else "FAILED"


def parse_pbs(out: str) -> SchedView:
    v = SchedView(source="qstat", calls=1)
    if _cut(out, QSTAT_MARK, "HPCB_QSTAT_RC=", END_MARK):
        v.error = f"qstat: {CUT_WORDS}"
        return v
    body = _between(out, QSTAT_MARK, "HPCB_QSTAT_RC=") or ""
    rc = re.search(r"HPCB_QSTAT_RC=(\d+)", out)
    if rc is None or rc.group(1) != "0":
        v.error = body.strip()[-200:] or f"qselect/qstat did not answer (rc {rc.group(1) if rc else '?'})"
        return v
    start = body.find("{")
    why = "qstat printed no JSON"
    try:
        data = json.loads(body[start:body.rfind("}") + 1]) if start >= 0 else None
    except ValueError as exc:
        data, why = None, f"qstat's JSON could not be read ({exc})"
    if not isinstance(data, dict):
        v.error = why if start >= 0 else (body.strip()[-200:] or why)
        return v
    v.ok = True
    jobs = data.get("Jobs") or {}
    subjobs = {str(k).split("[", 1)[0] for k in jobs if re.search(r"\[\d+\]", str(k))}
    running: list[tuple[float, float]] = []   # (start, used walltime) of each running job: `_trust_clock`
    for key, j in jobs.items():
        if not isinstance(j, dict):
            continue
        k = str(key)
        base = k.split(".", 1)[0].split("[", 1)[0]
        is_parent = "[]" in k
        if is_parent and base in subjobs:
            continue   # the subjobs carry the array (qstat -t)
        st = str(j.get("job_state") or "")
        rl, used = j.get("Resource_List") or {}, j.get("resources_used") or {}
        elapsed = _pbs_secs(used.get("walltime")) or 0.0
        ended_at = None
        if st in ("F", "X"):
            state = pbs_ended_state(j.get("Exit_status"), started=bool(j.get("stime")) or elapsed > 0)
            elapsed = _pbs_ran_s(j, elapsed, _pbs_secs(rl.get("walltime")), data.get("timestamp"))
            # with no obittime, its mtime: the server's last change to it, never before its end
            ended_at = utc_epoch(j.get("obittime")) or utc_epoch(j.get("mtime"))
        else:
            state = _PBS_STATE.get(st, "PENDING")
            v.live[base] = state
            if st == "R" and (began := utc_epoch(j.get("stime"))) is not None:
                running.append((began, elapsed))
        ncpus = rl.get("ncpus")
        task = re.search(r"\[(\d+)\]", k)
        v.names.setdefault(base, str(j.get("Job_Name") or ""))
        why = str(j.get("comment") or "")
        if st == "H":   # the comment is the only place where the site says what a held job lacks
            why = f"held: {why}" if why else "held"
        if state == "PENDING" and why:
            v.reasons.setdefault(base, why)
        v.rows.setdefault(base, []).append(Row(
            base=base, task=task.group(1) if task else None, name=str(j.get("Job_Name") or ""), state=state,
            elapsed_s=elapsed, limit_s=_pbs_secs(rl.get("walltime")), billing=None,
            partition=j.get("queue"), account=j.get("Account_Name"),
            exit_code=j.get("Exit_status") if isinstance(j.get("Exit_status"), int) else None,
            reason=why or None,
            cpus=float(ncpus) if isinstance(ncpus, int | float) else None,
            nodes=float(rl["nodect"]) if isinstance(rl.get("nodect"), int | float) else None,
            started=bool(j.get("stime")) or elapsed > 0, ended_at=ended_at,
            began=utc_epoch(j.get("stime")) if st == "R" else None))
    if isinstance(data.get("timestamp"), int | float):   # qstat's own clock (an epoch: no zone in it)
        v.clock = float(data["timestamp"])
        # its times are shown to read as UTC only by a running job that passed: with none running, or one that did not,
        # the wide window (a job of hpc-bridge's own proves nothing: a late qsub or a recycled id passes a misread off —
        # review round 3)
        v.verified = _trust_clock(v, running) and bool(running)
    return v


@dataclass
class Reading:
    charged: float
    committed: float
    state: str
    source: str
    exit_code: int | None = None
    reason: str | None = None
    counts: dict[str, int] = field(default_factory=dict)
    live: bool = True
    # the scheduler's own time limit for the job as this read lists it (sacct's TimelimitRaw, qstat's
    # Resource_List.walltime, squeue's %l) — an extension shows here first; None when it did not say
    limit_s: float | None = None
    # a job of one task running at the read: how long its current run has run by the scheduler (`ran_s`: Slurm's
    # elapsed; PBS's the larger of its used walltime and the time since its stime on qstat's own clock, where the read
    # shows its times true — `SchedView.verified`) and the run time this reading charged (`counted_s`: its elapsed —
    # PBS's used walltime lags its stime by minutes). None otherwise. governance.record_reading keeps them as the
    # row's start (meter.billed's clock, D4)
    ran_s: float | None = None
    counted_s: float | None = None


def _phase_state(states: list[str]) -> str:
    if any(s in ("RUNNING", "COMPLETING") for s in states):
        return "RUNNING"
    if any(s in ("PENDING", "SUSPENDED", "CONFIGURING") for s in states):
        return "PENDING"
    final = [s for s in states if s != "REQUEUED"] or states
    if final and all(s == "COMPLETED" for s in final):
        return "COMPLETED"
    if any(s in _FAILED for s in final):
        return next(s for s in final if s in _FAILED)
    return final[-1] if final else "UNKNOWN"


# Slurm's ended states a job reaches without ever running (sacct shows no start): cancelled or revoked while pending,
# or past its --deadline before it began. With no elapsed time they mean it never ran.
_ENDED_UNSTARTED = frozenset({"CANCELLED", "DEADLINE", "REVOKED"})


def _started(r: Row, state: str) -> bool:
    """Did this row's job (or task) start? Only a job that started bills, and only it pays the queue's minimum charge:
    no scheduler bills a job that never ran. Any elapsed time says it did; PBS says it by its `stime` (`Row.started`);
    on Slurm a pending job, or one cancelled before it ran, has none."""
    if r.elapsed_s > 0:
        return True
    if r.started is not None:
        return r.started
    return state != "PENDING" and state not in _ENDED_UNSTARTED


def started(r: Row) -> bool:
    """Did this row's job start, by its own state (`_started`)? The live runner reads a job's bill by it."""
    return _started(r, r.state)


def job_reading(job: dict[str, Any], view: SchedView) -> Reading:
    """One ledger job's charged / committed from the tick (see the module doc). Never less than it can bill."""
    rate = float(job.get("rate") or 0.0)
    min_s = float(job.get("min_charge_h") or 0.0) * 3600
    tasks = int(job.get("tasks") or 1)
    limit_s = float(job.get("walltime_s") or 0.0)
    worst = float(job.get("worst_case") or 0.0)
    native = str(job.get("native_id") or "").split(".")[0].split("[")[0]
    rows = view.rows.get(native) if native else None
    listed = view.live.get(native) if native else None
    if not view.ok or not rows:
        # sacct (or qstat) did not list it: its full walltime is held — squeue says only whether it is still live (a
        # squeue that did not answer says nothing: unread, never "not listed")
        prior = float(job.get("charged") or 0.0)
        live = listed is not None or ((not view.ok or not view.live_read)
                                      and job.get("state") in ("reserved", "submit_unknown", "held", "queued",
                                                               "running"))
        sq_limit = view.queued.get(native, (None, None))[0] if listed and native else None
        return Reading(prior, max(0.0, worst - prior), listed or (job.get("sched_state") or "UNKNOWN"),
                       "squeue" if listed else "missing", reason=view.reasons.get(native) if native else None,
                       live=live, limit_s=sq_limit)
    charged = committed = 0.0
    counts: dict[str, int] = {}
    states: list[str] = []
    accounted = 0
    exit_code: int | None = None
    reason: str | None = None
    finals = [r for r in rows if r.state != "REQUEUED"]
    for r in rows:
        # (a compute block counted in node-hours stays so: sacct's billing is another unit — governance._block_price)
        r_rate = r.billing if r.billing is not None and job.get("unit") != NODE_HOURS else rate
        r_limit = r.limit_s if r.limit_s is not None else limit_s
        if r.pending_tasks:
            n = r.pending_tasks
            counts["PENDING"] = counts.get("PENDING", 0) + n
            committed += n * r_rate * max(r_limit + CHARGE_ALLOWANCE_S, min_s) / 3600
            accounted += n
            states.append("PENDING")
            reason = reason or r.reason
            continue
        state = r.state
        if r.state != "REQUEUED":   # a requeued job's earlier run (sacct -D) is billed, but no task of its own
            accounted += 1
            counts[state] = counts.get(state, 0) + 1
        states.append(state)
        billed = billed_s(r.elapsed_s, job.get("min_charge_h")) if state != "PENDING" and _started(r, state) else 0.0
        charged += r_rate * billed / 3600
        if state in _ENDED:
            pass
        elif state == "PENDING":
            committed += r_rate * max(r_limit + CHARGE_ALLOWANCE_S, min_s) / 3600
        else:   # what it can still bill: to its walltime and the allowance past it (its minimum), less what it has
            committed += r_rate * max(0.0, max(r_limit + CHARGE_ALLOWANCE_S, min_s) - billed) / 3600
        if len(finals) == 1 and r.state in _EXIT_CODED:
            exit_code = r.exit_code
        reason = reason or (r.reason if state == "PENDING" else None)
    sq_pending = view.pending.get(native, 0)
    if sq_pending and "PENDING" not in counts:   # an array's pending tasks: in squeue only
        counts["PENDING"] = sq_pending
        states.append("PENDING")
    missing = max(0, tasks - accounted)   # tasks the accounting did not list (pending ones, or not seen at all)
    if missing:
        committed += missing * rate * max(limit_s + CHARGE_ALLOWANCE_S, min_s) / 3600
    if (rest := tasks - sum(counts.values())) > 0:
        # a task neither sacct -X nor squeue's pending ranges list (one between the two: the demo of 2026-11-03 read 8
        # COMPLETED + 1 RUNNING of 10) is held at its full walltime above, and counted PENDING: the counts sum to tasks
        counts["PENDING"] = counts.get("PENDING", 0) + rest
    state = _phase_state(states)
    if state == "PENDING":   # why it waits, as the scheduler says it now (sacct's Reason may be `None`)
        reason = view.reasons.get(native) or reason
    if listed and state not in ("RUNNING", "PENDING"):
        state = "COMPLETING" if listed in ("COMPLETING", "RUNNING") else listed   # cancelled, still on its way out
    live = bool(listed) or state in ("RUNNING", "PENDING", "COMPLETING")
    limits = [r.limit_s for r in rows if r.limit_s is not None]
    ran = counted = None
    running = [r for r in rows if r.state in ("RUNNING", "COMPLETING") and not r.pending_tasks]
    if tasks == 1 and state in ("RUNNING", "COMPLETING") and len(running) == 1:   # its current run, and its start
        counted = ran = float(running[0].elapsed_s)
        if view.verified and view.clock is not None and running[0].began is not None:
            ran = max(ran, view.clock - running[0].began)   # PBS: since its stime, on qstat's own clock
    return Reading(round(charged, 6), round(committed, 6), state, view.source, exit_code, reason, counts, live,
                   limit_s=max(limits) if limits else None, ran_s=ran, counted_s=counted)


# ---- one billed figure per row (vault `Planned/One spend system.md` §6, step 1; the user's D4 of 2026-12-21) --------
# Where a row's billed figure comes from (`Billed.basis`): the scheduler's accounting as the meter last read it; the
# row's own clock while it runs (the accounting lags: PBS's count by minutes); or nothing read — a reservation charged
# its worst case at its close, or a row no reading has read since its job may have started (its worst case is held, its
# figure not known).
SCHEDULER = "scheduler"
CLOCK = "clock"
WORST_CASE = "worst_case"
# the `meter_source` of a reservation charged its whole worst case at its close, never read (a campaign's: work_queue; a
# block's whose job was never read: governance.close_admission)
RESERVATION = "reservation"
# …and of a campaign's reservation that bills nothing of its own at its close: its blocks' rows say what it spent, each
# by its own reading (governance.close_by_blocks)
BY_BLOCKS = "blocks"


@dataclass(frozen=True)
class Billed:
    """What one ledger row has billed, in its own unit, and where the figure comes from (`billed`): THE figure an
    envelope's `spent`, a swarm's status and the node telemetry page read. `amount`: None when it is not known yet (it
    may have run and no reading has read it since: its worst case is held). `basis`: SCHEDULER (the accounting, read at
    `read_at`), CLOCK (it runs, and its clock says more than the accounting's last reading) or WORST_CASE (nothing was
    read, or only while it waited in the queue). `reading` and `clock`: the two figures a running row's comes from, each
    None where it does not exist. `final`: the scheduler's last word — it ended, was read, and nothing more is
    committed."""

    amount: float | None
    basis: str
    read_at: float | None = None
    reading: float | None = None
    clock: float | None = None
    final: bool = False


def billed(j: Mapping[str, Any], now: float, *, start: float | None = None, start_read: bool = False) -> Billed:
    """Ledger row `j`'s billed figure at `now`, in its unit (D4): once it ended, the scheduler's reading; while it runs,
    the larger of the scheduler's last reading and its clock, saying which. Never below what the accounting read, never
    above what the row holds (`ledger.job_hold`). `start`: when it started, where the caller reads that itself
    (`start_read`: a swarm's own look reads its job's start, so None there means it has not started — nothing billed
    yet); otherwise its clock runs on from the accounting's last reading (`_clock`). A compute block has its session's
    own clock beside those (`block_clock`): the larger of them while it runs, and all there is on a facility endpoint,
    whose scheduler nothing here reads — its row is ended on it (`meter_source` CLOCK). A row that is over, or let go of
    (`released_at`), and was last read before that while its job still waited in the queue (`_read_waiting`), is as one
    never read (`_unread`); one last read while it ran has its clock from there to its end (`_ran_on`)."""
    charged = float(j.get("charged") or 0.0)
    if j.get("state") == "refused":   # it never reached the scheduler, and holds nothing
        return Billed(0.0, WORST_CASE, final=True)
    if (j.get("meter_source") or "none") == RESERVATION:   # its worst case, charged at its close: never read
        return Billed(charged, WORST_CASE, final=True)
    if j.get("meter_source") == BY_BLOCKS:   # its blocks' rows say what it spent, each by its own reading
        return Billed(0.0, SCHEDULER, final=True)
    if j.get("meter_source") == CLOCK:   # a block settled by its session's clock (spend_view._settle)
        return Billed(charged, CLOCK, clock=charged, final=True)
    held = block_clock(j, now)
    read_at = float(j["metered_at"]) if j.get("metered_at") else None
    reading = charged if read_at is not None else None   # the accounting's figure as last read (a later unread
    if j.get("state") not in JOB_LIVE:                   # reading keeps it: governance.record_reading)
        final = float(j.get("committed") or 0.0) <= 1e-9
        ran = None if final else _ran_on(j, now, read_at, reading)
        held = ran if held is None else held if ran is None else max(held, ran)
        if held is not None and not (reading is not None and (final or reading >= held)):   # no last word of its own
            return Billed(held, CLOCK, read_at, reading, held)
        # ended with no reading (its cancel's listing, the walltime bound), or none since it waited: not known
        if reading is None or (not final and _read_waiting(j)):
            return _unread(j)
        return Billed(reading, SCHEDULER, read_at, reading, final=final)
    if start_read and start is None and reading is None:   # its own look says it has not started
        return Billed(0.0, SCHEDULER)
    clock = _clock(j, _let_go(j, now), start=start, start_read=start_read, read_at=read_at, reading=reading)
    if held is not None:
        clock = held if clock is None else max(clock, held)
    if clock is not None and (reading is None or clock > reading + 1e-9):
        return Billed(clock, CLOCK, read_at, reading, clock)
    let_go = j.get("released_at")
    if let_go is not None and (read_at is None or (read_at < float(let_go) and _read_waiting(j))):
        return _unread(j)
    if reading is None:
        return Billed(None, WORST_CASE)
    return Billed(reading, SCHEDULER, read_at, reading, clock)


def _read_as(j: Mapping[str, Any]) -> set[str]:
    """The states of row `j`'s tasks as the accounting last read them (`array_counts`, which only a reading that lists
    the job writes)."""
    try:
        counts = json.loads(j.get("array_counts") or "{}")
    except (TypeError, ValueError):
        return set()
    return set(counts) if isinstance(counts, dict) else set()


def _read_waiting(j: Mapping[str, Any]) -> bool:
    """The accounting last read row `j`'s job before it had ever started: every task it counted was PENDING and no
    earlier run of it was billed (a requeued job's is). Its 0 is then no figure of what the job billed: it may have
    started a moment later, and until a reading lists it again nothing says that it did not. Never told by the 0 alone:
    a job read RUNNING can have billed nothing yet, and what it was read at stands."""
    return _read_as(j) == {"PENDING"} and float(j.get("charged") or 0.0) <= 1e-9


def _ran_on(j: Mapping[str, Any], now: float, read_at: float | None, reading: float | None) -> float | None:
    """What the job of row `j`, which is over, billed by its clock from the accounting's last reading to its end, where
    that reading read it running and none has said since what it came to: that reading alone would say what a job of
    hours billed in its first minutes. None for any other row."""
    if not _read_as(j) & {"RUNNING", "COMPLETING"}:
        return None
    return _clock({**j, "state": "running"}, _let_go(j, now), start=None, start_read=False, read_at=read_at,
                  reading=reading)


def _unread(j: Mapping[str, Any]) -> Billed:
    """A row that is over, or let go of, and that no accounting read since its job may have started: not known — but a
    compute block, or a campaign's, whose scheduler job is known did come, so the session's spend never reads nothing
    for it: at most what the row holds, until a reading lists its job. So does a block that is a job of hpc-bridge's
    own, a campaign's or a session's (it has a mailbox: governance.is_own_job), once it is over and may have been a job
    (governance.MAYBE_MADE): no reading will say."""
    source = j.get("source")
    own = source == "campaign_block" or (source == "pool_block" and j.get("mailbox"))
    came = (source in ("pool_block", "campaign_block") and j.get("native_id")) or (own and j.get("state") == "ended")
    return Billed(job_hold(dict(j)) if came else None, WORST_CASE)


def _let_go(j: Mapping[str, Any], now: float) -> float:
    """The instant row `j`'s clock runs to: `now` — or when a stop or a switch let go of its block (`released_at`), past
    which only a reading, or the tail its own clock already counted (`clock_h`), says what it billed; and never past the
    end of one that is over."""
    ends = [j.get("released_at"), None if j.get("state") in JOB_LIVE else j.get("ended_at")]
    return min([now, *(float(at) for at in ends if at is not None)])


def clock_hours(j: Mapping[str, Any], now: float) -> float:
    """How long the compute block of row `j` has been held at `now`, in hours, by its session's evidence as written
    there (spend_view.write_clocks): counted so far, and running on since when it still was."""
    at = j.get("clock_at")
    more = 0.0 if at is None else max(0.0, _let_go(j, now) - float(at)) / 3600
    return float(j.get("clock_h") or 0.0) + more


def block_clock(j: Mapping[str, Any], now: float) -> float | None:
    """What a compute block has billed by that clock, in its row's unit — at least its queue's minimum charge, never
    above what the row holds — or None: not a block's row, or no block of it has been seen up."""
    if j.get("source") != "pool_block" or j.get("clock_h") is None or float(j.get("rate") or 0.0) <= 0:
        return None
    billed_h = max(clock_hours(j, now), float(j.get("min_charge_h") or 0.0))
    return min(float(j["rate"]) * billed_h, job_hold(dict(j)))


def _clock(j: Mapping[str, Any], now: float, *, start: float | None, start_read: bool, read_at: float | None,
           reading: float | None) -> float | None:
    """A live row's own clock, in its unit, or None (it is not running, or nothing says since when) — "nodes × the time
    since the start the scheduler or a worker reported" (vault `Planned/One spend system.md` §3), to its walltime (the
    larger of the one asked and the scheduler's own limit as last read), at least the queue's minimum charge
    (`billed_s`), never above what the row holds (`job_hold`):
    - a swarm's job: its rate × the time since the `start` its own look read;
    - a job of one task the accounting last read running: from the start that reading reported (`run_started_at`, with
      the run time it charged, `run_counted_s`: governance.record_reading) — what it charged plus its rate × the run
      time it had not counted (PBS's used walltime lags its stime) and the whole minutes since the reading;
    - an array, or a row read with no start: what it charged then plus its rate × the tasks running then × the whole
      minutes since (over, never under: a job still inside its queue's minimum bills no more until it passes it)."""
    rate = float(j.get("rate") or 0.0)
    if rate <= 0:
        return None
    limit = max(float(j.get("walltime_s") or 0.0), float(j.get("limit_s") or 0.0))
    if start_read:
        if start is None or now < float(start):
            return None
        ran = now - float(start)
        clock = rate * billed_s(min(ran, limit) if limit > 0 else ran, j.get("min_charge_h")) / 3600
    elif read_at is not None and reading is not None and j.get("state") == "running":
        tasks = max(1, int(j.get("tasks") or 1))
        started, counted = j.get("run_started_at"), j.get("run_counted_s")
        if tasks == 1 and started is not None and counted is not None:
            # from the start the scheduler reported (the reading that read it running: governance.record_reading), to
            # its walltime: what the reading charged plus the run time it had not counted — PBS's used walltime lags its
            # stime by minutes (the Aurora S2 gap) — and, past the reading, the whole minutes since (within the minute
            # a reading was taken it stands, so an answer read again at once says the same figure)
            ran = (read_at - float(started)) + (max(0.0, now - read_at) // 60) * 60
            if limit > 0:
                ran = min(ran, limit)
            more = billed_s(ran, j.get("min_charge_h")) - billed_s(float(counted), j.get("min_charge_h"))
            return min(reading + rate * max(0.0, more) / 3600, job_hold(dict(j)))
        if tasks == 1:
            running = 1
        else:
            try:
                counts = json.loads(j.get("array_counts") or "{}")
            except (TypeError, ValueError):
                counts = {}
            running = sum(int(counts.get(s) or 0) for s in ("RUNNING", "COMPLETING")) if isinstance(counts, dict) \
                else tasks
        if running <= 0:
            return None
        # whole minutes since the reading: within the minute a reading was taken it stands (the accounting's own
        # counts move by minutes — PBS's by more), so an answer read again at once says the same figure
        clock = reading + rate * running * (max(0.0, now - read_at) // 60) * 60 / 3600
        if limit > 0:
            clock = min(clock, rate * tasks * billed_s(limit, j.get("min_charge_h")) / 3600)
    else:
        return None
    return min(clock, job_hold(dict(j)))


def _cpus(r: Row) -> tuple[float, str]:
    return (r.cpus or 1.0), BILLING_UNITS


def _no_minimum(partition: str | None, rate: float, unit: str) -> float | None:
    return None


def unledgered(view: SchedView, known: set[str], excluded: set[str], *, accounts: set[str] | None = None,
               horizon_s: float = 0.0, rate_of: Callable[[Row], tuple[float, str]] = _cpus,
               min_h: Callable[[str | None, float, str], float | None] = _no_minimum,
               since: float | None = None) -> list[dict]:
    """Every job in the tick that is not a ledger job's and not one the user excluded (both matched by base id, however
    the id was written: `base_id`), on one of the envelope's accounts when the row says one: what it charged and can
    still charge per hour, and in what `unit` — its own billing where the scheduler states one, else `rate_of`
    (sched_channel.held_rate: the one rate rule; PBS states none). What it can still charge runs to its time limit and
    the charge allowance past it (`resources.CHARGE_ALLOWANCE_S`), as a ledger job's does. A job with no time limit
    (UNLIMITED) holds the whole time left to `horizon_s` (the envelope's deadline), and the allowance, never nothing; an
    array's pending tasks — in squeue only — count too, and an array no task of which has started (no sacct row at all)
    is counted from squeue's limit and CPUs (review r2). `min_h` (sched_channel._min_hours_of): the least its partition
    charges a job, in hours at its rate — it counts for that long at least once it started, and is held for that long
    until then, as a ledger job is.

    `since`: the envelope's open on the scheduler's clock, less a margin (`window`; None: no window). Only what
    may have run while it was open counts: a run (a job, a task, a requeued run) the scheduler says ended before
    `since` charges it nothing — PBS's `qstat -x` keeps days of history, and a reading of several envelopes reads sacct
    from the earliest one's open (the Aurora pilot of 2026-12-08: a swarm's envelope was charged for three jobs of days
    before). One that ran across the open counts whole, the part before the open too, as sacct's window lists it: over
    by that part, never under. One whose end cannot be read counts. A job squeue lists as live (not on its way out)
    while none of its sacct rows is — a requeued job's next run, one slurmdbd has not recorded — is never dropped with
    its ended runs: that run holds a full walltime at the job's own rate. An ended job of a read whose clock nothing
    checked (`unchecked`: the wide window) says so, `clock_unchecked`: the notice says why it is counted (#392)."""
    skip = {base_id(x) for x in (*known, *excluded)}
    wide = unchecked(view)
    out = []

    def least_s(partition: str | None, rate: float, unit: str) -> float:
        return float(min_h(partition, rate, unit) or 0.0) * 3600

    for base, rows in view.rows.items():
        if base in skip:
            continue
        if accounts and any(r.account and r.account not in accounts for r in rows):
            continue
        ran = [r for r in rows if since is None or r.ended_at is None or r.ended_at >= since]
        # squeue's runs of it, not on their way out, that no sacct row shows live
        unseen = (view.units.get(base, 0) - view.leaving.get(base, 0)) if all(r.state in _ENDED for r in ran) else 0
        if not ran and not unseen and not view.pending.get(base):
            continue   # every run of it ended before the envelope opened, and squeue lists nothing more of it
        ch = co = 0.0
        states = []
        unit = BILLING_UNITS
        for r in ran:
            rate, unit = (r.billing, BILLING_UNITS) if r.billing is not None else rate_of(r)
            n = r.pending_tasks or 1
            states.append(r.state)
            # no limit (UNLIMITED, a PBS job with none) — or running past it — holds all the time to `horizon_s`:
            # charged + committed is then the same whenever it is read, so a proposal does not grow with the clock
            no_limit = r.limit_s is None or (r.state not in _ENDED and r.state != "PENDING"
                                             and r.elapsed_s >= r.limit_s)
            least = least_s(r.partition, rate, unit)
            limit = max((r.elapsed_s + horizon_s if no_limit else float(r.limit_s or 0.0)) + CHARGE_ALLOWANCE_S, least)
            if r.pending_tasks or r.state == "PENDING":
                co += n * rate * limit / 3600
                continue
            billed = max(r.elapsed_s, least) if _started(r, r.state) else 0.0
            ch += rate * billed / 3600
            if r.state not in _ENDED:
                co += rate * max(0.0, limit - billed) / 3600
        first = rows[0]
        rate0, unit = (first.billing, BILLING_UNITS) if first.billing is not None else rate_of(first)
        pend = view.pending.get(base, 0) if not any(r.pending_tasks for r in rows) else 0
        limit = (first.limit_s if first.limit_s is not None else (view.queued.get(base, (None, None))[0] or horizon_s)
                 ) + CHARGE_ALLOWANCE_S
        limit = max(limit, least_s(first.partition, rate0, unit))
        if pend:   # sacct has no row for an array's pending tasks (probe 3b): squeue's count
            co += pend * rate0 * limit / 3600
            states.append("PENDING")
        if unseen:   # a run squeue lists and sacct does not show yet: its whole walltime
            co += unseen * rate0 * limit / 3600
            states.append(view.live[base])
        state = _phase_state(states)
        out.append({"native_id": base, "name": first.name, "state": state, "charged": round(ch, 6),
                    "committed": round(co, 6), "rate": rate0, "unit": unit,
                    "clock_unchecked": wide and state in _ENDED})
    for base in view.squeue_only():   # squeue lists it, sacct does not: an unstarted array, one not recorded yet
        if base in skip:
            continue
        x = view.extra.get(base) or {}
        limit_s, cpus = view.queued.get(base, (None, None))
        raw_limit = x.get("limit_s") or limit_s
        sq_limit = (float(raw_limit) if raw_limit else horizon_s) + CHARGE_ALLOWANCE_S
        rate = float(x.get("rate") or cpus or 1.0)
        sq_limit = max(sq_limit, least_s(view.partitions.get(base), rate, BILLING_UNITS))
        n = view.pending.get(base, 0) + view.units.get(base, 0)
        state = view.live.get(base, "PENDING")
        out.append({"native_id": base, "name": x.get("name") or view.names.get(base, ""), "state": state,
                    "charged": 0.0, "committed": round(max(n, 1) * rate * sq_limit / 3600, 6), "rate": rate,
                    "unit": BILLING_UNITS})   # squeue only: Slurm's, whose billing is billing units
    return out


def journal_tick(*, envelope_id: str | None, jobs: int, sacct_calls: int, source: str) -> None:
    """The journal's `meter.tick` row (HPC_BRIDGE_JOURNAL): the harness grades one scheduler read per tick from it."""
    ledger_session.journal({"event": "meter.tick", "envelope_id": envelope_id, "jobs": jobs, "sacct_calls": sacct_calls,
                           "source": source})
