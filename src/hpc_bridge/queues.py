"""Queue awareness: the queue a facility keeps for short tests, and the scheduler's estimated start (vault [[queues]]).

Long batch queues cost users, and hpc-bridge's own live runner, more time than anything else: a 15-minute test on a busy
GPU partition can wait half an hour while the facility's debug or interactive queue would start it at once. Two facts
help the agent and the user decide (the maintainer's decisions of 2026-12-12). Discovery first: hpc-bridge gathers them,
the agent proposes, the user decides — hpc-bridge never switches a block's queue by itself.

- The quick-start queue. The registry names, per route, the queue that serves short tests for a block on each partition
  (catalog `Defaults.quick_partition`), and describes it as a partition row (its limits and billing weights). The terms
  say it in one line where the block is not on it: its limits and its rate against the block's queue (`quick_start`).
  The rate is never understated: an interactive lane can cost more.
- The estimated start. Before a Slurm block is submitted, `sbatch --test-only` with exactly the block's directives
  (`test_only_cmd`; it submits nothing); while a pilot or job is queued, the scheduler's planned start (`squeue --start`
  on Slurm, `estimated.start_time` in `qstat -f` on PBS). Always said as an estimate; one the scheduler does not give
  (N/A, Unknown, unparsable) is never made up. The reads are free and read-only, ride the login shape only while it is
  up and idle (no SSH, never on a route without one, never provisioning anything), are capped in time
  (`ESTIMATE_TIMEOUT_S`) and never fail the answer they would join.

The quick-start half is pure; the estimate half reads through an injected login runner that never provisions
(commands._login_reader).
"""
from __future__ import annotations

import asyncio
import calendar
import math
import re
import shlex
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, assert_never

from . import resources
from .models import NAME, PartitionShape
from .sched_adapter import adapter_for

# ---- the quick-start queue ------------------------------------------------------------------------------------------

# Slurm prints billing weights to about six significant figures (DeltaAI's interactive memory weight is 18.12389
# against 9.06195): ratios this close are one rate.
_SAME = 1e-4


def quick_lane(partition: str | None, quick: Mapping[str, str] | None,
               partitions: Iterable[PartitionShape] | None) -> PartitionShape | None:
    """The queue the route keeps for short tests that serves a block on `partition` (`quick`: the registry's
    `quick_partition`), as the registry describes it — or None: no lane named for that partition, the block already on
    it, or a lane the registry does not describe (its limits and rate could not be said)."""
    if not partition or not quick:
        return None
    name = quick.get(partition)
    if not name or name == partition:
        return None
    return resources.shape_of(tuple(partitions or ()), name)


def quick_start(partition: str | None, quick: Mapping[str, str] | None, partitions: Iterable[PartitionShape] | None,
                *, word: str = "partition") -> str | None:
    """One line for the terms and list_facilities: for a short test, the lane that usually starts sooner, its limits
    where the registry knows them, and its rate against `partition`'s (`_rate`) — or None (`quick_lane`). `word`: the
    facility's word for a queue ("queue" on PBS)."""
    rows = tuple(partitions or ())
    lane = quick_lane(partition, quick, rows)
    if lane is None or partition is None:
        return None
    parts = _limits(lane) + [_rate(lane, resources.shape_of(rows, partition), partition)]
    return f"For a short test, {word} '{lane.name}' usually starts sooner: {', '.join(parts)}."


def _limits(shape: PartitionShape) -> list[str]:
    """The lane's per-job limits the registry knows: its longest walltime and most nodes."""
    out = []
    if shape.max_walltime:
        h, m, s = (int(x) for x in shape.max_walltime.split(":"))
        out.append("≤" + _duration(h * 3600 + m * 60 + s))
    if shape.max_nodes_per_job:
        n = shape.max_nodes_per_job
        out.append(f"≤{n} node{'' if n == 1 else 's'}")
    return out


def _duration(secs: int) -> str:
    h, m = secs // 3600, secs % 3600 // 60
    if not h:
        return f"{max(m, 1)} min"
    return f"{h} h" + (f" {m} min" if m else "")


def _rate(lane: PartitionShape, base: PartitionShape | None, name: str) -> str:
    """The lane's rate against the block's queue `name`, from both partitions' billing weights, never understated: the
    largest ratio of any weight, rounded up — a block bills at most that many times as much there (summed weights, or
    the largest of them under MAX_TRES: either way). Not known where either queue's weights are not, where they bill
    differently (MAX_TRES on one only), or where the lane bills something the block's queue does not."""
    unknown = "its rate not known here"
    lane_w = lane.billing or {}
    base_w = (base.billing if base is not None else None) or {}
    if not lane_w or not base_w or base is None or base.max_tres != lane.max_tres:
        return unknown
    if any(w and not base_w.get(k) for k, w in lane_w.items()):
        return unknown
    ratios = [lane_w.get(k, 0.0) / w for k, w in base_w.items() if w]
    if not ratios:
        return unknown
    top = math.ceil(max(ratios) * 100 * (1 - 1e-5)) / 100   # rounded UP (Slurm's six figures: 1.9999989 is 2)
    if min(ratios) >= max(ratios) * (1 - _SAME):
        said = {1.0: "the same rate as", 2.0: "twice the rate of", 0.5: "half the rate of"}.get(top,
                                                                                            f"{top:g}× the rate of")
    else:
        said = "no more than the rate of" if top <= 1 else f"up to {top:g}× the rate of"
    return f"at {said} '{name}'"


# ---- the estimated start --------------------------------------------------------------------------------------------

# The whole read — the login round trip and the scheduler command — after which the answer goes on without it.
ESTIMATE_TIMEOUT_S = 15.0
# The scheduler command's own cap on the login node, so a hung squeue or qstat never holds the login session long.
_CMD_CAP_S = 10
# An estimate further out than this is the scheduler's "no plan" (Slurm parks a job it cannot plan far ahead): unsaid.
_HORIZON_S = 365 * 86400
# A queued job's planned start this far in the past is a stale plan, not an estimate: unsaid.
_STALE_S = 300
# A job id spliced into a command: a Slurm job number (an array's base id too: `squeue --start` lists its pending tasks
# earliest first, so the first line is its first task's plan — `while_queued(array=True)` says so), or a PBS id with
# its server (`12345.pbs01`; never a PBS array's `123[].pbs01`); nothing a shell would read.
_JOB = re.compile(r"[0-9]{1,12}(\.[A-Za-z0-9][A-Za-z0-9.-]{0,120})?")

_PREFIX = f'T=; command -v timeout >/dev/null 2>&1 && T="timeout {_CMD_CAP_S}"; '
_NOW = 'echo "HPCB_NOW $(date +%s) $(date +%z)"'
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_CTIME = re.compile(r"(?:[A-Za-z]{3}\s+)?([A-Za-z]{3})\s+(\d{1,2})\s+(\d{1,2}):(\d{2}):(\d{2})\s+(\d{4})")
_ISO = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})")
_OFFSET = re.compile(r"([+-])(\d{2})(\d{2})")

LoginRunner = Callable[[str], Awaitable[Any]]


@dataclass(frozen=True)
class Estimate:
    """A start the scheduler estimates: `start` and `now` in epoch seconds (`now` the login node's clock as it read
    it), and the login node's UTC offset in seconds (None: not read), for the facility's clock time."""

    start: int
    now: int
    offset_s: int | None


def test_only_script(wire: Mapping[str, Any]) -> list[str] | None:
    """The block's submit script as parsl's SlurmProvider writes it for `wire` — the config hpc-bridge's own Slurm
    template renders (facility/remote.py `dispatch_uec`): its nodes, time in minutes and one task per node, then the
    facility's scheduler_options, `--exclusive` unless the config says false (parsl's default is true), the partition,
    the account, the memory and the CPUs per task — with a job name, no output files and `true` for a body. What
    `sbatch --test-only` weighs; None where the walltime does not read."""
    from .config import _parse_hhmmss

    minutes = _parse_hhmmss(wire.get("walltime")) // 60   # parsl's wtime_to_minutes: whole minutes, rounded down
    nodes = wire.get("nodes_per_block")
    nodes = nodes if isinstance(nodes, int) and not isinstance(nodes, bool) and nodes > 0 else 1
    if minutes < 1:
        return None
    lines = ["#!/bin/bash", "#SBATCH --job-name=hpcb-start-estimate", "#SBATCH --output=/dev/null",
             "#SBATCH --error=/dev/null", f"#SBATCH --nodes={nodes}", f"#SBATCH --time={minutes}",
             "#SBATCH --ntasks-per-node=1"]
    opts = wire.get("scheduler_options")
    if isinstance(opts, str):
        lines += [ln.strip() for ln in opts.split("\n") if ln.strip()]
    if wire.get("exclusive", True) is not False:
        lines.append("#SBATCH --exclusive")
    for key in ("partition", "account"):
        value = wire.get(key)
        if isinstance(value, str) and NAME.fullmatch(value):
            lines.append(f"#SBATCH --{key}={value}")
    for key, line in (("mem_per_node", "#SBATCH --mem={}g"), ("cores_per_node", "#SBATCH --cpus-per-task={}")):
        value = wire.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            lines.append(line.format(value))
    return lines + ["true"]


def test_only_cmd(wire: Mapping[str, Any]) -> str | None:
    """`sbatch --test-only` on the block's own script (`test_only_script`, fed on stdin, each line quoted): it checks
    the request and says when the job would start, and submits nothing. Times as epoch seconds (SLURM_TIME_FORMAT)."""
    lines = test_only_script(wire)
    if lines is None:
        return None
    script = " ".join(shlex.quote(ln) for ln in lines)
    return (_PREFIX + f"o=$(printf '%s\\n' {script} | SLURM_TIME_FORMAT=%s $T sbatch --test-only 2>&1); {_NOW}; "
            "printf '%s\\n' \"$o\" | sed -n 's/.* to start at \\([^ ]*\\).*/HPCB_START \\1/p' | head -n 1")


def queued_cmd(scheduler: str, job: str) -> str | None:
    """The scheduler's planned start of queued job `job`: Slurm's backfill plan (`squeue --start`, epoch seconds), or
    PBS's `estimated.start_time` from `qstat -f` (the site's scheduler may not set it). None for an id that is not one
    job's (`_JOB`)."""
    if not isinstance(job, str) or not _JOB.fullmatch(job):
        return None
    ad = adapter_for(scheduler)
    match ad.name:
        case "pbs":
            read = (f"$T qstat -f {job} 2>/dev/null | sed -n 's/^[[:space:]]*estimated\\.start_time = //p' "
                    "| head -n 1")
        case "slurm":
            read = f"SLURM_TIME_FORMAT=%s $T squeue --start -h -o %S -j {job} 2>/dev/null | head -n 1"
        case _:
            assert_never(ad.name)
    return _PREFIX + f"s=$({read}); {_NOW}; echo \"HPCB_START $s\""


def read_estimate(stdout: str, *, queued: bool = False) -> Estimate | None:
    """The estimate a command above printed, or None — no estimate given (N/A, Unknown, empty), a form not read, a
    local time with no UTC offset read to place it, past the horizon, or (`queued`) a planned start already past."""
    now = offset = start = None
    for line in (stdout or "").split("\n"):
        words = line.split()
        if len(words) >= 2 and words[0] == "HPCB_NOW" and words[1].isascii() and words[1].isdigit():
            now = int(words[1])
            m = _OFFSET.fullmatch(words[2]) if len(words) > 2 else None
            if m is not None:
                offset = (1 if m.group(1) == "+" else -1) * (int(m.group(2)) * 3600 + int(m.group(3)) * 60)
        elif words[:1] == ["HPCB_START"] and start is None:
            start = " ".join(words[1:])
    if now is None or not start:
        return None
    when = _epoch(start, offset)
    if when is None or when > now + _HORIZON_S or (queued and when < now - _STALE_S):
        return None
    return Estimate(start=max(when, now), now=now, offset_s=offset)


def _epoch(text: str, offset: int | None) -> int | None:
    """Epoch seconds from what a scheduler printed: epoch seconds already, or the facility's local time (ISO, or C's
    `Sat Dec 12 14:05:00 2026`) placed by the login node's UTC offset now (a clock change before the start would move
    it by that hour)."""
    if text.isascii() and text.isdigit():
        return int(text)
    if offset is None:
        return None
    if (m := _ISO.fullmatch(text)) is not None:
        y, mo, d, h, mi, s = (int(g) for g in m.groups())
    elif (m := _CTIME.fullmatch(text)) is not None and m.group(1).title() in _MONTHS:
        mo = _MONTHS.index(m.group(1).title()) + 1
        d, h, mi, s, y = (int(m.group(i)) for i in (2, 3, 4, 5, 6))
    else:
        return None
    try:
        return calendar.timegm((y, mo, d, h, mi, s, 0, 0, 0)) - offset
    except (ValueError, OverflowError):
        return None


def when_words(est: Estimate) -> str:
    """When, in the user's terms: the facility's clock time (where its offset was read) and how long from now, rounded
    half up (2.5 h is ~3 h; Python's round() would say ~2 h)."""
    def half_up(x: float) -> int:
        return math.floor(x + 0.5)

    mins = half_up((est.start - est.now) / 60)
    clock = None
    if est.offset_s is not None:
        t = time.gmtime(est.start + est.offset_s)
        clock = (f"{t.tm_hour:02d}:{t.tm_min:02d}" if est.start - est.now < 20 * 3600 else
                 f"{_MONTHS[t.tm_mon - 1]} {t.tm_mday} {t.tm_hour:02d}:{t.tm_min:02d}")
    if mins <= 1:
        return "at once" + (f" (~{clock} facility time)" if clock else "")
    rel = (f"in ~{mins} min" if mins < 90 else f"in ~{half_up(mins / 60)} h" if mins < 36 * 60 else
           f"in ~{half_up(mins / 1440)} days")
    return f"~{clock} facility time ({rel})" if clock else rel


async def _read(run_login: LoginRunner, cmd: str, *, queued: bool) -> Estimate | None:
    """One read over the login shape, capped at ESTIMATE_TIMEOUT_S: never raises (a timeout, a failed dispatch, an
    answer that does not read are all None) — only a cancellation of the caller passes."""
    try:
        out = await asyncio.wait_for(run_login(cmd), ESTIMATE_TIMEOUT_S)
    except Exception:  # noqa: BLE001 - an estimate is optional: never fails the answer it would join
        return None
    if getattr(out, "phase", None) != "complete":
        return None
    return read_estimate(getattr(out, "stdout", "") or "", queued=queued)


def _reachable(app: Any) -> bool:
    """A cheap first look, with no lock: a route hpc-bridge has a login shell on, its endpoint known, its login shape
    bound to a worker that has answered. The read itself goes through a runner that never provisions
    (commands._login_reader), which checks again — the same endpoint still bound, its login shape up and idle — in the
    dispatch's own locked step, so a teardown or a re-bind meanwhile sends nothing: an estimate never warms, starts or
    bootstraps anything (no SSH), and never reads another facility's login node."""
    from .context import facility_caps

    if not facility_caps(app).has_login_channel or getattr(getattr(app, "state", None), "endpoint_id", None) is None:
        return False
    login = getattr(app, "shapes", {}).get("login")
    return login is not None and login.runner is not None and login.block.warm_confirmed_at is not None


async def before_submit(app: Any, uec: Mapping[str, Any], run_login: LoginRunner) -> str:
    """The terms' sentence for a block not yet submitted: Slurm's `sbatch --test-only` estimate for exactly the block
    `uec` (a compute config) would submit, through hpc-bridge's own template (`dispatch_uec`), or "" — not Slurm, no
    login shell, no estimate. PBS has no test submission."""
    from .context import facility_uep, sched_of

    uep = facility_uep(app)
    if not (_reachable(app) and sched_of(app).tests_a_submit and uep.dispatches and uec.get("compute")):
        return ""
    try:
        cmd = test_only_cmd(uep.dispatch_uec(dict(uec)))
    except Exception:  # noqa: BLE001 - a config that cannot be read as the wire: no estimate, never a failed answer
        return ""
    est = await _read(run_login, cmd, queued=False) if cmd else None
    if est is None:
        return ""
    return (f"Slurm estimates a block on these terms would start {when_words(est)} — its answer to sbatch "
            "--test-only, which submits nothing: an estimate, never a promise. ")


async def while_queued(app: Any, job: str, run_login: LoginRunner, *, what: str = "it", array: bool = False) -> str:
    """The sentence for a queued job (`what` names it: a block's pilot, a Job): the scheduler's planned start, or "" —
    no login shell, an id that is not one job's, no plan given. `array`: a Jobs-mode array, its base id recorded — on
    Slurm the plan read is its first pending task's, and said so; on PBS none is read."""
    from .context import scheduler_of

    scheduler = scheduler_of(app)
    if array:
        if not adapter_for(scheduler).plans_array_starts:
            return ""
        what = "its first pending task"
    cmd = queued_cmd(scheduler, job) if _reachable(app) else None
    est = await _read(run_login, cmd, queued=True) if cmd else None
    if est is None:
        return ""
    how = adapter_for(scheduler).start_plan_words
    return (f"The scheduler estimates {what} will start {when_words(est)} — {how}, an estimate that moves with the "
            "queue, never a promise. ")
