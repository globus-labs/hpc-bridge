"""Node telemetry, hpc-bridge's side (vault `Planned/Node telemetry.md`; the node's side is hpc_bridge.counterpart's
telemetry role). A prototype.

What it is: with telemetry on (AppCtx.telemetry — it rides the stewards, AppCtx.stewards), every steward also pushes a
`sample` of its node and its job into its record's mailbox once a minute: the node's CPU, memory and load (/proc), its
job's cgroup (CPU and memory use, the memory limit, OOM kills) and the GPUs nvidia-smi lists. The health data is the
stewards' own; hpc-bridge's ledger adds only what holds each node or slice (the job, block or campaign the steward
witnesses, its session and envelope) and what it bills (the meter's charged and committed; a block's time held).

This module:
- `clean_sample`: a sample as the ledger keeps it, or None — every value typed and bounded; nothing from a node is
  taken as code or as an instruction.
- the reads: any read of a record's mailbox (stewards.read, whoever calls it) keeps the samples it takes (`keep`), and,
  with telemetry on, this process reads every live record's mailbox once a minute (`ensure_reads`, `read_once`), each
  read bounded, at most stewards.CALLS_AT_ONCE at a time, READ_BUDGET_S in all.
- `view`: the samples joined with the ledger — one `Holding` per steward heard — and the rule flags (`flags_of`): GPU
  idle while billed, an OOM kill, memory near its limit, CPU idle while billed, and silence (unknown).

The page is hpc_bridge.dashboard's. Silence is "unknown", never an end: a node that sends nothing may be asleep behind a
proxy, or our reads may be failing. A SAMPLE never moves a job, block, campaign, envelope or steward row, and never
becomes steward evidence. The once-a-minute READS do change evidence as any read does: they take the steward's events
off the exchange and keep them (Ledger.hear), and record each read's outcome (`read_at`, `read_error`), so an answer's
evidence reads fresher (or, after failed reads, `unread`). Nothing here starts, holds or extends a block.
"""
from __future__ import annotations

import asyncio
import base64
import itertools
import math
import re
import time
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from .context import AppCtx
from .ledger import JOB_ENDED, Ledger, job_hold
from .node_install import TELEMETRY_S

READ_EVERY_S = 60.0      # with telemetry on, every live record's mailbox is read this often
READ_BUDGET_S = 10.0     # one pass of those reads, at most
KEEP_S = 7 * 86400.0     # no sample older than this is kept
GPU_IDLE_PCT = 10.0      # a GPU under this utilisation is idle
CPU_IDLE_PCT = 5.0       # a job using under this share of its CPUs is idle
IDLE_N = 5               # …for this many samples in a row (five minutes at one a minute)
MEM_NEAR = 0.9           # a job using this share of its memory limit is near it
SILENT_PERIODS = 3       # no sample for this many periods, after a read of ours that succeeded: unknown
GAP_PERIODS = 2.5        # samples further apart than this many periods are not one stretch (a chart breaks its line)
GPUS_MAX = 16            # as the node program's

_HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
UNKNOWN_PARTS = ("node", "cgroup", "gpu", "sample")
# each number a sample may carry, and the most it may say (past it, or not a finite number of 0 or more: not kept)
_NUMS = {"period_s": 86400.0, "node_cpu_pct": 100.0, "load1": 1e5, "ncpu": 1e5, "mem_total_mb": 1e9,
         "mem_used_mb": 1e9, "job_cpu_used": 1e5, "job_cpus": 1e5, "job_mem_mb": 1e9, "job_mem_limit_mb": 1e9,
         "job_oom_kills": 1e9}
LEVELS = ("critical", "serious", "warning", "unknown")


def on(app: AppCtx) -> bool:
    """Telemetry is on for this process: its flag, and the stewards it rides."""
    return bool(app.stewards and app.telemetry)


def _now() -> float:
    return time.time()


def _bounded(v: Any, hi: float) -> float | None:
    if isinstance(v, bool) or not isinstance(v, int | float) or not math.isfinite(v) or v < 0:
        return None
    return float(min(v, hi))


def clean_sample(ev: Any) -> dict[str, Any] | None:
    """A steward's `sample` as the ledger keeps it, or None when it is not one (schema v1: `v`, `kind` sample, `agent`
    a UUID, `seq` an int >= 1). Every number typed and bounded (`_NUMS`), at most GPUS_MAX GPUs, `unknown` only the
    parts the node program names, a host that does not look like one dropped."""
    if not isinstance(ev, dict) or ev.get("v") != 1 or ev.get("kind") != "sample":
        return None
    seq = ev.get("seq")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
        return None
    try:
        agent = str(uuid.UUID(str(ev.get("agent"))))
    except ValueError:
        return None
    host = ev.get("host")
    out: dict[str, Any] = {"v": 1, "kind": "sample", "agent": agent, "seq": seq,
                           "t": _bounded(ev.get("t"), 1e12),
                           "host": host if isinstance(host, str) and _HOST.match(host) else None}
    for k, hi in _NUMS.items():
        out[k] = _bounded(ev.get(k), hi)
    gpus = ev.get("gpus")
    out["gpus"] = ([{"util": _bounded(g.get("util"), 100.0), "mem": _bounded(g.get("mem"), 1e7),
                     "total": _bounded(g.get("total"), 1e7)} for g in gpus[:GPUS_MAX] if isinstance(g, dict)]
                   if isinstance(gpus, list) else None)
    unknown = ev.get("unknown")
    out["unknown"] = sorted({u for u in unknown if u in UNKNOWN_PARTS}) if isinstance(unknown, list) else []
    return out


def keep(app: AppCtx, led: Ledger, kind: str, ref: str, ev: Any, at: float) -> bool:
    """A message read off record (`kind`, `ref`)'s mailbox that is not a steward event: kept as a sample when it is one
    and telemetry is on (else dropped, as before). True when a new sample was kept."""
    if not on(app):
        return False
    got = clean_sample(ev)
    return got is not None and led.add_sample(kind, ref, got, at)


# ---- the reads -----------------------------------------------------------------------------------------------------

async def read_once(app: AppCtx, *, budget_s: float = READ_BUDGET_S) -> int:
    """Every live record's mailbox read once (stewards.read: its events kept as evidence, its samples here), at most
    stewards.CALLS_AT_ONCE at a time, each bounded by the lesser of stewards.READ_S and what is left of `budget_s`.
    Samples past KEEP_S dropped. Returns how many reads succeeded. Never under app.lock; never raises."""
    from . import batch, stewards

    if not on(app):
        return 0
    try:
        led = batch.ledger_if_any(app)
        boxes = led.live_steward_boxes() if led is not None else []
    except Exception:  # noqa: BLE001 - a ledger that cannot be read here: nothing to read
        return 0
    if led is None or not boxes:
        return 0
    deadline = time.monotonic() + budget_s
    gate = asyncio.Semaphore(stewards.CALLS_AT_ONCE)

    async def one(b: Mapping[str, Any]) -> bool:
        async with gate:
            left = deadline - time.monotonic()
            if left <= 0.2:
                return False
            return await stewards.read(app, str(b["kind"]), str(b["ref"]), budget_s=min(stewards.READ_S, left)) is True

    try:
        got = await asyncio.wait_for(asyncio.gather(*(one(b) for b in boxes), return_exceptions=True), budget_s + 2.0)
    except Exception:  # noqa: BLE001 - a pass cut off: what it read is kept; the next pass reads the rest
        got = []
    try:
        led.prune_samples(_now() - KEEP_S)
    except Exception:  # noqa: BLE001 - pruned at the next pass
        pass
    return sum(1 for g in got if g is True)


def ensure_reads(app: AppCtx) -> None:
    """This process's telemetry reads — started with the stewards' rotation (a placement that made a mailbox, and at
    bind): `read_once` every READ_EVERY_S until no record is live (the next placement starts it again). Telemetry off,
    or `batch_autoloop` off (tests drive `read_once` themselves): never started. It reads the exchange only: it never
    reaches a block."""
    from . import batch, stewards

    if not on(app) or not app.batch_autoloop:
        return
    loc = stewards.local(app)
    if loc.telemetry is not None and not loc.telemetry.done():
        return

    async def run() -> None:
        while True:
            try:
                led = batch.ledger_if_any(app)
                if led is None or not led.live_steward_boxes():
                    return
                await read_once(app)
            except Exception:  # noqa: BLE001 - a failed pass is the next one's
                pass
            if stewards.cancel_requested():   # a cancel Python 3.11's wait_for swallowed: stop, never wait again
                return
            await asyncio.sleep(READ_EVERY_S)

    try:
        loc.telemetry = asyncio.get_running_loop().create_task(run())
    except RuntimeError:   # no running loop (a synchronous caller): the next placement or bind starts it
        loc.telemetry = None


# ---- the view: the samples joined with the ledger, and the rule flags ----------------------------------------------

@dataclass(frozen=True)
class Flag:
    """A rule that held: `key`, its `level` (one of LEVELS: `unknown` is no status, only that nothing can be said), a
    short `label` and one sentence of `detail` saying what the samples showed."""

    key: str
    level: str
    label: str
    detail: str


@dataclass(frozen=True)
class Point:
    """One sample, as the page plots it: `at` our clock at the read that took it, `t` the steward's own clock; the job's
    CPU use as a share of its CPUs, its memory as a share of its limit, the GPUs' mean and highest utilisation; and the
    raw numbers for the table."""

    at: float
    t: float | None
    cpu_pct: float | None
    mem_pct: float | None
    node_cpu_pct: float | None
    node_mem_pct: float | None
    gpu_mean: float | None
    gpu_max: float | None
    gpus: int
    raw: dict[str, Any] = field(default_factory=dict, compare=False)


@dataclass
class Holding:
    """One steward heard (a node, or the slice of one, that a record holds), or a live record with none heard yet:
    what holds it (`holder`, `session`), whether the record is live and bills now by the ledger, what it bills, the
    steward's samples (`points`, oldest first) and the flags."""

    kind: str
    ref: str
    agent: str | None
    holder: str
    session: str | None = None
    facility: str | None = None
    partition: str | None = None
    host: str | None = None
    native: str | None = None
    live: bool = False
    current: bool = True
    state: str = ""
    billing: str = ""
    bills_gpu: bool = False
    steward: str = ""
    period_s: float = TELEMETRY_S
    read_at: float | None = None
    points: list[Point] = field(default_factory=list)
    flags: list[Flag] = field(default_factory=list)
    unit: str = "units"            # what the record bills in (its envelope's unit; a block: node-hours)
    per_node: float | None = None  # what one of its nodes bills an hour, in `unit` (None: not known)
    rate: float | None = None      # what the whole record bills an hour now, in `unit` (None: not known)
    began: float | None = None     # its steward's start (its own clock in `started`, else our read of it)
    ended: float | None = None     # when its steward or its record ended (None: not ended)

    @property
    def worst(self) -> int:
        return min((LEVELS.index(f.level) for f in self.flags), default=len(LEVELS))


def _pct(a: Any, b: Any) -> float | None:
    if not isinstance(a, int | float) or not isinstance(b, int | float) or b <= 0:
        return None
    return max(0.0, min(100.0, 100.0 * float(a) / float(b)))


def point(at: float, t: float | None, b: Mapping[str, Any]) -> Point:
    utils = [float(g["util"]) for g in (b.get("gpus") or []) if isinstance(g, dict)
             and isinstance(g.get("util"), int | float)]
    return Point(at=at, t=t, cpu_pct=_pct(b.get("job_cpu_used"), b.get("job_cpus")),
                 mem_pct=_pct(b.get("job_mem_mb"), b.get("job_mem_limit_mb")),
                 node_cpu_pct=b.get("node_cpu_pct") if isinstance(b.get("node_cpu_pct"), int | float) else None,
                 node_mem_pct=_pct(b.get("mem_used_mb"), b.get("mem_total_mb")),
                 gpu_mean=sum(utils) / len(utils) if utils else None, gpu_max=max(utils) if utils else None,
                 gpus=len(b.get("gpus") or []), raw=dict(b))


def _when(t: float | None) -> str:
    return "an unknown time" if t is None else time.strftime("%Y-%m-%d %H:%M:%SZ", time.gmtime(t))


def _ago(s: float) -> str:
    return f"{s / 60:.0f} min" if s < 5400 else f"{s / 3600:.1f} h"


def _num(v: Any) -> str:
    return "0" if not v else f"{float(v):.3g}" if float(v) < 100 else f"{float(v):,.0f}"


def _stretch(pts: list[Point], period: float) -> bool:
    """`pts` are one stretch of samples: none further apart than GAP_PERIODS periods (by the steward's own clock when
    it has one: a backlog read at once is still the minutes it was taken in)."""
    times = [p.t if p.t is not None else p.at for p in pts]
    return all(b - a <= GAP_PERIODS * period for a, b in itertools.pairwise(times))


def flags_of(h: Holding, now: float) -> list[Flag]:
    """The fixed rules, on a steward's samples (oldest first) and its record's live state (by the ledger):
    - an OOM kill (critical): its job's cgroup counted one;
    - memory near its limit (warning): MEM_NEAR of its job's memory limit, at its newest sample;
    - GPU idle while billed (serious): the record is live and bills GPUs — on positive evidence only, its requested
      GPUs or GPU-hour terms (`_record`), never because nvidia-smi listed some — and every GPU its job sees was under
      GPU_IDLE_PCT in each of its last IDLE_N samples, one stretch;
    - CPU idle while billed (warning): the record is live and its job used under CPU_IDLE_PCT of its CPUs in each of
      its last IDLE_N samples, one stretch — and its GPUs were idle too, or it has none and bills none (a job whose
      few CPUs feed busy GPUs, or whose GPUs the steward cannot see, is not idle);
      (both idle rules speak of now, so they hold only while its newest sample is recent: read within SILENT_PERIODS
      periods of now — stale samples say nothing of now, and silence is said instead);
    - silence (unknown): live, and no sample for SILENT_PERIODS periods by a read of ours that succeeded; or our reads
      of its mailbox not lately successful; or none read yet. Never an end: unknown is all it says."""
    out: list[Flag] = []
    pts = h.points
    last = pts[-1] if pts else None
    if last is not None and (kills := last.raw.get("job_oom_kills")):
        out.append(Flag("oom_kill", "critical", "OOM kill",
                        f"Its job's memory limit killed a process: {int(kills)} OOM kill(s) by its cgroup's count."))
    if last is not None and last.mem_pct is not None and last.mem_pct >= MEM_NEAR * 100:
        out.append(Flag("mem_near_limit", "warning", "Memory near its limit",
                        f"Its job used {last.mem_pct:.0f} % of its {_num(last.raw.get('job_mem_limit_mb'))} MB "
                        f"memory limit at {_when(last.t)}."))
    if not (h.live and h.current):
        return out
    quiet = SILENT_PERIODS * h.period_s
    tail = pts[-IDLE_N:]
    whole = len(tail) == IDLE_N and _stretch(tail, h.period_s) and now - tail[-1].at <= quiet
    if h.bills_gpu and whole and all(p.gpu_max is not None and p.gpu_max < GPU_IDLE_PCT for p in tail):
        out.append(Flag("gpu_idle_billed", "serious", "GPU idle while billed",
                        f"Every GPU its job sees was under {GPU_IDLE_PCT:.0f} % in each of its last {IDLE_N} samples "
                        f"({_ago(IDLE_N * h.period_s)}), while the record bills GPUs."))
    def gpus_quiet(p: Point) -> bool:
        if p.gpus:
            return p.gpu_max is not None and p.gpu_max < GPU_IDLE_PCT
        return not h.bills_gpu and "gpu" not in (p.raw.get("unknown") or [])

    if whole and all(p.cpu_pct is not None and p.cpu_pct < CPU_IDLE_PCT and gpus_quiet(p) for p in tail):
        out.append(Flag("cpu_idle_billed", "warning", "CPU idle while billed",
                        f"Its job used under {CPU_IDLE_PCT:.0f} % of its CPUs in each of its last {IDLE_N} samples "
                        f"({_ago(IDLE_N * h.period_s)}), while the record bills."))
    if h.read_at is None or now - h.read_at > quiet:
        out.append(Flag("unread", "unknown", "Not read lately",
                        "Its mailbox has not been read successfully since "
                        f"{_when(h.read_at) if h.read_at else 'it was placed'}: what its node does now is unknown."))
    elif last is None:
        out.append(Flag("no_sample", "unknown", "No sample yet",
                        "No sample has been read from its steward (its node program may not sample): unknown."))
    elif h.read_at - last.at > quiet:
        out.append(Flag("silent", "unknown", "No sample lately",
                        f"Nothing since {_when(last.t)} by its own clock, by our read at {_when(h.read_at)}: "
                        "unknown."))
    return out


def _hold_words(hold: float, unit: str, metered: bool, metered_at: float | None) -> str:
    if metered:
        return f"holds {_num(hold)} {unit}: charged and committed by the scheduler's accounting" + (
            f", metered {_when(metered_at)}" if metered_at else "")
    return f"holds {_num(hold)} {unit}: its worst case, until the meter reads the scheduler's accounting"


def _record(led: Ledger, kind: str, ref: str, now: float) -> dict[str, Any]:
    """What the ledger says of record (`kind`, `ref`): holder, session, facility, partition, live (it bills now, by the
    ledger), ended (the scheduler says it ended), state, billing, and bills_gpu — only on positive evidence: a job's
    requested GPUs or GPU-hour terms (a block's requested GPUs are not in the ledger: none). What it bills never
    understates: a job's hold as its envelope counts it (`ledger.job_hold`: its worst case until the meter reads it),
    a campaign's from its envelope's job rows (as `ledger.ceiling_share` reads them), a block's time held."""
    if kind == "job":
        j = led.job(ref) or {}
        e = led.envelope(str(j.get("envelope_id"))) if j.get("envelope_id") else None
        unit = str(j.get("unit") or (e or {}).get("unit") or "units")
        metered = (j.get("meter_source") or "none") != "none"
        rate = j.get("rate") if isinstance(j.get("rate"), int | float) and j["rate"] > 0 else None
        nodes = max(1, int(j.get("nodes") or 1)) * max(1, int(j.get("tasks") or 1))   # an array: each task's nodes
        return {"unit": unit, "rate": rate, "per_node": None if rate is None else float(rate) / nodes,
                "ended_at": j.get("ended_at"),
                "holder": f"job {ref}" + (f" · envelope {j['envelope_id']}" if j.get("envelope_id") else ""),
                "session": j.get("session_id") or j.get("approved_by"), "facility": (e or {}).get("facility"),
                "partition": j.get("partition"), "live": j.get("state") == "running",
                "ended": j.get("state") in JOB_ENDED,
                "state": " · ".join(str(x) for x in (j.get("state"), j.get("sched_state")) if x),
                "billing": _hold_words(job_hold(j), unit, metered, j.get("metered_at")) if j else "",
                "bills_gpu": bool(j.get("gpus")) or "gpu" in unit.lower()}
    if kind == "block":
        k = led.block_record(ref) or {}
        up, ended = k.get("up_at"), k.get("ended_at")
        state = (f"ended {_when(ended)} ({k.get('ended_how') or 'released'})" if ended is not None
                 else f"up since {_when(up)}" if up is not None else "requested, not yet up")
        held = ("" if up is None else f"held {_ago(now - float(up))} so far: the scheduler bills its nodes while it is "
                "held" if ended is None else f"held {_ago(float(ended) - float(up))}")
        return {"unit": "node-hours", "per_node": 1.0, "rate": None, "ended_at": ended,   # it bills its nodes held
                "holder": f"block {k.get('request') or ref.split('/', 1)[-1]}", "session": k.get("session"),
                "facility": k.get("facility"), "partition": k.get("partition"),
                "live": up is not None and ended is None, "ended": ended is not None, "state": state,
                "billing": held, "bills_gpu": False}
    m = led.campaign(ref) or {}
    e = led.envelope(str(m.get("envelope_id"))) if m.get("envelope_id") else None
    unit = str((e or {}).get("unit") or "units")
    billing = ""
    if e is not None:
        res = led.job(str(m["job_id"])) if m.get("job_id") else None
        billing = (f"its reservation (job {m['job_id']}) holds {_num(job_hold(res))} {unit}; " if res else "") + (
            f"its envelope holds {_num(led.envelope_held(str(e['id'])))} {unit} (its jobs: charged and committed, or "
            "the worst case until the meter reads them)")
    return {"unit": unit, "per_node": None, "rate": None, "ended_at": m.get("closed_at"),
            "holder": f"campaign {ref}" + (f" · envelope {m['envelope_id']}" if m.get("envelope_id") else ""),
            "session": m.get("session"), "facility": m.get("facility"), "partition": None,
            "live": m.get("state") not in (None, "closed"), "ended": m.get("state") == "closed",
            "state": str(m.get("state") or ""), "billing": billing, "bills_gpu": "gpu" in unit.lower()}


def view(led: Ledger, now: float, *, hours: float = 6.0) -> list[Holding]:
    """The node telemetry page's rows: for each record a steward was placed for whose mailbox is open (or closed within
    `hours`), one `Holding` per steward heard of it — the current one (its newest started) and any earlier run with
    samples in the window — or, live with none heard, one saying so. Joined with the ledger (`_record`), its samples of
    the last `hours`, flagged (`flags_of`). Worst flag first, then live records, then by holder. Reads the ledger
    only."""
    since = now - hours * 3600.0
    by_agent: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for s in led.samples_since(since):
        by_agent.setdefault((str(s["kind"]), str(s["ref"]), str(s["agent"])), []).append(s)
    out: list[Holding] = []
    for box in led.steward_boxes_since(since):
        kind, ref = str(box["kind"]), str(box["ref"])
        rows = led.stewards_of(kind, ref)
        started = [r for r in rows if r.get("started_at") is not None]
        current = str(started[-1]["agent"]) if started else None
        rec = _record(led, kind, ref, now)
        agents = [str(r["agent"]) for r in rows]
        agents += sorted({a for (k, r, a) in by_agent if (k, r) == (kind, ref) and a not in agents})
        open_live = bool(rec["live"]) and box.get("closed_at") is None
        # a steward with samples in the window; and the current one of a live record even with none (unknown)
        shown: list[str | None] = [a for a in agents if (kind, ref, a) in by_agent or (a == current and open_live)]
        if not shown and not open_live:
            continue
        for agent in (shown or [None]):   # (none heard yet: one row saying so)
            st = next((r for r in rows if r["agent"] == agent), {})
            samples = by_agent.get((kind, ref, agent), []) if agent else []
            pts = [point(float(s["at"]), s.get("t"), s.get("body") or {}) for s in samples]
            up = st.get("state", "up") == "up"
            h = Holding(kind=kind, ref=ref, agent=agent, holder=str(rec["holder"]), session=rec["session"],
                        facility=rec["facility"], partition=rec["partition"],
                        host=st.get("host") or next((s.get("host") for s in reversed(samples) if s.get("host")), None),
                        native=st.get("native"), live=bool(rec["live"]) and up,
                        current=agent is None or agent == current, state=str(rec["state"]),
                        billing=str(rec["billing"]), bills_gpu=bool(rec["bills_gpu"]),
                        steward=_steward_words(st, agent, current), read_at=box.get("read_at"), points=pts,
                        unit=str(rec["unit"]), per_node=rec["per_node"], rate=rec["rate"],
                        began=st.get("t_started") or st.get("started_at"),
                        ended=min([float(x) for x in (st.get("t_ended") or st.get("ended_at"), rec["ended_at"])
                                   if isinstance(x, int | float)], default=None))
            if pts and isinstance(pts[-1].raw.get("period_s"), int | float) and pts[-1].raw["period_s"] > 0:
                h.period_s = float(pts[-1].raw["period_s"])
            # its steward sampling now is a job that runs, and bills, until the scheduler says it ended (never shown
            # as billing nothing because the ledger has not caught up: a block before its up_at, a job still queued)
            if (not h.live and h.current and up and pts and not rec["ended"]
                    and now - pts[-1].at <= SILENT_PERIODS * h.period_s):
                h.live = True
                h.state += (" · " if h.state else "") + ("its steward is sampling on its node: counted as running and "
                                                         "billing until the scheduler says otherwise")
            h.flags = flags_of(h, now)
            out.append(h)
    out.sort(key=lambda h: (h.worst, not h.live, h.holder, h.agent or ""))
    return out


def _steward_words(st: Mapping[str, Any], agent: str | None, current: str | None) -> str:
    if agent is None:
        return "no steward heard yet"
    run = "" if agent == current else "an earlier run's steward; "
    if st.get("state") == "exited":
        return f"{run}its steward reported its command exited {st.get('rc')}"
    if st.get("state") == "ending":
        return f"{run}its steward reported it ending ({st.get('reason')})"
    heard = st.get("last_heard")
    return f"{run}its steward last heard {_when(heard)}" if heard else f"{run}its steward has samples only"


def summary(holdings: Iterable[Holding]) -> dict[str, int]:
    """The page's headline counts: steward runs shown, live ones, distinct live hosts, and the flags of each level."""
    hs = list(holdings)
    out = {"shown": len(hs), "live": sum(1 for h in hs if h.live),
           "hosts": len({h.host for h in hs if h.live and h.host})}
    for lv in LEVELS:
        out[lv] = sum(1 for h in hs for f in h.flags if f.level == lv)
    return out


# ---- the timeline: per-minute series per node, grouped by holder (the page's data) -------------------------------

NA = 255   # a minute with no reading (no sample, or that part of it unknown): a gap, never interpolated


def _u8(v: Any, hi: float = 254.0) -> int:
    if not isinstance(v, int | float) or isinstance(v, bool) or not math.isfinite(v):
        return NA
    return round(min(max(float(v), 0.0), hi))


def _b64(vals: Iterable[int]) -> str:
    return base64.b64encode(bytes(vals)).decode()


def _minute(t: float | None, start: float, minutes: int) -> int | None:
    """The minute index (0 … minutes-1, the last one now) time `t` falls in; past `now` counts as now; None before."""
    if t is None:
        return None
    k = int((float(t) - start) // 60)
    return None if k < 0 else min(k, minutes - 1)


def _short(kind: str, ref: str) -> str:
    return ref.split("/", 1)[-1] if kind == "block" else ref


def _node_series(h: Holding, start: float, minutes: int) -> dict[str, Any] | None:
    """One steward's samples as per-minute series over the window (`NA` where it sent nothing — a gap stays a gap):
    the job's CPU and memory (as shares of its CPUs and its limit; the node's where its cgroup was never read, said
    by `cpuSrc` / `memSrc`), the node's CPU, memory and load per CPU, each GPU's utilisation and memory, where the GPU
    part was unknown, and the minutes its cgroup counted an OOM kill. None when its whole run lies outside the
    window."""
    T = minutes
    t0 = _minute(h.began, start, T)
    if h.ended is not None and float(h.ended) < start:
        return None
    t1 = T - 1 if h.ended is None else (_minute(h.ended, start, T) or 0)
    pts = [p for p in h.points if _minute(p.t if p.t is not None else p.at, start, T) is not None]
    if t0 is None:
        t0 = 0 if h.began is not None and float(h.began) < start else None
    first = t0 if t0 is not None else min((_minute(p.t if p.t is not None else p.at, start, T) or 0 for p in pts),
                                          default=0)
    job_cpu = any(p.cpu_pct is not None for p in pts)
    job_mem = any(p.mem_pct is not None for p in pts)
    g = max((p.gpus for p in pts), default=0)
    cpu, mem, ncp, nmm, lp, gu, gx, gk = ([NA] * T for _ in range(8))
    pg, pm = [NA] * (g * T), [NA] * (g * T)
    oom: list[int] = []
    prev_kills: float | None = None
    last: dict[str, Any] = {}
    for p in pts:
        k = _minute(p.t if p.t is not None else p.at, start, T)
        if k is None:
            continue
        r = p.raw
        cpu[k] = _u8(p.cpu_pct if job_cpu else p.node_cpu_pct, 100)
        mem[k] = _u8(p.mem_pct if job_mem else p.node_mem_pct, 100)
        ncp[k], nmm[k] = _u8(p.node_cpu_pct, 100), _u8(p.node_mem_pct, 100)
        if isinstance(r.get("load1"), int | float) and isinstance(r.get("ncpu"), int | float) and r["ncpu"] > 0:
            lp[k] = _u8(100.0 * float(r["load1"]) / float(r["ncpu"]))
        if "gpu" in (r.get("unknown") or []):
            gk[k] = 1
        gpus = [x for x in (r.get("gpus") or []) if isinstance(x, dict)]
        if gpus:
            gu[k], gx[k] = _u8(p.gpu_mean, 100), _u8(p.gpu_max, 100)
            for i, x in enumerate(gpus[:g]):
                pg[i * T + k] = _u8(x.get("util"), 100)
                pm[i * T + k] = _u8(_pct(x.get("mem"), x.get("total")), 100)
        kills = r.get("job_oom_kills")
        if isinstance(kills, int | float):
            if kills > (prev_kills or 0):
                oom.append(k)
            prev_kills = float(kills)
        last = r
    def num(key: str) -> float | None:
        v = last.get(key)
        return float(v) if isinstance(v, int | float) else None
    mem_total = num("mem_total_mb")
    gtot = max((float(x["total"]) for p in pts for x in (p.raw.get("gpus") or []) if isinstance(x, dict)
                and isinstance(x.get("total"), int | float)), default=None)
    return {"host": h.host or "?", "agent": h.agent or "", "native": h.native, "t0": int(first), "t1": int(t1),
            "ncpu": num("job_cpus") or num("ncpu"), "memTotal": mem_total,
            "memLimit": num("job_mem_limit_mb") or mem_total, "gpuTotal": gtot, "g": g,
            "cpuSrc": "job" if job_cpu else "node", "memSrc": "job" if job_mem else "node",
            "cpu": _b64(cpu), "mem": _b64(mem), "ncp": _b64(ncp), "nmm": _b64(nmm), "lp": _b64(lp), "gu": _b64(gu),
            "gx": _b64(gx), "gk": _b64(gk), "pg": _b64(pg), "pm": _b64(pm), "oom": oom,
            "kills": int(prev_kills or 0), "last": last, "current": h.current, "steward": h.steward}


def timeline_rules() -> dict[str, float]:
    """The flag rules' thresholds, as the page applies them minute by minute (`flags_of`'s)."""
    return {"gpuIdle": GPU_IDLE_PCT, "cpuIdle": CPU_IDLE_PCT, "idleN": IDLE_N, "memNear": MEM_NEAR * 100,
            "silentN": SILENT_PERIODS, "gap": GAP_PERIODS}


def timeline(led: Ledger, now: float, *, minutes: int = 180) -> dict[str, Any]:
    """The node telemetry page's data (hpc_bridge.dashboard): every holder — a job, block or campaign a steward
    witnesses, as `view` joins it with the ledger (its billing words, unit and rate, its live state) — with one
    per-minute series per node (`_node_series`) over the last `minutes`, the last minute now. Bounded: `minutes`
    columns a node (the ledger keeps at most SAMPLES_KEPT samples a steward). Silence is a gap, never a value; the
    page derives the flags minute by minute with telemetry's rules (`flags_of`'s thresholds, passed here). Reads the
    ledger only."""
    T = max(15, int(minutes))
    # the last column holds the last whole minute and the one now running (a sample in it is clamped there): a minute
    # not over yet is never shown as one with no sample
    now_min = math.floor(now / 60.0) * 60.0 - 60.0
    start = now_min - (T - 1) * 60.0
    holders: dict[tuple[str, str], dict[str, Any]] = {}
    unheard: list[str] = []
    for h in view(led, now, hours=T / 60.0):
        key = (h.kind, h.ref)
        if h.agent is None:
            unheard.append(h.holder)
            continue
        hd = holders.get(key)
        if hd is None:
            hd = holders[key] = {
                "ref": h.ref, "kind": h.kind, "title": h.holder, "fac": h.facility or "–", "part": h.partition or "–",
                "session": h.session or "", "unit": h.unit, "perNode": h.per_node, "rate": h.rate,
                "billsGpu": h.bills_gpu, "live": False, "state": h.state, "billing": h.billing, "nodes": []}
        node = _node_series(h, start, T)
        if node is None:
            continue
        hd["nodes"].append(node)
        hd["live"] = hd["live"] or h.live
    out = [hd for hd in holders.values() if hd["nodes"]]
    seen: dict[str, int] = {}
    for hd in out:   # a short id for the page, unique
        sid = _short(hd["kind"], hd["ref"])
        seen[sid] = seen.get(sid, 0) + 1
        hd["id"] = sid if seen[sid] == 1 else f"{sid}~{seen[sid]}"
        if hd["kind"] == "block" and hd["rate"] is None:   # a block bills each of its nodes while held
            hd["rate"] = float(sum(1 for n in hd["nodes"] if n["t1"] == T - 1)) if hd["live"] else 0.0
    return {"v": 1, "now": now_min, "T": T, "rules": timeline_rules(),
            "facilities": sorted({hd["fac"] for hd in out}), "kinds": sorted({hd["kind"] for hd in out}),
            "holders": out, "unheard": unheard}
