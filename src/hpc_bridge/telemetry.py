"""Node telemetry, hpc-bridge's side (vault `Planned/Node telemetry.md`; the node's side is hpc_bridge.counterpart's
telemetry role). A prototype.

What it is: with telemetry on (AppCtx.telemetry — it rides the stewards, AppCtx.stewards), every steward also pushes a
`sample` of its node and its job into its record's mailbox once a minute: the node's CPU, memory and load (/proc), its
job's cgroup (CPU and memory use, the memory limit, OOM kills) and its GPUs (nvidia-smi's; Intel's by xpu-smi, no
memory size). The health data is the stewards' own; hpc-bridge's ledger adds only what holds each node or slice (the
job, block or campaign the steward witnesses, its session and envelope) and what it bills (the meter's charged and
committed; a block's time held).

This module:
- `clean_sample`: a sample as the ledger keeps it, or None — every value typed and bounded; nothing from a node is
  taken as code or as an instruction.
- the reads: any read of a record's mailbox (stewards.read, whoever calls it) keeps the samples it takes (`keep`), and,
  with telemetry on, this process reads every live record's mailbox once a minute (`ensure_reads`, `read_once`), each
  read bounded, at most stewards.CALLS_AT_ONCE at a time, READ_BUDGET_S in all; an agent's look at its nodes (the
  `node_telemetry` tool, hpc_bridge.telemetry_view) reads those it asks about in between (`refresh`).
- `view`: the samples joined with the ledger — one `Holding` per steward heard; per node of a swarm's job whose
  counterpart sampled (a swarm's counterparts sample their nodes into the swarm's mailbox, which this process's pass
  reads for the swarms it owns: `_swarms_to_read`, swarm_nodes.read_box); and per node of a compute block or of a
  campaign's block that is a node job, whose node program samples in the same way (`_node_jobs_to_read`,
  node_job.read_box; on the page they are the block's, or the campaign's) — and the rule flags (`flags_of`): GPU idle
  while billed, an OOM kill, memory near its limit, CPU idle while billed, and silence (unknown).
- `by_holder`: the holdings by the record that holds them, with its bill and why a node of it is not sampled: what both
  the page (`timeline`) and the tool (telemetry_view) say of a record.

The page is hpc_bridge.dashboard's. Silence is "unknown", never an end: a node that sends nothing may be asleep behind a
proxy, or our reads may be failing. A SAMPLE never moves a job, block, campaign, envelope or steward row, and never
becomes steward evidence. The once-a-minute READS do change evidence as any read does: they take the steward's events
off the exchange and keep them (Ledger.hear), and record each read's outcome (`read_at`, `read_error`), so an answer's
evidence reads fresher (or, after failed reads, `unread`). Nothing here starts, holds or extends a block.
"""
from __future__ import annotations

import asyncio
import base64
import functools
import itertools
import json
import math
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeGuard

from . import ledger_session
from .context import AppCtx, facility_key, is_ours
from .ledger import JOB_ENDED, JOB_LIVE, Ledger, job_hold
from .meter import CLOCK, Billed
from .node_install import TELEMETRY_S

READ_EVERY_S = 60.0      # with telemetry on, every live record's mailbox is read this often
READ_BUDGET_S = 10.0     # one pass of those reads, at most
READ_BOXES_MAX = 200     # …of at most this many mailboxes (newest first): a stale backlog never grows a pass
READ_BACKOFF_MAX_S = 900.0   # a mailbox whose reads keep failing is read at most this seldom
REFRESH_S = 2.5          # an agent's look at its nodes (telemetry_view) waits for newer samples at most this long
FRESH_S = 12.0           # …and reads no mailbox that was read this lately
KEEP_S = 7 * 86400.0     # no sample older than this is kept
PRUNE_EVERY_S = 3600.0   # samples past KEEP_S (and past ledger.SAMPLES_MAX rows) dropped this often, whatever is live
PRUNE_CHUNK = 5000       # …in transactions of at most this many rows each, the event loop free between them
GPU_IDLE_PCT = 10.0      # a GPU under this utilisation is idle
CPU_IDLE_PCT = 5.0       # a job using under this share of its CPUs is idle
IDLE_N = 5               # …for this many samples in a row (five minutes at one a minute)
MEM_NEAR = 0.9           # a job using this share of its memory limit is near it
SILENT_PERIODS = 3       # no sample for this many periods, after a read of ours that succeeded: unknown
GAP_PERIODS = 2.5        # samples further apart than this many periods are not one stretch (a chart breaks its line)
GPUS_MAX = 16            # as the node program's
SLICES_MAX = 256         # the slices a node is cut into, at most, as a sample or a service names one
NODES_MAX = 100_000      # a swarm node's index, at most (a sample naming another is kept without it)

_HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
UNKNOWN_PARTS = ("node", "cgroup", "cpu", "gpu", "custom", "sample")
# each number a sample may carry, and the most it may say (past it, or not a finite number of 0 or more: not kept)
_NUMS = {"period_s": 86400.0, "node_cpu_pct": 100.0, "load1": 1e5, "ncpu": 1e5, "mem_total_mb": 1e9,
         "mem_used_mb": 1e9, "job_cpu_used": 1e5, "job_cpus": 1e5, "job_mem_mb": 1e9, "job_mem_limit_mb": 1e9,
         "job_oom_kills": 1e9}
METRICS_MAX = 24         # the job's own metrics in a sample, at most…
METRICS_BYTES = 1536     # …and at most this much, as JSON (both as the node program's)
_METRIC = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,47}")
LEVELS = ("critical", "serious", "warning", "unknown")


def on(app: AppCtx) -> bool:
    """Telemetry is on for this process: its flag, and the stewards it rides."""
    return bool(app.stewards and app.telemetry)


def _now() -> float:
    return time.time()


def _bounded(v: Any, hi: float) -> float | None:
    return float(min(v, hi)) if _real(v) and v >= 0 else None


def clean_metrics(raw: Any) -> tuple[dict[str, float], bool]:
    """The metrics a job wrote itself, as a sample is kept with them, and whether some of what came was no use: at most
    METRICS_MAX names (`_METRIC`) and finite numbers, negative too, at most METRICS_BYTES as JSON. An entry that is
    none is left out and the others kept; one that is no such object, or is over a cap, leaves nothing. The node
    program's own rule (counterpart.clean_metrics), checked again on what comes off the exchange."""
    if not isinstance(raw, dict) or not 0 < len(raw) <= METRICS_MAX:
        return {}, True
    kept: dict[str, float] = {}
    for k, v in raw.items():
        if not isinstance(k, str) or not _METRIC.fullmatch(k) or isinstance(v, bool):
            continue
        try:
            fv = float(v)
        except (TypeError, ValueError, OverflowError):   # (OverflowError: an integer of thousands of digits)
            continue
        if math.isfinite(fv):
            kept[k] = fv
    if len(json.dumps(kept)) > METRICS_BYTES:
        return {}, True
    return kept, len(kept) < len(raw)


def clean_sample(ev: Any) -> dict[str, Any] | None:
    """A steward's `sample` as the ledger keeps it, or None when it is not one (schema v1: `v`, `kind` sample, `agent`
    a UUID, `seq` an int >= 1). Every number typed and bounded (`_NUMS`), at most GPUS_MAX GPUs, `unknown` only the
    parts the node program names, a host that does not look like one dropped. `custom` (the metrics the job wrote
    itself, `clean_metrics`) and `custom_age_s` are there together or not at all; so in each row of `custom_slices`, a
    node's that is cut into slices: one for each slice that wrote some."""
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
    parts = {u for u in unknown if u in UNKNOWN_PARTS} if isinstance(unknown, list) else set()
    if "custom" in ev:
        custom, dropped = clean_metrics(ev["custom"])
        age = _bounded(ev.get("custom_age_s"), 1e10)
        if custom and age is not None:   # (with no age they could be an earlier run's: not kept)
            out["custom"], out["custom_age_s"] = custom, age
        if dropped or age is None:
            parts.add("custom")
    if "custom_slices" in ev:
        rows, whole = _slice_metrics(ev["custom_slices"])
        if rows:
            out["custom_slices"] = rows
        if not whole:
            parts.add("custom")
    out["unknown"] = sorted(parts)
    node = ev.get("node")   # a swarm counterpart's: its node's index in the swarm's job (the page joins by its agent)
    if isinstance(node, int) and not isinstance(node, bool) and 0 <= node <= NODES_MAX:
        out["node"] = node
    lead = ev.get("lead")   # a node sampler's (#395): the steward it stands beside, whose run its node is counted in
    if isinstance(lead, str):
        try:
            out["lead"] = str(uuid.UUID(lead))
        except ValueError:
            pass
    return out


def _slice_metrics(raw: Any) -> tuple[list[dict[str, Any]], bool]:
    """A sample's `custom_slices`, checked, and whether all of it was of use: the first row of each slice."""
    if not isinstance(raw, list):
        return [], False
    rows: dict[int, dict[str, Any]] = {}
    whole = len(raw) <= SLICES_MAX
    for r in raw[:SLICES_MAX]:
        of = r.get("slice") if isinstance(r, dict) else None
        if not isinstance(of, int) or isinstance(of, bool) or not 0 <= of < SLICES_MAX or of in rows:
            whole = False
            continue
        custom, dropped = clean_metrics(r.get("custom"))
        age = _bounded(r.get("custom_age_s"), 1e10)
        whole = whole and not dropped and age is not None
        if custom and age is not None:
            rows[of] = {"slice": of, "custom": custom, "custom_age_s": age}
    return [rows[i] for i in sorted(rows)], whole


def own_numbers(raw: Mapping[str, Any], of: Collection[int] | None = None) -> tuple[dict[str, Any], float | None]:
    """The numbers a sample's own programs wrote, and how old they are: a whole node's `custom`; of a node cut into
    slices, those of the slices `of` (None: all), each name after its slice's (`slice1.loss`), and the oldest file's
    age. One slice's alone have their own names."""
    if not isinstance(rows := raw.get("custom_slices"), list):
        said, age = raw.get("custom"), raw.get("custom_age_s")
        return (said if isinstance(said, dict) else {}), (age if _real(age) else None)
    rows = [r for r in rows if of is None or r["slice"] in of]
    ages = [r["custom_age_s"] for r in rows]
    alone = of is not None and len(of) == 1
    return {k if alone else f"slice{r['slice']}.{k}": v for r in rows for k, v in r["custom"].items()}, \
        max(ages, default=None)


def sample_of(app: AppCtx, ev: Any) -> dict[str, Any] | None:
    """A message read off a record's mailbox that is not a steward event, as the ledger keeps it: a sample
    (`clean_sample`) when it is one and telemetry is on; else None (dropped, as before)."""
    return clean_sample(ev) if on(app) else None


def keep_samples(led: Ledger, kind: str, ref: str, rows: list[tuple[dict[str, Any], float]]) -> int:
    """One read's samples of record (`kind`, `ref`) — each (`sample_of`'s, our clock at the read) — kept in ONE ledger
    transaction after the read (`Ledger.add_samples`: a copy dropped), never one a sample on the event loop. How many
    were new; a write that failed keeps none (logged nowhere: telemetry is never a reason a read fails)."""
    if not rows:
        return 0
    try:
        return led.add_samples(kind, ref, rows)
    except Exception:  # noqa: BLE001 - the next samples are kept; these are a gap on the page
        return 0


def keep(app: AppCtx, led: Ledger, kind: str, ref: str, ev: Any, at: float) -> bool:
    """One message (`sample_of`), kept at once: True when a new sample was kept. (A read keeps its samples together:
    `keep_samples`.)"""
    got = sample_of(app, ev)
    return got is not None and led.add_sample(kind, ref, got, at)


# ---- the reads -----------------------------------------------------------------------------------------------------

def _prune_services(led: Ledger, now: float | None) -> None:
    """The services of nodes whose record is over dropped as their samples are (`Ledger.prune_services`: KEEP_S, and
    ledger.SERVICES_MAX rows in all). One row a node program: one short transaction. Never raises."""
    from .ledger import SERVICES_MAX

    try:
        led.prune_services((_now() if now is None else now) - KEEP_S, most=SERVICES_MAX)
    except Exception:  # noqa: BLE001 - pruned at the next occasion
        pass


def _prune_chunk(led: Ledger, now: float | None) -> int:
    """ONE bounded prune transaction (`Ledger.prune_samples_chunk`: at most PRUNE_CHUNK rows): how many; 0 on any
    error (pruned at the next occasion)."""
    from .ledger import SAMPLES_MAX

    try:
        return led.prune_samples_chunk((_now() if now is None else now) - KEEP_S, most=SAMPLES_MAX,
                                       limit=PRUNE_CHUNK)
    except Exception:  # noqa: BLE001 - pruned at the next occasion
        return 0


def prune(led: Ledger, now: float | None = None) -> int:
    """Samples read more than KEEP_S ago dropped, and the oldest past ledger.SAMPLES_MAX rows (the table's bound,
    whatever the number of stewards) — in transactions of at most PRUNE_CHUNK rows each, so the ledger's write lock is
    never held long by it. The dashboard command's (its own process, no event loop); the server prunes with
    `prune_async`. No VACUUM (ledger.SAMPLES_MAX says why). How many; never raises. The nodes' services with them."""
    _prune_services(led, now)
    total = 0
    while (n := _prune_chunk(led, now)) > 0:
        total += n
    return total


async def prune_async(led: Ledger, now: float | None = None) -> int:
    """`prune` for the server's event loop: the same bounded transactions, the loop free between each (the review's
    round 2: one transaction over 300,000 expired rows held the loop, and the ledger's write lock, ~3 s). How many."""
    _prune_services(led, now)
    total = 0
    while (n := _prune_chunk(led, now)) > 0:
        total += n
        await asyncio.sleep(0)
    return total


async def housekeep(app: AppCtx) -> None:
    """`prune_async`, at most every PRUNE_EVERY_S in this process — ONLY from the telemetry loop's own task (never at
    a placement, under app.lock, nor on the bind's path), which runs with telemetry on, or with it off while the ledger
    still keeps samples or services (they expire on a timer either way). Never raises."""
    from . import stewards

    loc = stewards.local(app)
    mono = time.monotonic()
    if loc.pruned_at is not None and mono - loc.pruned_at < PRUNE_EVERY_S:
        return
    try:
        led = ledger_session.ledger_if_any(app)
    except Exception:  # noqa: BLE001 - no ledger here: nothing to prune
        return
    if led is not None:
        loc.pruned_at = mono
        await prune_async(led)


_Key = tuple[str, str]   # a mailbox's: a record's kind and ref, ("swarm", its id), or ("job", its row) of a node job


def _off(app: AppCtx, key: _Key, waiting: set[_Key]) -> bool:
    """No read of mailbox `key` now: the exchange said that it is gone, or its reads keep failing and its wait is not
    over (`_after`) — then it is put in `waiting`, for a caller that says so."""
    from . import stewards

    loc = stewards.local(app)
    if key in loc.read_gone:
        return True
    if (skip := loc.read_backoff.get(key)) is not None and time.monotonic() < skip[1]:
        waiting.add(key)
        return True
    return False


def _to_read(app: AppCtx, led: Ledger, waiting: set[_Key]) -> list[dict[str, Any]]:
    """The boxes a pass reads: the live records of THIS process's bound endpoints, on every facility of the session
    (none bound: none) — never another server's, whose exchange may differ —, on this process's exchange (a box on
    another is left alone, with no `read_error` written for it), less those whose mailbox the exchange said is gone and
    those whose reads keep failing (each waits READ_EVERY_S × 2^(failures-1), at most READ_BACKOFF_MAX_S: `waiting`);
    at most READ_BOXES_MAX, newest first."""
    from . import exchange

    eids = dict.fromkeys(on.state.endpoint_id for on in app.views() if on.state.endpoint_id)
    if not eids:
        return []
    url = exchange.exchange_of(app).url
    out = []
    boxes = [box for eid in eids for box in led.live_steward_boxes(endpoint_id=eid)]
    for b in sorted(boxes, key=lambda box: float(box["created_at"] or 0.0), reverse=True):
        if (b.get("exchange") and b["exchange"] != url) or _off(app, (str(b["kind"]), str(b["ref"])), waiting):
            continue
        out.append(b)
    return out[:READ_BOXES_MAX]


def _swarms_to_read(app: AppCtx, led: Ledger, waiting: set[_Key]) -> list[dict[str, Any]]:
    """The swarms' mailboxes a pass reads (their counterparts' samples: counterpart.swarm_samples): every swarm whose
    job can bill (open or closing, its job submitted) that THIS process owns — the owner holds the swarm's exchange
    token and renews its leases (hpc_bridge.swarm_nodes), whatever facility is bound — less the gone and the backed
    off, as `_to_read` (keyed ("swarm", its id))."""
    from . import swarm_sched

    return [r for r in led.swarms(states=("open", "closing"))
            if r.get("mailbox") and r.get("job_id") not in (None, "", "submitting")
            and swarm_sched._owner_is_me(app, r) and not _off(app, ("swarm", str(r["id"])), waiting)]


def _node_jobs_to_read(app: AppCtx, led: Ledger, waiting: set[_Key]) -> list[dict[str, Any]]:
    """The node jobs (a session's compute block, a campaign's blocks: stewards.runs_node_program) whose mailboxes a pass
    reads: each that is live and whose lead is known — before that its first word is its owner's to read —, of this
    server's clients or at a facility it is bound to (a block outlives the server that started it, and its endpoint),
    less the gone and the backed off, at most READ_BOXES_MAX, newest first, as `_to_read` (keyed ("job", its row))."""
    from . import stewards

    here = {facility_key(on) for on in app.views() if on.state.endpoint_id}
    out = []
    for j in led.jobs(states=JOB_LIVE, led=True):
        if not (stewards.runs_node_program(j) and j.get("mailbox") and j.get("lead_agent")):
            continue
        e = led.envelope(str(j["envelope_id"])) or {}
        if ((is_ours(app, e.get("approved_by")) or e.get("facility") in here)
                and not _off(app, ("job", str(j["id"])), waiting)):
            out.append(j)
    return sorted(out, key=lambda j: float(j["created_at"] or 0.0), reverse=True)[:READ_BOXES_MAX]


@dataclass(frozen=True)
class _Box:
    """A mailbox to read: `read`, one read of it within `budget_s`, saying how it went in stewards.read_how's words, and
    `read_at`, our last read of it that succeeded (None: none yet)."""

    read: Callable[..., Awaitable[str]]
    read_at: float | None = None


def _reads(app: AppCtx, led: Ledger, waiting: set[_Key]) -> dict[_Key, _Box]:
    """Every mailbox this process may read now: its live records' (`_to_read`, through stewards.read_how), the swarms'
    it owns (`_swarms_to_read`: their counterparts' samples, through swarm_nodes.read_box, keyed ("swarm", its id)) and
    the node jobs' (`_node_jobs_to_read`, through node_job.read_box); those that wait after failures go in `waiting`.
    With stewards off the last two only: a server that starts none reads none."""
    from . import node_job, stewards, swarm_nodes

    out: dict[_Key, _Box] = {}
    for b in (_to_read(app, led, waiting) if app.stewards else []):
        key = (str(b["kind"]), str(b["ref"]))
        out[key] = _Box(functools.partial(stewards.read_how, app, *key), b.get("read_at"))
    for r in _swarms_to_read(app, led, waiting):
        out["swarm", str(r["id"])] = _Box(functools.partial(swarm_nodes.read_box, app, r), r.get("read_at"))
    for j in _node_jobs_to_read(app, led, waiting):
        out["job", str(j["id"])] = _Box(functools.partial(node_job.read_box, app, j), j.get("box_read_at"))
    return out


def _after(app: AppCtx, key: _Key, how: str) -> None:
    """A box's read outcome into this process's backoff: read — clear; gone — never read again by this loop; failed
    or no token — wait longer before the next (`_off`); cut short, or not tried — nothing."""
    from . import stewards

    loc = stewards.local(app)
    if how == "read":
        loc.read_backoff.pop(key, None)
    elif how == "gone":
        loc.read_gone.add(key)
        loc.read_backoff.pop(key, None)
    elif how in ("failed", "no_token"):
        fails = loc.read_backoff.get(key, (0, 0.0))[0] + 1
        loc.read_backoff[key] = (fails, time.monotonic() + min(READ_BACKOFF_MAX_S, READ_EVERY_S * 2 ** (fails - 1)))


def _claim(app: AppCtx, keys: Iterable[_Key]) -> dict[_Key, asyncio.Future[str]]:
    """Mailboxes `keys` marked as being read (stewards.Local.reading), so that no other pass of this process reads one
    of them and a call that wants one waits for this read. Each future gives how its read went; whoever claims them
    must `_release` them, however its pass ends."""
    from . import stewards

    loop = asyncio.get_running_loop()
    claims: dict[_Key, asyncio.Future[str]] = {k: loop.create_future() for k in keys}
    stewards.local(app).reading.update(claims)
    return claims


def _release(app: AppCtx, claims: Mapping[_Key, asyncio.Future[str]], how: str = "not_tried") -> None:
    """The claims are over: their mailboxes free to read, and those who wait for one told `how` it went."""
    from . import stewards

    reading = stewards.local(app).reading
    for key, fut in claims.items():
        if reading.get(key) is fut:
            del reading[key]
        if not fut.done():
            fut.set_result(how)


async def _read_boxes(app: AppCtx, boxes: Mapping[_Key, _Box], claims: Mapping[_Key, asyncio.Future[str]], *,
                      budget_s: float) -> int:
    """`boxes` read, each claim released as its read ends: at most stewards.CALLS_AT_ONCE at a time, each bounded by the
    lesser of stewards.READ_S and what is left of `budget_s`, all over ONE HTTP session (exchange.one_session: one TLS
    handshake a pass, not one a box; its opening bounded by `budget_s`). How many succeeded. A read that raised counts
    as not tried; a cancel goes on, with what was read kept (`_release` the rest: the caller's)."""
    from . import exchange, stewards

    deadline = time.monotonic() + budget_s
    gate = asyncio.Semaphore(stewards.CALLS_AT_ONCE)
    read = 0

    async def one(key: _Key, box: _Box) -> None:
        nonlocal read
        how = "not_tried"
        async with gate:
            if (left := deadline - time.monotonic()) > 0.2:
                try:
                    how = await box.read(budget_s=min(stewards.READ_S, left))
                except Exception:  # noqa: BLE001 - proves nothing of the mailbox: the next pass tries it again
                    how = "not_tried"
        _after(app, key, how)
        read += how == "read"
        _release(app, {key: claims[key]}, how)

    try:
        async with exchange.one_session(exchange.exchange_of(app), open_s=budget_s):
            async with asyncio.timeout(budget_s + 2.0):
                await asyncio.gather(*(one(k, b) for k, b in boxes.items()))
    except Exception:  # noqa: BLE001 - a pass cut off: what it read is kept; the next pass reads the rest
        pass
    return read


async def read_once(app: AppCtx, *, budget_s: float = READ_BUDGET_S) -> int:
    """This process's live records' mailboxes read once (`_reads`: its bound endpoint's, on its exchange, less the gone
    and the backed off), in `budget_s` in all (`_read_boxes`) — their events kept as evidence, each read's samples kept
    together after it. One that an agent's look is reading now (`refresh`) is left to it. A read the pass's limit cuts
    short writes no `read_error` (stewards: `cut`). Returns how many reads succeeded. Never under app.lock; never
    raises."""
    from . import stewards

    if not on(app):
        return 0
    try:
        led = ledger_session.ledger_if_any(app)
        boxes = {} if led is None else _reads(app, led, set())
    except Exception:  # noqa: BLE001 - a ledger that cannot be read here: nothing to read
        return 0
    reading = stewards.local(app).reading
    boxes = {k: b for k, b in boxes.items() if k not in reading}
    if not boxes:
        return 0
    claims = _claim(app, boxes)
    try:
        return await _read_boxes(app, boxes, claims, budget_s=budget_s)
    finally:
        _release(app, claims)


async def refresh(app: AppCtx, led: Ledger, only: Collection[_Key] | None = None) -> int:
    """Newer samples for an agent's look at its nodes (`read_now`), with telemetry on: nothing is read for them with it
    off. How many mailboxes were not read."""
    return await read_now(app, led, only) if on(app) else 0


async def read_now(app: AppCtx, led: Ledger, only: Collection[_Key] | None = None, *,
                   fresh_s: float | None = None) -> int:
    """The mailboxes of `only` (None: every one `read_once` reads) read now, whatever telemetry says (what a node
    advertises comes with it off too), REFRESH_S in all, and how many of them were not (their reads failed or wait
    after failures, or took longer: 0, all are fresh). What it does not do again: a mailbox read within `fresh_s`
    (None: FRESH_S) is not read, and one that is being read — by the minute's pass, or for another call — is waited
    for, never read twice. The reads run as a task of the server's own, with the time a pass gives them: the wait ends
    at REFRESH_S and they go on. (One cut short loses what the exchange has already sent it, a job's `exit` among it.)
    So a caller cancelled here ends neither them nor another caller's wait, and each mailbox is released when its read
    ends, however it ends. It reads the exchange and writes the ledger, as every read does; never under app.lock.
    Raises only where the ledger cannot be read."""
    from . import sched_channel, stewards

    waiting: set[_Key] = set()
    now, fresh = _now(), FRESH_S if fresh_s is None else fresh_s
    want = {k: b for k, b in _reads(app, led, waiting).items()
            if (only is None or k in only) and not (b.read_at is not None and 0 <= now - float(b.read_at) < fresh)}
    late = sum(1 for k in waiting if only is None or k in only)
    reading = stewards.local(app).reading
    asked = [reading[k] for k in want if k in reading]
    if mine := {k: b for k, b in want.items() if k not in reading}:
        claims = _claim(app, mine)   # before the task's first step: a call right after this one waits for these
        asked += claims.values()
        work = _read_boxes(app, mine, claims, budget_s=READ_BUDGET_S)
        task = app.reconciler.start_or_none("telemetry refresh", work, context=sched_channel.detached_context())
        if task is None:   # the server is closing: read nothing, leave nothing claimed
            _release(app, claims)
        else:              # (its own `finally` would not run where it is cancelled before its first step)
            task.add_done_callback(lambda _t: _release(app, claims))
    if asked:
        await asyncio.wait(asked, timeout=REFRESH_S)
    return late + sum(1 for f in asked if not f.done() or f.result() not in ("read", "gone", "none"))


def ensure_reads(app: AppCtx) -> None:
    """This process's telemetry loop — started with the stewards' rotation (a placement that made a mailbox, and at
    bind; a task scheduled, never awaited, so safe under app.lock): every READ_EVERY_S, `read_once` (telemetry on; when
    its bound endpoints have live records) and `housekeep` (the prune, on its own hourly timer whatever is live). With
    telemetry on it lives with the process (with nothing live a pass is one ledger query); with it off it runs only
    while the ledger still keeps samples or services — so they expire — and ends once none is left. `batch_autoloop`
    off (tests drive `read_once` and `housekeep` themselves): never started. It reads the exchange only: it never
    reaches a block. Cancelled at the server's shutdown (core.Core.close)."""
    from . import stewards

    if not app.batch_autoloop:
        return
    if not on(app):
        try:
            led = ledger_session.ledger_if_any(app)
            # one row of each looked up: nothing to expire, no loop
            if led is None or not (led.has_samples() or led.has_services()):
                return
        except Exception:  # noqa: BLE001 - a ledger that cannot be read here: nothing to prune from it
            return
    loc = stewards.local(app)
    if loc.telemetry is not None and not loc.telemetry.done():
        return

    async def run() -> None:
        while True:
            try:
                if on(app):
                    await read_once(app)
                await housekeep(app)
                if not on(app):
                    led = ledger_session.ledger_if_any(app)
                    if led is None or not (led.has_samples() or led.has_services()):
                        return   # telemetry off, every sample and service gone: nothing left to do
            except Exception:  # noqa: BLE001 - a failed pass is the next one's
                pass
            if stewards.cancel_requested():   # a cancel that a library swallowed: stop, never wait again
                return
            await asyncio.sleep(READ_EVERY_S)

    # (None from a synchronous caller: the next placement or bind starts it)
    loc.telemetry = app.reconciler.start_or_none("telemetry reads", run(), standing=True)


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
    per_task: float | None = None  # a job's rate per task (an array's tasks each bill it), in `unit` an hour
    rate_words: str = ""           # how `rate` is reached (the tasks or nodes it counts)
    nodes: int | None = None       # the nodes the record holds now, by the ledger (None: not known)
    began: float | None = None     # its steward's start (its own clock in `started`, else our read of it)
    ended: float | None = None     # when its steward or its record ended (None: not ended)
    facts: dict[str, Any] = field(default_factory=dict)   # `_record`'s, whole: what the page says of the record
    node: dict[str, Any] | None = None   # a swarm's node it samples: its index, host, worker and state (`_swarm_facts`)
    gpus_expected: bool = False    # its nodes have GPUs by its partition's entry (`job.node_gpus`): none seen: unknown

    @property
    def worst(self) -> int:
        return min((LEVELS.index(f.level) for f in self.flags), default=len(LEVELS))


def _real(v: Any) -> TypeGuard[int | float]:
    """`v` is a number that can be shown: no bool, NaN or infinity (Python's JSON reads both, and the page's cannot
    carry them), nor an int past a float's range."""
    if isinstance(v, bool) or not isinstance(v, int | float):
        return False
    try:
        return math.isfinite(v)
    except OverflowError:
        return False


def finite(v: Any, depth: int = 4) -> Any:
    """A sample's raw values with every number that cannot be shown (`_real`) taken out — a dict's entry dropped, a
    list's made None — and nothing nested deeper than `depth` (a sample nests two)."""
    if isinstance(v, int | float) and not isinstance(v, bool):
        return v if _real(v) else None
    if depth <= 0:
        return None if isinstance(v, dict | list) else v
    if isinstance(v, dict):
        return {str(k): finite(x, depth - 1) for k, x in v.items()
                if isinstance(x, bool) or not isinstance(x, int | float) or _real(x)}
    return [finite(x, depth - 1) for x in v] if isinstance(v, list) else v


def _pct(a: Any, b: Any) -> float | None:
    if not _real(a) or not _real(b) or b <= 0:
        return None
    return max(0.0, min(100.0, 100.0 * float(a) / float(b)))


def point(at: float, t: float | None, b: Mapping[str, Any]) -> Point:
    utils = [float(g["util"]) for g in (b.get("gpus") or []) if isinstance(g, dict) and _real(g.get("util"))]
    return Point(at=at, t=t if _real(t) else None, cpu_pct=_pct(b.get("job_cpu_used"), b.get("job_cpus")),
                 mem_pct=_pct(b.get("job_mem_mb"), b.get("job_mem_limit_mb")),
                 node_cpu_pct=b.get("node_cpu_pct") if _real(b.get("node_cpu_pct")) else None,
                 node_mem_pct=_pct(b.get("mem_used_mb"), b.get("mem_total_mb")),
                 gpu_mean=sum(utils) / len(utils) if utils else None, gpu_max=max(utils) if utils else None,
                 gpus=len(b.get("gpus") or []), raw=dict(b))


def _period(pts: Sequence[Point]) -> float:
    """How often these samples are taken: what the newest says, else TELEMETRY_S."""
    said = pts[-1].raw.get("period_s") if pts else None
    return float(said) if _real(said) and said > 0 else TELEMETRY_S


def sources(pts: Iterable[Point]) -> tuple[str, str]:
    """Whose CPU and whose memory a node's samples speak of, as (cpu, memory): its job's own ("job": the cgroup's, as
    shares of its CPUs and of its memory limit) — or, its cgroup read with no memory limit set (memory.max "max"), its
    job's memory as a share of the node's ("use": never called unread; the review of #397: every minute had been a gap,
    labelled "could not be read") — or the whole node's ("node"), where its cgroup was never read. A cgroup read
    but for its CPU time (`cpu` unknown) is the job's still: no figure of the node's stands in for it."""
    ps = list(pts)
    return ("job" if any(p.cpu_pct is not None or "cpu" in (p.raw.get("unknown") or []) for p in ps) else "node",
            "job" if any(p.mem_pct is not None for p in ps) else
            "use" if any(_real(p.raw.get("job_mem_mb")) for p in ps) else "node")


def used(p: Point, src: tuple[str, str]) -> tuple[float | None, float | None]:
    """A sample's CPU and memory, in percent, by its node's `sources`: None where this one could not read them."""
    return (p.cpu_pct if src[0] == "job" else p.node_cpu_pct,
            p.mem_pct if src[1] == "job" else _pct(p.raw.get("job_mem_mb"), p.raw.get("mem_total_mb"))
            if src[1] == "use" else p.node_mem_pct)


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
      few CPUs feed busy GPUs, or whose GPUs the steward cannot see, is not idle — nor one whose partition's entry
      says its nodes have GPUs where its samples list none: `gpus_expected`, Aurora's Intel GPUs — nor one whose CPU
      was not read, `cpu` unknown);
      (both idle rules speak of now, so they hold only while its newest sample is recent: read within SILENT_PERIODS
      periods of now — stale samples say nothing of now, and silence is said instead);
    - silence (unknown): live, and no sample for SILENT_PERIODS periods by a read of ours that succeeded; or our reads
      of its mailbox not lately successful; or none read yet. Never an end: unknown is all it says."""
    out: list[Flag] = []
    pts = h.points
    last = pts[-1] if pts else None
    if last is not None and _real(kills := last.raw.get("job_oom_kills")) and kills > 0:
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
        return not h.bills_gpu and not h.gpus_expected and "gpu" not in (p.raw.get("unknown") or [])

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


def _hold_words(j: Mapping[str, Any], unit: str, *, ended: bool, billed: Billed | None = None) -> str:
    """What ledger job `j` holds against its envelope (`ledger.job_hold`, the figure `status` reads), in words — or,
    `ended` (the page's phase "ended": the scheduler says it ended), what it BILLED: a finished job holds nothing (the
    Aurora S3 run, 2026-12-20: a COMPLETED job read "holds 2.61 node-hours"). Read by the meter: what it charged by the
    scheduler's accounting (and what it may still bill, if any is left, at the status figures' 4 places); never read —
    or ended by its cancel's own listing before any reading (`governance._end_unlisted`'s "unlisted": nothing charged,
    its worst case held, review round 1 of #412) — up to its worst case; refused, nothing. While it runs, what it has
    billed so far beside it (`billed`, its ONE figure: governance.row_billed — the scheduler's reading, or its clock
    since where that says more), as its envelope's `spent` counts it — nothing of one that neither says (a swarm's job
    not started yet: 0, and no accounting read). (When the meter last read it is the page's `lastRead`, said in the
    reader's own time.)"""
    hold = job_hold(dict(j))
    metered = (j.get("meter_source") or "none") != "none"
    if (billed is not None and not ended and billed.amount is not None
            and (billed.basis == CLOCK or billed.reading is not None)):   # by its clock, or by a reading: never neither
        # while it runs: what it has billed so far beside what it holds — the figure its envelope's `spent` counts
        # (meter.billed: the scheduler's last reading, or its clock since where that says more — the user's D4)
        so_far = (f"; billed {_num(billed.amount)} {unit} so far, by its own clock (the scheduler's accounting lags)"
                  if billed.basis == CLOCK else
                  f"; billed {_num(billed.amount)} {unit} so far, by the scheduler's accounting")
    else:
        so_far = ""
    if ended:
        charged = float(j.get("charged") or 0.0)
        if j.get("state") == "refused":   # never submitted (`ledger.job_hold`: it holds nothing)
            return "billed nothing: it was refused"
        if j.get("state") == "ended" and not j.get("native_id") and charged <= 0 and hold > 0:
            return f"billed up to {_num(hold)} {unit}: its worst case, for it is not known whether it was ever a job"
        if not metered or (charged <= 0 and hold > 0):
            return f"billed up to {_num(hold)} {unit}: its worst case, until the meter reads the scheduler's accounting"
        more = round(hold - charged, 4)
        return f"billed {_num(charged)} {unit}: charged by the scheduler's accounting" + (
            f", and up to {_num(more)} more until it is read again" if more > 0 else "")
    if metered:
        return f"holds {_num(hold)} {unit}: charged and committed by the scheduler's accounting{so_far}"
    return f"holds {_num(hold)} {unit}: its worst case, until the meter reads the scheduler's accounting{so_far}"


def _tasks_now(j: Mapping[str, Any]) -> tuple[int, str]:
    """How many of job `j`'s tasks may bill now — never fewer (an array's rate is per task: sched_jobs.Spec.rate) — and
    the words for it: one job, 1; an array, as many as may run at once — its throttle, else every task — less the tasks
    the meter's count says ENDED (at least 1 while the job runs). Only the ended count is taken from the meter: it only
    grows, so a stale count can only overstate; its RUNNING and PENDING counts are not (the review's round 2: a count
    read 10 minutes before, 1 running and 9 pending, showed 2.0/h where up to 20/h may bill — and the meter counts a
    task it did not list as pending)."""
    from .meter import _ENDED as SCHED_ENDED  # the scheduler states of a task that ended

    tasks = max(1, int(j.get("tasks") or 1))
    if tasks == 1:
        return 1, ""
    try:
        counts = json.loads(j.get("array_counts") or "{}") if (j.get("meter_source") or "none") != "none" else {}
    except (TypeError, ValueError):
        counts = {}
    counts = counts if isinstance(counts, dict) else {}
    ended = sum(int(v) for k, v in counts.items() if k in SCHED_ENDED and isinstance(v, int))
    # `sacct -D` lists a requeued task's earlier run too (NODE_FAIL, PREEMPTED…) while the task itself runs: the rows
    # past `tasks` are such earlier runs, never tasks that ended (round 3: 10 running and one earlier NODE_FAIL read 9)
    ended = max(0, ended - max(0, sum(int(v) for v in counts.values() if isinstance(v, int)) - tasks))
    throttle = j.get("throttle")
    at_once = min(tasks, int(throttle)) if isinstance(throttle, int) and throttle > 0 else tasks
    n = max(0, min(at_once, tasks - ended))
    n = max(n, 1) if j.get("state") == "running" else n
    by = f"{ended} counted ended by the meter" if ended else "none counted ended"
    return n, f"up to {n} of its {tasks} tasks at once ({by}; never fewer)"


NOT_NOW = ("unconfirmed", "unread")   # the page's phases of a job the ledger says runs that it counts in nothing now


def page_seen_at(j: Mapping[str, Any]) -> tuple[float | None, str]:
    """When something last saw ledger job `j` running, for the page, and what: the meter's latest sighting
    (governance._seen_at: "reading") — or, for a job adopted while running, its adoption's OWN scheduler read
    (`sched_jobs._adopt_row` ledgers it state running from that read, after the call's tick, so the row's `created_at`
    is when it was seen running: "adoption"), whichever is later. (None, ""): nothing ever saw it running."""
    from . import governance

    seen, by = governance._seen_at(dict(j)), "reading"
    born = j.get("created_at")
    if (j.get("source") == "adopt" and j.get("state") == "running" and isinstance(born, int | float)
            and (seen is None or float(born) > seen)):
        seen, by = float(born), "adoption"
    return (seen, by) if seen else (None, "")


def page_ran_out_at(j: Mapping[str, Any]) -> float | None:
    """When ledger job `j`, last seen running, can no longer be running BY THE PAGE'S RULE — the page only; or None.
    The meter's bound's arithmetic (governance.ran_out_at, #368): one time limit (the larger of its walltime and the
    scheduler's as last read) plus the scheduler's kill grace after the latest sighting (`page_seen_at`: a reading's,
    or an adoption's own read). Never for a job that is not running by the ledger, an array (its tasks may start after
    the sighting), one whose scheduler state is an end state (as the meter's), one nothing ever saw running — nor an
    adopted job with no time limit of its own: its `walltime_s` is its envelope's horizon (`sched_jobs._adopt_row`,
    `unheld` 0), no limit the scheduler holds it to, which is why governance.ran_out_at skips adopted jobs. Unlike the
    meter's, it covers an adopted job WITH a limit and one that may rerun: the meter never ends those, as a stop must
    still ask for them; the page says only what can be running now, so it shows them ended, not confirmed — "may have
    re-run" — and in no figure of now. (Whether the page and the meter should differ is the maintainer's call.)"""
    from . import governance

    word = (str(j.get("sched_state") or "").split() or [""])[0]
    if (j.get("state") != "running" or int(j.get("tasks") or 1) > 1 or j.get("array_spec")
            or (j.get("source") == "adopt" and not j.get("unheld"))
            or word not in ("RUNNING", "COMPLETING", "", "UNKNOWN")):
        return None
    seen, _by = page_seen_at(j)
    limit = max(float(j.get("walltime_s") or 0.0), float(j.get("limit_s") or 0.0))
    if seen is None or limit <= 0:
        return None
    return seen + limit + governance.RAN_OUT_GRACE_S


def _node_word(n: Mapping[str, Any]) -> str:
    """A swarm node's state, or its slice's, in the page's words (the ledger's `swarm_slice` as `Ledger.swarm_slices`
    reads it, and its `running` count, as its last renewal said): busy (held, a command running), held (assigned,
    nothing running), free (in the job, billed, held by no worker), being given back, starting, not answering (no
    renewal answered lately: never "lost" or "down" on the page), refused (the node program could not start there),
    ended."""
    st = str(n.get("state") or "")
    if st == "assigned":
        return "busy" if int(n.get("running") or 0) > 0 else "held"
    return {"draining": "being given back", "lost": "not answering"}.get(st, st or "unknown")


# what a node cut into slices is said to be, where they are not all alike: the first of these that one of them is
_OF_SLICES = ("busy", "held", "being given back", "free")


def held_as(slices: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The worker and the state of a node by its slices' (`_swarm_facts`): a whole node's own, a cut node's together."""
    if len(slices) == 1:
        return {"worker": slices[0]["worker"] or None, "state": slices[0]["state"]}
    words = {str(s["state"]) for s in slices}
    return {"worker": ", ".join(dict.fromkeys(str(s["worker"]) for s in slices if s["worker"])) or None,
            "state": next((w for w in _OF_SLICES if w in words), next(iter(words), "unknown"))}


def _by(column: str, rows: Iterable[dict[str, Any]]) -> dict[Any, list[dict[str, Any]]]:
    """The rows by what they have in `column`, those of each in the order given."""
    out: dict[Any, list[dict[str, Any]]] = {}
    for r in rows:
        out.setdefault(r[column], []).append(r)
    return out


class _Rows:
    """The ledger's rows of these records ((kind, ref)), read together: one statement a table, however many the records
    are (read one by one, those of a page of 200 nodes took over 200, on the loop every client shares). It answers what
    `_record` asks a `Ledger` of one record, under the same names."""

    def __init__(self, led: Ledger, keys: Iterable[tuple[str, str]]) -> None:
        refs: dict[str, list[str]] = {"job": [], "block": [], "campaign": []}
        for kind, ref in keys:
            refs[kind if kind in refs else "campaign"].append(ref)   # (as `_record` reads any other kind)
        blocks = led.rows_among("block", "endpoint_id || '/' || request", refs["block"])
        campaigns = led.rows_among("campaign", "id", refs["campaign"])
        jobs = led.rows_among("job", "id", [*refs["job"], *(b["row"] for b in blocks),
                                            *(m["job_id"] for m in campaigns)])
        of_swarms = {j["id"]: j["envelope_id"] for j in jobs if j["source"] == "swarm"}
        swarms = {s["envelope_id"]: s for s in led.rows_among("swarm", "envelope_id", of_swarms.values())}
        ids = [s["id"] for s in swarms.values()]
        envelopes = led.rows_among("envelope", "id", [r["envelope_id"] for r in (*jobs, *campaigns)])
        self.job = {j["id"]: j for j in jobs}.get
        self.envelope = {e["id"]: e for e in envelopes}.get
        self.block_record = {f"{b['endpoint_id']}/{b['request']}": b for b in blocks}.get
        self.campaign = {m["id"]: m for m in campaigns}.get
        self.swarm_of_job = {job: swarms[env] for job, env in of_swarms.items() if env in swarms}.get
        self.envelope_held = led.envelopes_held(m["envelope_id"] for m in campaigns).__getitem__
        self._nodes = _by("swarm_id", led.rows_among("swarm_node", "swarm_id", ids, order="job_id, node_idx"))
        up = {(n["job_id"], n["node_idx"]): n["state"] for nodes in self._nodes.values() for n in nodes}
        slices = led.rows_among("swarm_slice", "swarm_id", ids, order="slice_id")
        for s in slices:   # (each shown as `Ledger.swarm_slices` shows it)
            if (at := up.get((s["job_id"], s["node_idx"]))) != "up":
                s["state"] = at
        self._slices = _by("swarm_id", slices)
        self._blocks = _campaign_blocks(led, campaigns)

    def swarm_nodes(self, swarm_id: str) -> list[dict[str, Any]]:
        return self._nodes.get(swarm_id, [])

    def swarm_slices(self, swarm_id: str) -> list[dict[str, Any]]:
        return self._slices.get(swarm_id, [])

    def campaign_blocks(self, campaign_id: str, *, states: Collection[str]) -> list[dict[str, Any]]:
        return [j for j in self._blocks[campaign_id] if j["state"] in states]


def _campaign_blocks(led: Ledger, campaigns: Iterable[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """`Ledger.campaign_blocks` of each of these campaigns whose blocks are node jobs (`untied`), read together."""
    untied = [m for m in campaigns if m.get("untied")]
    rows = _by("campaign_job", led.rows_among("job", "campaign_job", [m["job_id"] for m in untied], order="created_at"))
    return {str(m["id"]): rows.get(m["job_id"], []) for m in untied}


def _swarm_facts(led: Ledger | _Rows, sw: Mapping[str, Any] | None, job: Mapping[str, Any]) -> dict[str, Any] | None:
    """What the page says of swarm `sw`, a job's (`swarm_of_job`): its id, state, queue, the nodes `job` asked, its
    agents (how many may hold nodes at once), and each node of that job (`swarm_node`, by index) — its host, the
    worker holding it (the swarm's assignment: its handle's worker; none while it is free), its state (`_node_word`;
    of a node cut into slices, both by its slices: `held_as`, and each slice's own in `slices`), its `number` in the
    swarm, as its agents are told it (a cut node's: its first slice's), and its counterpart's agent id (whose samples
    are that node's: `view`). None when no swarm has that job."""
    if sw is None:
        return None
    try:
        terms = json.loads(sw.get("terms") or "{}")
    except (TypeError, ValueError):
        terms = {}
    rows = sorted((n for n in led.swarm_nodes(str(sw["id"])) if n["job_id"] == job["id"]), key=lambda n: n["node_idx"])
    slices = _by("node_idx", [{"node_idx": s["node_idx"], "idx": int(s["slice_idx"]), "state": _node_word(s),
                               "number": int(s["slice_id"]), "worker": s["worker"] if s["handle"] else None}
                              for s in led.swarm_slices(str(sw["id"])) if s["job_id"] == job["id"]])
    first = terms.get("nodes_per_job")
    asked = job.get("nodes") or (first if isinstance(first, int) else len(rows))
    return {"id": str(sw["id"]), "state": str(sw.get("state") or ""), "queue": terms.get("queue"),
            "requested": int(asked or 0), "agents": terms.get("agents"), "read_at": sw.get("read_at"),
            "started_at": job.get("started_at"), "closed_at": sw.get("closed_at"),
            "nodes": [{"idx": int(n["node_idx"]), "host": n["host"], **held_as(slices.get(n["node_idx"], [])),
                       "number": next((s["number"] for s in slices.get(n["node_idx"], ())), None),
                       "agent": n["counterpart"], **({"slices": slices[n["node_idx"]]} if n["slices"] > 1 else {})}
                      for n in rows]}


def _record(led: Ledger | _Rows, kind: str, ref: str, now: float) -> dict[str, Any]:
    """What the ledger says of record (`kind`, `ref`): holder, session, facility, partition, live (it bills now, by the
    ledger), ended (the scheduler says it ended), state, billing, and bills_gpu — only on positive evidence: a job's
    requested GPUs or GPU-hour terms (a block's requested GPUs are not in the ledger: none). What it bills never
    understates: a job's hold as its envelope counts it (`ledger.job_hold`: its worst case until the meter reads it),
    a campaign's from its envelope's job rows (as `ledger.ceiling_share` reads them), a block's time held. And its rate
    now (`rate`, the whole record's, an hour, in `unit`; None: not known here) and one node's (`per_node`): a job's
    rate is per task (sched_jobs.Spec.rate), so the record's is that times the tasks billing now (`_tasks_now`) and a
    node's is it over the task's nodes; a block bills each of its nodes (the ledger's node count) a node-hour an hour.
    `led`: the ledger, or, for one of many records, their rows read together (`_Rows`).

    And what the page says of it in plain words: `phase` (running, queued, ended — or `unconfirmed`: a job last read
    running whose walltime has run out since, by `page_ran_out_at`: not live, never in what bills now — or `unread`: a
    job the ledger says runs that no reading has ever read, said so, never "running", in no figure of now either),
    `last_read` (when a reading last saw it, governance._seen_at), `ran_out` (when the bound passed), `may_rerun` and
    `adopted`, `since` / `since_what` (submitted, adopted, up), its ids, and `whole_node` (it holds its nodes alone:
    every GPU the sampler lists there is its own, so it bills GPUs where its node has some — `view`); a job's
    `node_gpus` (its nodes' GPUs by its partition's entry, `job.node_gpus`) and, a swarm's job, `swarm`
    (`_swarm_facts`: its id, queue, nodes, and each node's host, worker and state). `unheard`: of a block or a campaign
    whose nodes are sampled by their own node program (node_job), why one of them has no sample."""
    if kind == "job":
        from . import governance

        j = led.job(ref) or {}
        e = led.envelope(str(j.get("envelope_id"))) if j.get("envelope_id") else None
        unit = str(j.get("unit") or (e or {}).get("unit") or "units")
        per_task = float(j["rate"]) if isinstance(j.get("rate"), int | float) and j["rate"] > 0 else None
        n_tasks, why = _tasks_now(j)
        rate = None if per_task is None else per_task * n_tasks
        bound = page_ran_out_at(j) if j else None
        ran_out = bound if bound is not None and now > bound else None
        # the bound already ended it in the ledger (governance.end_ran_out)
        if j.get("meter_source") == governance.RAN_OUT:
            ran_out = j.get("ended_at") or now
        state = str(j.get("state") or "")
        adopted = j.get("source") == "adopt"
        seen, seen_by = page_seen_at(j) if j else (None, "")
        # the ledger says it runs, yet nothing ever saw it running — no reading, no adoption's read: unknown
        unread = state == "running" and seen is None and ran_out is None
        phase = ("unconfirmed" if ran_out is not None else "unread" if unread
                 else "running" if state == "running" else "ended" if state in JOB_ENDED else "queued")
        sw = led.swarm_of_job(ref) if j.get("source") == "swarm" else None
        # its ONE billed figure, as its envelope's `spent` counts it (governance.row_billed; step 1 of the one
        # spend system)
        bill = governance.row_billed(j, now) if j else None
        return {"unit": unit, "rate": rate, "per_task": per_task,
                "per_node": None if per_task is None else per_task / max(1, int(j.get("nodes") or 1)),
                "rate_words": "" if rate is None else (f"{_num(rate)} {unit} an hour now" + (
                    f": {why}, {_num(per_task)} an hour each" if why else "")),
                "nodes": max(1, int(j.get("nodes") or 1)) * n_tasks,
                "ended_at": j.get("ended_at"),
                "holder": f"job {ref}" + (f" · envelope {j['envelope_id']}" if j.get("envelope_id") else ""),
                "session": j.get("session_id") or j.get("approved_by"), "facility": (e or {}).get("facility"),
                "partition": j.get("partition"),
                "live": state == "running" and ran_out is None and not unread,
                "ended": state in JOB_ENDED,
                "state": " · ".join(str(x) for x in (j.get("state"), j.get("sched_state")) if x),
                "billing": _hold_words(j, unit, ended=phase == "ended", billed=bill) if j else "",
                # what the spend meter holds for it against its envelope's cap (the figure `status` reads)
                "held": job_hold(j) if j else None,
                # what it has billed so far and where that figure comes from (meter.billed): the envelope's own
                "billed": bill.amount if bill is not None else None,
                "billed_basis": bill.basis if bill is not None else None,
                "bills_gpu": bool(j.get("gpus")) or "gpu" in unit.lower(),
                "phase": phase,
                "outcome": state if state in JOB_ENDED else "", "last_read": seen, "seen_by": seen_by,
                # a reading saw it run (its start is on the row only until the accounting reads it ended)
                "ran": any(j.get(k) is not None for k in ("run_started_at", "live_seen_at")),
                "ran_out": ran_out, "may_rerun": adopted or not j.get("no_requeue"), "adopted": adopted,
                # ended because the scheduler lists it no more, not because a known walltime ran out
                "unlisted": j.get("reason") == governance.GONE_REASON,
                "walltime_s": j.get("walltime_s"), "since": j.get("created_at"),
                "since_what": "adopted" if adopted else "submitted",
                "native": j.get("native_id"), "envelope": j.get("envelope_id"), "shell": j.get("session_id"),
                "whole_node": bool(j.get("whole_node")), "tasks": max(1, int(j.get("tasks") or 1)),
                "node_gpus": int(j["node_gpus"]) if isinstance(j.get("node_gpus"), int) else None,
                "node_samplers": bool(j.get("node_samplers")),
                "swarm": _swarm_facts(led, sw, j)}
    if kind == "block":
        k = led.block_record(ref) or {}
        j = (led.job(str(k["row"])) if k.get("row") else None) or {}   # (its job, where that is a node job)
        up, ended, how = k.get("up_at"), k.get("ended_at"), str(k.get("ended_how") or "released")
        if ended is None and j.get("state") in JOB_ENDED:   # the scheduler's word, before a yes or a stop looks at it
            ended, how = j.get("ended_at") or up or k.get("confirmed_at"), str(j["state"])
        state = (f"ended {_when(ended)} ({how})" if ended is not None
                 else f"up since {_when(up)}" if up is not None else "requested, not yet up")
        held = ("" if up is None else f"held {_ago(now - float(up))} so far: the scheduler bills its nodes while it is "
                "held" if ended is None else f"held {_ago(float(ended) - float(up))}")
        n = k.get("nodes") if isinstance(k.get("nodes"), int) and k["nodes"] > 0 else None
        return {"unit": "node-hours", "per_node": 1.0, "per_task": None, "nodes": n,   # it bills its nodes held
                "rate": None if n is None else float(n),
                "rate_words": "" if n is None else f"{n} node-hour{'s' if n > 1 else ''} an hour now: its {n} "
                                                   f"node{'s' if n > 1 else ''} while held",
                "ended_at": ended,
                "holder": f"block {k.get('request') or ref.split('/', 1)[-1]}", "session": k.get("session"),
                "facility": k.get("facility"), "partition": k.get("partition"),
                "live": up is not None and ended is None, "ended": ended is not None, "state": state,
                "billing": held, "bills_gpu": False,
                "phase": "ended" if ended is not None else "running" if up is not None else "queued",
                "outcome": how if ended is not None else "", "last_read": None,
                "ran_out": None, "may_rerun": False, "walltime_s": k.get("walltime_s"),
                "since": up if up is not None else k.get("confirmed_at"), "since_what": "up" if up else "submitted",
                "native": k.get("job"), "envelope": None, "shell": None, "whole_node": False,
                "unheard": NODE_UNHEARD if j else ""}
    m = led.campaign(ref) or {}
    e = led.envelope(str(m.get("envelope_id"))) if m.get("envelope_id") else None
    unit = str((e or {}).get("unit") or "units")
    billing = ""
    up = led.campaign_blocks(ref, states=("running",)) if m.get("untied") else []   # (its blocks that are node jobs)
    if e is not None:
        res = led.job(str(m["job_id"])) if m.get("job_id") else None
        billing = (f"its reservation (job {m['job_id']}) holds {_num(job_hold(res))} {unit}; " if res else "") + (
            f"its envelope holds {_num(led.envelope_held(str(e['id'])))} {unit} (its jobs: charged and committed, or "
            "the worst case until the meter reads them)")
    return {"unit": unit, "per_node": None, "per_task": None, "rate": None, "rate_words": "",
            "nodes": sum(max(1, int(b.get("nodes") or 1)) for b in up) or None, "ended_at": m.get("closed_at"),
            "holder": f"campaign {ref}" + (f" · envelope {m['envelope_id']}" if m.get("envelope_id") else ""),
            "session": m.get("session"), "facility": m.get("facility"), "partition": None,
            "live": m.get("state") not in (None, "closed"), "ended": m.get("state") == "closed",
            "state": str(m.get("state") or ""), "billing": billing, "bills_gpu": "gpu" in unit.lower(),
            "phase": "ended" if m.get("state") == "closed" else "running" if m else "queued", "outcome": "",
            "last_read": None, "ran_out": None, "may_rerun": False, "walltime_s": m.get("walltime_s"),
            "since": m.get("created_at"), "since_what": "submitted", "native": None,
            "envelope": m.get("envelope_id"), "shell": None, "whole_node": False,
            "unheard": "" if not m.get("untied") else NODE_UNHEARD if up else NO_BLOCK_RUNS}


def view(led: Ledger, now: float, *, hours: float = 6.0, only: Collection[tuple[str, str]] | None = None,
         samples: Iterable[dict[str, Any]] | None = None) -> list[Holding]:
    """The node telemetry page's rows: for each record a steward was placed for whose mailbox is open (or closed within
    `hours`), one `Holding` per steward heard of it — the current one (its newest started) and any earlier run with
    samples in the window — or, live with none heard, one saying so. Joined with the ledger (`_record`), its samples of
    the last `hours`, flagged (`flags_of`). Worst flag first, then live records, then by holder. `only`: these records
    ((kind, ref)) and no other. `samples`: these in place of all the window's (`Ledger.newest_samples`: the flags read
    no further back). Reads the ledger only."""
    since = now - hours * 3600.0
    by_agent: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for s in led.samples_since(since) if samples is None else samples:
        by_agent.setdefault((str(s["kind"]), str(s["ref"]), str(s["agent"])), []).append(s)
    heard: dict[tuple[str, str], dict[str, list[dict[str, Any]]]] = {}   # the same, by record
    for (kind, ref, a), got in by_agent.items():
        heard.setdefault((kind, ref), {})[a] = got
    out: list[Holding] = []
    boxes = [b for b in led.steward_boxes_since(since) if only is None or (b["kind"], b["ref"]) in only]
    records = _Rows(led, [(b["kind"], b["ref"]) for b in boxes])
    stewards = _by("ref", led.rows_among("steward", "ref", [b["ref"] for b in boxes],
                                         order="coalesce(started_at, last_heard), rowid"))   # (stewards_of's order)
    for box in boxes:
        kind, ref = str(box["kind"]), str(box["ref"])
        theirs = heard.get((kind, ref), {})
        rows = {str(r["agent"]): r for r in stewards.get(ref, []) if r["kind"] == kind}
        # the current run's steward of each task (an array's tasks each have one; a requeued run's newest started
        # stands for its task): the newest started per scheduler job (`native`, an array task's own id)
        newest: dict[str, str] = {}
        for r in rows.values():   # (by when its `started` was read)
            if r.get("started_at") is not None:
                newest[str(r.get("native") or "")] = str(r["agent"])
        current = set(newest.values())
        rec = _record(records, kind, ref, now)
        if rec.get("phase") == "unread" and current:   # never read by the meter, but its steward said it started:
            rec["phase"], rec["live"] = "running", True  # first-hand, so it runs by the ledger (quiet since: unknown)
        # a job that holds its nodes alone bills every GPU there (#395): its sampler counts them all as its own, so a
        # sample that lists GPUs is the positive evidence that it bills some
        if rec.get("whole_node") and not rec["bills_gpu"]:
            rec["bills_gpu"] = any((s.get("body") or {}).get("gpus") for got in theirs.values() for s in got)
        agents = [*rows, *sorted(a for a in theirs if a not in rows)]
        # a node sampler (#395: a multi-node job's other nodes) is no steward: each of its samples names the steward
        # it stands beside (`lead`), and it is that steward's run's node — current, its task's, ending with it
        lead_of = {a: str(got[-1]["body"]["lead"]) for a, got in theirs.items()
                   if a not in rows and isinstance((got[-1].get("body") or {}).get("lead"), str)}
        open_live = bool(rec["live"]) and box.get("closed_at") is None
        # a steward with samples in the window; and the current one of a live record even with none (unknown)
        shown: list[str | None] = [a for a in agents if a in theirs or (a in current and open_live)]
        if not shown and not open_live:
            continue
        for agent in (shown or [None]):   # (none heard yet: one row saying so)
            lead = lead_of.get(agent) if agent else None
            st = rows.get(agent or "", {})
            run = st or rows.get(lead or "", {})   # whose run it is
            taken = theirs.get(agent, []) if agent else []
            pts = [point(float(s["at"]), s.get("t"), s.get("body") or {}) for s in taken]
            up = run.get("state", "up") == "up"
            h = Holding(kind=kind, ref=ref, agent=agent, holder=str(rec["holder"]), session=rec["session"],
                        facility=rec["facility"], partition=rec["partition"],
                        host=st.get("host") or next((s.get("host") for s in reversed(taken) if s.get("host")), None),
                        native=run.get("native"), live=bool(rec["live"]) and up,
                        current=agent is None or agent in current or lead in current, state=str(rec["state"]),
                        billing=str(rec["billing"]), bills_gpu=bool(rec["bills_gpu"]),
                        steward=(_steward_words(st, agent, current) if lead is None else
                                 _sampler_words(run, lead, current)), read_at=box.get("read_at"), points=pts,
                        unit=str(rec["unit"]), per_node=rec["per_node"], rate=rec["rate"],
                        per_task=rec["per_task"], rate_words=str(rec["rate_words"]), nodes=rec["nodes"],
                        began=st.get("t_started") or st.get("started_at"),
                        ended=min([float(x) for x in (run.get("t_ended") or run.get("ended_at"), rec["ended_at"])
                                   if isinstance(x, int | float)], default=None), facts=rec,
                        gpus_expected=bool(rec.get("node_gpus")), period_s=_period(pts))
            # its steward sampling now is a job that runs, and bills, until the scheduler says it ended (never shown
            # as billing nothing because the ledger has not caught up: a block before its up_at, a job still queued) —
            # and beats the page's guesses: a walltime bound (the meter's, which ended the row, or the page's) and
            # "never read" (the review of #397: a job whose steward sampled a minute ago read "ended, not confirmed")
            if (not h.live and h.current and up and pts and (not rec["ended"] or rec.get("phase") in NOT_NOW)
                    and now - pts[-1].at <= SILENT_PERIODS * h.period_s):
                h.live = True
                if rec.get("phase") in NOT_NOW:   # its end was the bound's guess, never the scheduler's word
                    own = run.get("t_ended") or run.get("ended_at")
                    h.ended = float(own) if isinstance(own, int | float) else None
                h.state += (" · " if h.state else "") + ("its steward is sampling on its node: counted as running and "
                                                         "billing until the scheduler says otherwise")
            h.flags = flags_of(h, now)
            out.append(h)
    out += _swarm_holdings(led, now, since, by_agent, only)
    out += _node_job_holdings(led, now, since, by_agent, only)
    out.sort(key=lambda h: (h.worst, not h.live, h.holder, h.agent or ""))
    return out


def _swarm_holdings(led: Ledger, now: float, since: float,
                    by_agent: Mapping[tuple[str, str, str], list[dict[str, Any]]],
                    only: Collection[tuple[str, str]] | None = None) -> list[Holding]:
    """A swarm's jobs on the page, as a swarm's: one `Holding` per node of each job whose counterpart sampled in the
    window (counterpart.swarm_samples; kept keyed to the job record and the counterpart's agent id, joined to its node
    by `swarm_node.counterpart` — a sample whose agent is no node's confirmed counterpart is never shown), each
    carrying its node's index, host, worker and state (`Holding.node`); or, the swarm open (its job running or still
    queued) with none sampled, one saying so. A closed swarm shows only where its nodes sampled in the window. Its
    billing is its job's (`_record`: the meter's hold, its rate, its phase — queued while the scheduler holds it). Read
    from the ledger only."""
    out: list[Holding] = []
    sampled = {(k, r) for (k, r, _a) in by_agent}
    by_envelope = {sw["envelope_id"]: sw for sw in led.swarms() if sw.get("job_id") not in (None, "", "submitting")}
    jobs = [(by_envelope[j["envelope_id"]], str(j["id"]))
            for j in led.rows_among("job", "envelope_id", by_envelope, order="created_at, rowid")
            if j["source"] == "swarm"]
    jobs = [(sw, jid) for sw, jid in jobs if (only is None or ("job", jid) in only)
            and (sw["state"] in ("open", "closing") or ("job", jid) in sampled)]
    records = _Rows(led, [("job", jid) for _sw, jid in jobs])
    for sw, jid in jobs:
        open_ = sw["state"] in ("open", "closing")
        rec = _record(records, "job", jid, now)
        facts = rec.get("swarm") or {}
        heard = [(n, by_agent[("job", jid, str(n["agent"]))]) for n in facts.get("nodes", [])
                 if n.get("agent") and ("job", jid, str(n["agent"])) in by_agent]
        if not heard and not (open_ and (rec["live"] or rec.get("phase") in ("queued", *NOT_NOW))):
            continue
        began = facts.get("started_at")
        ended = rec.get("ended_at") or sw.get("closed_at")
        for n, samples in (heard or [(None, [])]):
            pts = [point(float(s["at"]), s.get("t"), s.get("body") or {}) for s in samples]
            h = Holding(kind="job", ref=jid, agent=None if n is None else str(n["agent"]), holder=str(rec["holder"]),
                        session=rec["session"], facility=rec["facility"], partition=rec["partition"],
                        host=None if n is None else (n.get("host") or next(
                            (s.get("host") for s in reversed(samples) if s.get("host")), None)),
                        native=rec.get("native"), live=bool(rec["live"]), current=True, state=str(rec["state"]),
                        billing=str(rec["billing"]), bills_gpu=bool(rec["bills_gpu"]) or (
                            bool(rec.get("whole_node")) and any((s.get("body") or {}).get("gpus") for s in samples)),
                        steward="no counterpart sample yet" if n is None else f"its counterpart on node {n['idx']}",
                        read_at=facts.get("read_at"), points=pts, unit=str(rec["unit"]), per_node=rec["per_node"],
                        rate=rec["rate"], per_task=rec["per_task"], rate_words=str(rec["rate_words"]),
                        nodes=rec["nodes"], began=float(began) if isinstance(began, int | float) else None,
                        ended=float(ended) if isinstance(ended, int | float) else None, facts=rec, node=n,
                        gpus_expected=bool(rec.get("node_gpus")), period_s=_period(pts))
            if (not h.live and pts and open_ and (not rec["ended"] or rec.get("phase") in NOT_NOW)
                    and now - pts[-1].at <= SILENT_PERIODS * h.period_s):   # sampling now: it runs (as `view`'s)
                h.live = True
                h.ended = None
                h.state += (" · " if h.state else "") + ("its counterparts are sampling on its nodes: counted as "
                                                         "running and billing until the scheduler says otherwise")
            h.flags = flags_of(h, now)
            out.append(h)
    return out


def node_job_records(led: Ledger, since: float) -> dict[str, tuple[str, str, dict[str, Any]]]:
    """The blocks that are node jobs and were open since `since`, by the name each job carries (node_job.origin_of: what
    its node programs' events are kept under): the kind and the ref of the record that stands for the block — a
    session's own block record, the newest where a later server went on with the block, or its campaign's — and the
    job's row."""
    from . import node_job

    blocks: dict[str, tuple[str, str, dict[str, Any]]] = {}
    opened = led.open_blocks(since=since)   # (oldest first)
    jobs = {j["id"]: j for j in led.rows_among("job", "id", [b["row"] for b in opened])}
    for b in opened:
        if (j := jobs.get(b["row"])) is not None:
            blocks[node_job.origin_of(j)] = ("block", f"{b['endpoint_id']}/{b['request']}", j)
    pools = [m for m in led.campaigns() if m.get("closed_at") is None or float(m["closed_at"]) >= since]
    for campaign_id, rows in _campaign_blocks(led, pools).items():
        blocks |= {node_job.origin_of(j): ("campaign", campaign_id, j) for j in rows}
    return blocks


def _node_job_holdings(led: Ledger, now: float, since: float,
                       by_agent: Mapping[tuple[str, str, str], list[dict[str, Any]]],
                       only: Collection[tuple[str, str]] | None = None) -> list[Holding]:
    """The nodes of the blocks that are node jobs: one `Holding` per node whose node program sampled in the window (its
    samples are kept under the name its job carries: node_job.hear), on the record that stands for the block on the
    page (`node_job_records`). One none of whose nodes sampled has no `Holding`: the page says so of its record
    (`_record`'s `unheard`). Reads the ledger only."""
    blocks = node_job_records(led, since)
    sampled = {name for (kept, name, _a) in by_agent if kept == "job"}
    keys = {(kind, ref) for name, (kind, ref, _j) in blocks.items()
            if name in sampled and (only is None or (kind, ref) in only)}
    rows = _Rows(led, keys)
    records = {key: _record(rows, *key, now) for key in keys}
    out: list[Holding] = []
    for (kept, name, agent), samples in by_agent.items():
        if kept != "job" or name not in blocks:
            continue
        kind, ref, j = blocks[name]
        if (kind, ref) not in records:   # (not asked for)
            continue
        rec = records[kind, ref]
        pts = [point(float(s["at"]), s.get("t"), s.get("body") or {}) for s in samples]
        node = (samples[-1].get("body") or {}).get("node")
        many = int(j.get("nodes") or 1) > 1
        ended = [float(x) for x in (j.get("ended_at"), rec["ended_at"]) if isinstance(x, int | float)]
        h = Holding(kind=kind, ref=ref, agent=agent, holder=str(rec["holder"]), session=rec["session"],
                    facility=rec["facility"], partition=rec["partition"] or j.get("partition"),
                    host=next((s.get("host") for s in reversed(samples) if s.get("host")), None),
                    native=j.get("native_id"), live=bool(rec["live"]) and j["state"] in JOB_LIVE,
                    state=str(rec["state"]), billing=str(rec["billing"]),
                    bills_gpu=bool(rec["bills_gpu"] or j.get("gpus")) or (
                        bool(j.get("whole_node")) and any(p.gpus for p in pts)),
                    steward="its node program" + (f" (node {node})" if many and node is not None else ""),
                    read_at=j.get("box_read_at"), points=pts, unit=str(rec["unit"]), per_node=rec["per_node"],
                    rate=rec["rate"], per_task=rec["per_task"], rate_words=str(rec["rate_words"]), nodes=rec["nodes"],
                    began=j.get("run_started_at") or j.get("lead_started_at"), ended=min(ended, default=None),
                    facts=rec, gpus_expected=bool(j.get("node_gpus")), period_s=_period(pts))
        h.flags = flags_of(h, now)
        out.append(h)
    return out


def _steward_words(st: Mapping[str, Any], agent: str | None, current: set[str]) -> str:
    if agent is None:
        return "no steward heard yet"
    run = "" if agent in current else "an earlier run's steward; "
    if st.get("state") == "exited":
        return f"{run}its steward reported its command exited {st.get('rc')}"
    if st.get("state") == "ending":
        return f"{run}its steward reported it ending ({st.get('reason')})"
    heard = st.get("last_heard")
    return f"{run}its steward last heard {_when(heard)}" if heard else f"{run}its steward has samples only"


def _sampler_words(lead_st: Mapping[str, Any], lead: str, current: set[str]) -> str:
    """A node sampler's words (#395): the node it samples is one of its job's others, beside the steward `lead`."""
    run = "" if lead in current else "an earlier run's; "
    where = f" on {lead_st['host']}" if lead_st.get("host") else ""
    return f"{run}its node sampler, beside its steward{where}"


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
    if not _real(v):
        return NA
    return round(min(max(float(v), 0.0), hi))


def _b64(vals: Iterable[int]) -> str:
    return base64.b64encode(bytes(vals)).decode()


def _minute(t: float | None, start: float, minutes: int) -> int | None:
    """The minute index (0 … minutes-1, the last one now) time `t` falls in; past `now` counts as now; None before."""
    if not _real(t):
        return None
    k = int((float(t) - start) // 60)
    return None if k < 0 else min(k, minutes - 1)


def _short(kind: str, ref: str) -> str:
    return ref.split("/", 1)[-1] if kind == "block" else ref


def _over(h: Holding, start: float) -> bool:
    """Its whole run was over before `start`."""
    return h.ended is not None and float(h.ended) < start


def _node_series(h: Holding, start: float, minutes: int) -> dict[str, Any] | None:
    """One steward's samples as per-minute series over the window (`NA` where it sent nothing — a gap stays a gap):
    the job's CPU and memory (as shares of its CPUs and its limit — or, its cgroup read with no memory limit set, its
    memory as a share of the node's, `memLimit` None; the node's own where its cgroup was never read, said by
    `cpuSrc` / `memSrc`: `sources`), the node's CPU, memory and load per CPU, each GPU's utilisation and memory, where
    the CPU or the GPU part was unknown (`ck`, `gk`), the minutes its cgroup counted an OOM kill, and its newest sample
    as it was sent (`last`: the program's own numbers, `custom`, among it). Every number finite (`_real`, `finite`):
    the page's JSON can carry no other. None when its whole run lies outside the window."""
    T = minutes
    t0 = _minute(h.began, start, T)
    if _over(h, start):
        return None
    t1 = T - 1 if h.ended is None else (_minute(h.ended, start, T) or 0)
    pts = [p for p in h.points if _minute(p.t if p.t is not None else p.at, start, T) is not None]
    if t0 is None:
        t0 = 0 if h.began is not None and float(h.began) < start else None
    first = t0 if t0 is not None else min((_minute(p.t if p.t is not None else p.at, start, T) or 0 for p in pts),
                                          default=0)
    src = sources(pts)
    g = max((p.gpus for p in pts), default=0)
    cpu, mem, ncp, nmm, lp, gu, gx, ck, gk = ([NA] * T for _ in range(9))
    pg, pm = [NA] * (g * T), [NA] * (g * T)
    oom: list[int] = []
    prev_kills: float | None = None
    last: dict[str, Any] = {}
    for p in pts:
        k = _minute(p.t if p.t is not None else p.at, start, T)
        if k is None:
            continue
        r = p.raw
        cpu[k], mem[k] = (_u8(v, 100) for v in used(p, src))
        ncp[k], nmm[k] = _u8(p.node_cpu_pct, 100), _u8(p.node_mem_pct, 100)
        load, ncpu = r.get("load1"), r.get("ncpu")
        if _real(load) and _real(ncpu) and ncpu > 0:
            lp[k] = _u8(100.0 * float(load) / float(ncpu))
        unknown = r.get("unknown") or []
        if "cpu" in unknown:
            ck[k] = 1
        gpus = [x for x in (r.get("gpus") or []) if isinstance(x, dict)]
        # its GPUs unknown: the sample says so, or it lists none where its partition's entry says its nodes have some
        # (a node program that cannot read them: Aurora's Intel GPUs; the server's backstop to the node's own check)
        if "gpu" in unknown or (h.gpus_expected and not gpus):
            gk[k] = 1
        if gpus:
            gu[k], gx[k] = _u8(p.gpu_mean, 100), _u8(p.gpu_max, 100)
            for i, x in enumerate(gpus[:g]):
                pg[i * T + k] = _u8(x.get("util"), 100)
                pm[i * T + k] = _u8(_pct(x.get("mem"), x.get("total")), 100)
        kills = r.get("job_oom_kills")
        if _real(kills):
            if kills > (prev_kills or 0):
                oom.append(k)
            prev_kills = float(kills)
        last = r
    last = finite(last)
    if "custom_slices" in last:   # (the page shows one list of a node's own numbers)
        last["custom"], last["custom_age_s"] = own_numbers(last)
        del last["custom_slices"]

    def num(key: str) -> float | None:
        v = last.get(key)
        return float(v) if _real(v) else None

    mem_total = num("mem_total_mb")
    gtot = max((float(x["total"]) for p in pts for x in (p.raw.get("gpus") or []) if isinstance(x, dict)
                and _real(x.get("total"))), default=None)
    swarm_node = {} if h.node is None else {"idx": h.node.get("idx"), "worker": h.node.get("worker"),
                                            "nodeState": h.node.get("state")}
    return {**swarm_node, "host": h.host or "?", "agent": h.agent or "", "native": h.native, "t0": int(first),
            "t1": int(t1),
            "ncpu": num("job_cpus") or num("ncpu"), "memTotal": mem_total,
            "memLimit": num("job_mem_limit_mb") if src[1] != "node" else mem_total, "gpuTotal": gtot, "g": g,
            "cpuSrc": src[0], "memSrc": "job" if src[1] != "node" else "node",
            "cpu": _b64(cpu), "mem": _b64(mem), "ncp": _b64(ncp), "nmm": _b64(nmm), "lp": _b64(lp), "gu": _b64(gu),
            "gx": _b64(gx), "ck": _b64(ck), "gk": _b64(gk), "pg": _b64(pg), "pm": _b64(pm), "oom": oom,
            "kills": int(prev_kills or 0), "last": last, "current": h.current, "steward": h.steward}


def _swarm_payload(facts: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """A swarm's facts as the page reads them (`_swarm_facts`, less its counterparts' agent ids): its id, state,
    queue, the nodes its job asked, its agents, and each node's index, host, worker and state (`sampled`: whether it
    has a series on the page, set by `timeline`). None for a record that is no swarm's job."""
    if not facts:
        return None
    return {"id": facts.get("id"), "state": facts.get("state"), "queue": facts.get("queue"),
            "requested": facts.get("requested"), "agents": facts.get("agents"),
            "nodes": [{"idx": n.get("idx"), "host": n.get("host"), "worker": n.get("worker"), "state": n.get("state"),
                       "sampled": False} for n in facts.get("nodes") or []]}


def timeline_rules() -> dict[str, float]:
    """The flag rules' thresholds, as the page applies them minute by minute (`flags_of`'s)."""
    return {"gpuIdle": GPU_IDLE_PCT, "cpuIdle": CPU_IDLE_PCT, "idleN": IDLE_N, "memNear": MEM_NEAR * 100,
            "silentN": SILENT_PERIODS, "gap": GAP_PERIODS}


def reports(h: Holding, now: float) -> bool:
    """Its node reports now: live, its own run's, and a sample read within SILENT_PERIODS periods."""
    return (h.live and h.current and h.ended is None and bool(h.points)
            and now - h.points[-1].at <= SILENT_PERIODS * h.period_s)


def by_holder(led: Ledger, now: float, *, hours: float, start: float,
              only: Collection[tuple[str, str]] | None = None,
              samples: Iterable[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """`view`'s rows grouped by what holds them, for the page (`timeline`) and the `node_telemetry` tool
    (hpc_bridge.telemetry_view), which show the same figures: every job, block or campaign a steward witnesses, joined
    with the ledger (its billing words, unit and rate, its live state), its nodes heard since `start` in `holdings`; and
    every other record the ledger says bills now (`Ledger.live_records`: no steward heard, or none at all), with no node
    row, so what bills now counts it by its own rate. A live array's rate is never below its per-task rate times its
    tasks heard sampling now. `only`: these records and no other, each of them kept, whatever its state. `samples`: as
    `view`'s. Reads the ledger only.

    Each holder also says (#395, and the maintainer's first look at a real ledger, 2026-12-17): `heard` — its current
    stewards and node samplers heard (k) — and `notSampled`, the nodes it holds by the ledger that none sampled (N − k:
    a steward runs on the node its job script starts on, and a multi-node job's script starts a node sampler on each of
    the others, `nodeSamplers`; none placed or heard: all N), with `notSampledWhy` — never read as idle, and apart
    from a steward heard that went silent; and `phase`, `lastRead`, `ranOut` (`_record`): a job past
    the walltime bound is `unconfirmed`, not live, in no figure of now — unless its steward still samples (it runs).
    A swarm's job carries `swarm` (`_swarm_payload`: its id, queue, nodes asked, and each node's host, worker, state
    and whether it is sampled), and stays while its job is queued ("queued: N nodes requested", billing nothing)."""
    holders: dict[tuple[str, str], dict[str, Any]] = {}

    def holder(h: Holding) -> dict[str, Any]:
        f = h.facts
        return {"ref": h.ref, "kind": h.kind, "fac": h.facility or "–", "part": h.partition or "–",
                "unit": h.unit, "perNode": h.per_node, "perTask": h.per_task,
                "rate": h.rate, "rateWhy": h.rate_words, "nodesHeld": h.nodes, "billsGpu": h.bills_gpu,
                "live": False, "state": h.state, "billing": h.billing, "holdings": [], "why": "",
                "phase": f.get("phase") or "", "outcome": f.get("outcome") or "", "lastRead": f.get("last_read"),
                "ran": bool(f.get("ran")),
                "ranOut": f.get("ran_out"), "mayRerun": bool(f.get("may_rerun")), "adopted": bool(f.get("adopted")),
                "unlisted": bool(f.get("unlisted")),
                "walltime": f.get("walltime_s"),
                "since": f.get("since"), "sinceWhat": f.get("since_what") or "", "native": f.get("native"),
                "envelope": f.get("envelope"), "shell": f.get("shell"), "tasks": f.get("tasks") or 1,
                "heard": 0, "notSampled": 0, "notSampledWhy": "", "seenBy": f.get("seen_by") or "",
                "held": f.get("held"), "billed": f.get("billed"), "billedBasis": f.get("billed_basis") or "",
                "sampledPastBound": False, "sampledNeverRead": False,
                "nodeSamplers": bool(f.get("node_samplers")), "unheard": f.get("unheard") or "",
                "swarm": _swarm_payload(f.get("swarm"))}

    sampling: dict[tuple[str, str], set[str]] = {}   # each record's tasks heard sampling now (an array's floor)
    # what the ledger says bills now decides whether a record bills, whatever its stewards said (the review's round 2:
    # a block still up whose steward sent `ending`, or a job still running after its steward's `exit` — a requeue,
    # end() or a cancel that did not take — had dropped out of "billed now")
    live_list = [k for k in led.live_records() if only is None or k in only]
    live_now = set(live_list)
    for h in view(led, now, hours=hours, only=only, samples=samples):
        if (h.kind, h.ref) not in holders:   # (once a record: a swarm's has a row for each of its nodes)
            holders[h.kind, h.ref] = holder(h)
        hd = holders[h.kind, h.ref]
        hd["live"] = hd["live"] or h.live
        if h.agent is None:   # live, with no steward heard yet
            hd["why"] = "no steward heard yet"
            continue
        if reports(h, now):
            sampling.setdefault((h.kind, h.ref), set()).add(h.native or h.agent)
        if not _over(h, start):
            hd["holdings"].append(h)
            if h.current:   # one of its current stewards heard (k): its node is sampled
                hd["heard"] += 1
                if h.began is not None and (hd["sinceWhat"] != "started" or h.began < hd["since"]):
                    hd["since"], hd["sinceWhat"] = h.began, "started"
    for key, hd in holders.items():   # its stewards all ended, yet the ledger says it bills: it bills, said so
        if not hd["live"] and key in live_now and hd["phase"] not in NOT_NOW:
            hd["live"] = True
            hd["why"] = hd["why"] or "its steward reported its end; the ledger says it still bills"
    # every record the ledger says bills now, heard or not — no steward at all (a facility whose nodes cannot reach
    # the exchange, one placed with stewards off) included: what bills now counts it by its own rate, never as 0
    # …and every job the meter's own bound ended (governance.end_ran_out: state ended, unconfirmed) that it still holds
    # against its cap until the accounting lists it: the page's "ended, not confirmed", with its hold (round 4)
    from . import governance

    bound_ended = [("job", str(j["id"]))
                   for j in led.rows_among("job", "meter_source", [governance.RAN_OUT], order="created_at")
                   if j.get("state") == "ended" and j.get("source") not in governance.RESERVATIONS
                   and job_hold(j) > 0] if only is None else sorted(only)   # (…or the records asked for)
    unheard = [key for key in dict.fromkeys([*live_list, *bound_ended]) if key not in holders]
    records = _Rows(led, unheard)
    boxes = {(b["kind"], b["ref"]): b for b in led.rows_among("steward_box", "ref", [ref for _k, ref in unheard])}
    for kind, ref in unheard:
        rec = _record(records, kind, ref, now)
        h = Holding(kind=kind, ref=ref, agent=None, holder=str(rec["holder"]), session=rec["session"],
                    facility=rec["facility"], partition=rec["partition"], live=bool(rec["live"]),
                    state=str(rec["state"]), billing=str(rec["billing"]), bills_gpu=bool(rec["bills_gpu"]),
                    unit=str(rec["unit"]), per_node=rec["per_node"], rate=rec["rate"], per_task=rec["per_task"],
                    rate_words=str(rec["rate_words"]), nodes=rec["nodes"], facts=rec)
        hd = holders[(kind, ref)] = holder(h)
        hd["live"] = bool(rec["live"])   # (not live: past its walltime bound, `unconfirmed`)
        hd["why"] = hd["unheard"] or no_steward(boxes.get((kind, ref)))
    out = []
    for hd in holders.values():
        sampled_now = hd["swarm"] is not None or (hd["kind"], hd["ref"]) in sampling
        if hd["live"] and hd["phase"] == "queued" and sampled_now:   # its nodes sample before the meter read its start
            hd["phase"] = "running"
        if hd["swarm"] is not None:   # no steward: its counterparts sample its nodes
            hd["why"] = "no sample from their counterparts yet" if hd["phase"] != "queued" else ""
            got = {h.node["idx"] for h in hd["holdings"] if h.current and h.node is not None}
            for n in hd["swarm"]["nodes"]:   # which of its nodes have a series on the page
                n["sampled"] = n["idx"] in got
        # (a swarm's job still queued stays on the page: "queued: N nodes requested", billing nothing yet)
        queued_swarm = hd["swarm"] is not None and hd["phase"] == "queued"
        if (not hd["holdings"] and not hd["live"] and hd["phase"] not in NOT_NOW and not queued_swarm
                and only is None):
            continue
        if hd["live"] and hd["phase"] in NOT_NOW:   # past the bound, or never read, yet its steward samples: it runs
            hd["sampledPastBound"], hd["sampledNeverRead"] = hd["phase"] == "unconfirmed", hd["phase"] == "unread"
            hd["phase"], hd["ranOut"] = "running", None
        # the nodes it holds that no steward sampled: while it runs, and once it ended (its rows stay as they were)
        if hd["live"] or hd["heard"]:
            held = hd["nodesHeld"] if isinstance(hd["nodesHeld"], int) and hd["nodesHeld"] > 0 else None
            hd["notSampled"] = max(0, held - hd["heard"]) if held is not None else (0 if hd["heard"] else 1)
            if hd["notSampled"]:
                hd["notSampledWhy"] = hd["why"] or hd["unheard"] or (
                    SAMPLERS_SILENT if hd["nodeSamplers"]
                    else "no steward heard from them yet" if int(hd["tasks"]) > 1 or hd["kind"] == "campaign"
                    else "its steward samples only the node its job script runs on")
        heard_now = len(sampling.get((hd["kind"], hd["ref"]), ()))
        if hd["live"] and hd["perTask"] is not None:   # an array's tasks heard sampling bill, whatever was counted
            hd["rate"] = max(float(hd["rate"] or 0.0), float(hd["perTask"]) * heard_now)
        out.append(hd)
    return out


def timeline(led: Ledger, now: float, *, minutes: int = 180) -> dict[str, Any]:
    """The node telemetry page's data (hpc_bridge.dashboard): every holder (`by_holder`), with one per-minute series per
    node (`_node_series`; a swarm's with their `idx`, `worker` and `nodeState`) over the last `minutes`, the last minute
    now. Bounded: `minutes` columns a node (the ledger keeps at most SAMPLES_KEPT samples a steward). Silence is a gap,
    never a value; the page derives the flags minute by minute with telemetry's rules (`flags_of`'s thresholds, passed
    here). A holder whose nodes advertise services has them too (`services`, hpc_bridge.services: the first SHOWN_MAX,
    and `servicesTotal` where there are more). Reads the ledger only."""
    from . import services

    T = max(15, int(minutes))
    # the last column holds the last whole minute and the one now running (a sample in it is clamped there): a minute
    # not over yet is never shown as one with no sample
    now_min = math.floor(now / 60.0) * 60.0 - 60.0
    start = now_min - (T - 1) * 60.0
    out = by_holder(led, now, hours=T / 60.0, start=start)
    said = services.known(led, now)
    seen: dict[str, int] = {}
    for hd in out:
        hd["nodes"] = [nd for nd in (_node_series(h, start, T) for h in hd.pop("holdings")) if nd is not None]
        if up := services.of_record(said, (hd["kind"], hd["ref"])):
            hd["services"] = [s.model_dump() for s in up[:services.SHOWN_MAX]]
            if len(up) > services.SHOWN_MAX:
                hd["servicesTotal"] = len(up)
        sid = _short(hd["kind"], hd["ref"])   # a short id for the page, unique
        seen[sid] = seen.get(sid, 0) + 1
        hd["id"] = sid if seen[sid] == 1 else f"{sid}~{seen[sid]}"
    return {"v": 1, "now": now_min, "at": now, "T": T, "rules": timeline_rules(),
            "facilities": sorted({hd["fac"] for hd in out}), "kinds": sorted({hd["kind"] for hd in out}),
            "holders": out}


# a block whose own node program samples its nodes (node_job): why one has no sample
NODE_UNHEARD = "no sample from its node program yet"
NO_BLOCK_RUNS = "none of its blocks is running"
# a multi-node job whose script starts node samplers (#395), nodes none sampled: none yet, or none could start or run
SAMPLERS_SILENT = ("no sample from their node samplers (none yet, or none can run there: samplers.log beside job.sh "
                   "says why)")
# why a record has no steward (steward_box.why_none), in the page's words; `small_install` and `array` are only in rows
# an older hpc-bridge wrote
_NO_STEWARD = {"unreachable": "its facility's compute nodes cannot reach the exchange",
               "small": "too small to carry one (the footprint rule)",
               "small_install": "too small to install the node program there",
               "no_exchange_consent": "no exchange token here (the optional consent for it was not given)",
               "token_short": "the exchange token would not last its walltime",
               "installing": "the node program was still being installed", "install_failed": "the install failed",
               "mailbox": "its mailbox could not be made", "not_rendered": "its facility's template cannot carry one",
               "exchange_unavailable": "the exchange failed the placements before it, so none was tried for a while",
               "array": "an array job placed before stewards served one"}
# a row written before #399 says `consent` for what is now `no_exchange_consent`: the same words, never the raw key
_NO_STEWARD["consent"] = _NO_STEWARD["no_exchange_consent"]


def no_steward(box: Mapping[str, Any] | None) -> str:
    """Why no steward is heard of a record, by its steward_box row (None: it has none)."""
    if box is None or not (box.get("mailbox") or box.get("why_none")):
        return "no steward was placed for it"
    why = str(box.get("why_none"))
    return "no steward heard yet" if box.get("mailbox") else f"no steward: {_NO_STEWARD.get(why, why)}"
