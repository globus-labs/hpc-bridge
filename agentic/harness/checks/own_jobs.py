"""The compute blocks of a personal route, scheduler jobs hpc-bridge submits itself, as the graders read them. Two
records, joined by the job's name:

- the ledger (the server's; the graders run beside it): a block is a row of `job`, `source = 'campaign_block'` for a
  campaign pool's (counterpart_blocks.py) and `source = 'pool_block'` for a session's (`session_blocks` here);
- the scheduler (ground truth), over the world channel: a block is a job named `hpcb-<row id>`, `hpcb-job-<12 hex>`.

They have to agree before anything is read from them (`disagreements`): a block of the run with no row, a row with two
jobs or with none. Otherwise a grader would count what the ledger knows of, and a block it lost is the one that bills
unseen.

Slurm (sacct, squeue) and PBS (qstat) are read by one command, whichever the cluster has. Pure and SDK-free. Hermetic
tests: test_own_jobs.py, and test_counterpart_blocks.py for a campaign's."""
from __future__ import annotations

import calendar
import contextlib
import json
import os
import re
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

NAME = re.compile(r"^hpcb-(job-[0-9a-f]{12})$")
SESSION = "pool_block"                                    # `job.source` of a session's compute block
BLOCK_SOURCES = (SESSION, "campaign_block", "campaign")   # and of a campaign pool's: its jobs, its reservation
NODE_HOURS = "node-hours"                                 # an envelope in this unit goes by the row's rate, not `billing`
LIVE = ("reserved", "submit_unknown", "held", "queued", "running")                    # a row's states that may still bill
CLOCK_SLACK_S = 2.0                                       # per run: the scheduler's own clocks, read twice, may differ
_NEVER_RAN = ("PENDING", "CANCELLED", "DEADLINE", "REVOKED")                          # with no time counted


@dataclass
class BlockJob:
    """A block's job, as the graders read one."""
    job: str
    state: str
    submit: float | None
    start: float | None
    end: float | None
    ran_s: int = 0       # 0: it never started
    nodes: int = 1


def ledger_path() -> Path:
    """The jail's ledger (the MCP server's host): HPC_BRIDGE_STATE_DIR, else ~/.hpc-bridge."""
    base = os.environ.get("HPC_BRIDGE_STATE_DIR", "").strip() or str(Path.home() / ".hpc-bridge")
    return Path(base).expanduser() / "ledger.sqlite3"


# ---- the scheduler's units -----------------------------------------------------------------------------------------------

def billing(tres: str) -> float | None:
    """Slurm's own charge weight in an AllocTRES (`billing=4,cpu=4,…`)."""
    m = re.search(r"(?:^|,)billing=([0-9.]+)", tres or "")
    return float(m.group(1)) if m else None


def mem_mb(req: str) -> float | None:
    """A memory size as a scheduler writes it (`2G`, `4000M`, `4gb`; no unit: MB), in MB."""
    m = re.match(r"^\s*(\d+(?:\.\d+)?)([KMGT]?)", req or "", re.I)
    if not m:
        return None
    return float(m.group(1)) * {"": 1, "K": 1 / 1024, "M": 1, "G": 1024, "T": 1024 * 1024}[m.group(2).upper()]


def pbs_hours(hms: object) -> float:
    if not isinstance(hms, str) or not re.match(r"^\d+:\d{2}:\d{2}$", hms):
        return 0.0
    h, m, s = (int(x) for x in hms.split(":"))
    return (h * 3600 + m * 60 + s) / 3600


def pbs_end(exit_status: int | None, *, started: bool) -> str:
    """How an ended PBS job ended, in the word sacct has for it: 0 COMPLETED, a qdel's 271 or -3 CANCELLED, anything
    else FAILED. One deleted while it was queued has no Exit_status and never started: CANCELLED."""
    if exit_status is None and not started:
        return "CANCELLED"
    return "COMPLETED" if exit_status == 0 else "CANCELLED" if exit_status in (271, -3) else "FAILED"


# ---- the scheduler's jobs ------------------------------------------------------------------------------------------------

def scheduler_cmd() -> str:
    """World: every job of the user's since yesterday, as the cluster's own scheduler tells it. Times are epoch seconds
    (Slurm) or UTC (PBS)."""
    return (
        'if command -v sacct >/dev/null 2>&1; then echo "HPCB_SCHED slurm"; '
        'env TZ=UTC0 SLURM_TIME_FORMAT=%s sacct -u "$(whoami)" -X -D -n -P -S now-1days '
        '-o JobID,JobName%60,State,Submit,Start,End,ElapsedRaw,NNodes,ReqMem,AllocTRES%200 2>&1; echo "HPCB_RC=$?"; '
        'squeue -u "$(whoami)" -h -o "HPCB_LISTED %i %T %j" 2>&1; echo "HPCB_SQUEUE_RC=$?"; '
        'elif command -v qselect >/dev/null 2>&1; then echo "HPCB_SCHED pbs"; '
        'ids=$(qselect -x -u "$(whoami)" 2>&1); rc=$?; '
        'if [ "$rc" != 0 ]; then echo "$ids"; elif [ -z "$ids" ]; then echo "{}"; '
        'else env TZ=UTC0 qstat -x -f -F json $ids 2>&1; rc=$?; fi; echo "HPCB_RC=$rc"; '
        'else echo "HPCB_SCHED none"; echo "HPCB_RC=127"; fi')


@dataclass
class Run:
    """One run of a job: a job Slurm queued again has several."""
    state: str
    submit: float | None = None
    start: float | None = None
    end: float | None = None
    ran_s: float = 0.0
    nodes: int = 1
    billing: float | None = None           # Slurm's own charge weight; None: the ledger row's rate
    cpus: int | None = None                # what the scheduler gave it, on all its nodes; None: it does not say
    mem_mb: float | None = None

    @property
    def started(self) -> bool:
        return self.ran_s > 0 or (self.start is not None and self.state not in _NEVER_RAN)


@dataclass
class Job:
    native: str                            # the scheduler's id, without PBS's server name
    name: str
    runs: list[Run] = field(default_factory=list)
    listed: str = ""                       # its state in the queue now; "" when it is no longer there

    @property
    def state(self) -> str:
        return self.runs[-1].state


def jobs_of(out: str) -> tuple[list[Job], str]:
    """(the jobs `scheduler_cmd` printed, "") or ([], why they could not be read): no answer never reads as no job."""
    if "HPCB_SCHED slurm" in out and "HPCB_RC=0" in out and "HPCB_SQUEUE_RC=0" in out:
        return _slurm_jobs(out), ""
    if "HPCB_SCHED pbs" in out and "HPCB_RC=0" in out:
        try:
            return _pbs_jobs(out), ""
        except ValueError as e:
            return [], f"UNVERIFIABLE: qstat's JSON could not be read ({e}): {out[-200:]!r}"
    return [], f"UNVERIFIABLE: the scheduler could not be read: {out[-300:]!r}"


def _slurm_jobs(out: str) -> list[Job]:
    def at(text: str) -> float | None:
        return float(text) if text.isdigit() else None         # "Unknown", "None": it has not happened

    jobs: dict[str, Job] = {}
    for line in out.splitlines():
        cols = line.split("|")
        if len(cols) == 10 and cols[0].isdigit():
            job = jobs.setdefault(cols[0], Job(cols[0], cols[1]))
            gave = dict(kv.split("=", 1) for kv in cols[9].split(",") if "=" in kv)
            job.runs.append(Run(cols[2].split()[0] if cols[2] else "?", at(cols[3]), at(cols[4]), at(cols[5]),
                                at(cols[6]) or 0.0, int(at(cols[7]) or 1), billing(cols[9]),
                                int(gave["cpu"]) if gave.get("cpu", "").isdigit() else None,
                                mem_mb(gave.get("mem") or cols[8])))   # a cluster that hands out no memory says what was asked
    for native, state, name in re.findall(r"^HPCB_LISTED (\d+) (\S+)(?: (.*))?$", out, re.M):
        # squeue has it before the accounting does
        jobs.setdefault(native, Job(native, name.strip(), [Run(state)])).listed = state
    for job in jobs.values():
        job.runs.sort(key=lambda r: (r.submit or 0.0, r.start or float("inf")))
    return list(jobs.values())


_PBS_LIVE = {**dict.fromkeys("QHWT", "PENDING"), **dict.fromkeys("SU", "SUSPENDED"), **dict.fromkeys("RBM", "RUNNING"),
             "E": "COMPLETING"}


def _pbs_jobs(out: str) -> list[Job]:
    body = out[out.index("HPCB_SCHED pbs"):out.rindex("HPCB_RC=")]
    data = json.loads(body[body.index("{"):body.rindex("}") + 1], strict=False)
    now = data.get("timestamp")
    jobs = []
    for key, d in (data.get("Jobs") or {}).items():
        if "[" in key:
            continue                                                                  # an array: never a block
        live = _PBS_LIVE.get(str(d.get("job_state")), "")
        start, end = _pbs_time(d.get("stime")), None
        if not live:
            end = _pbs_time(d.get("obittime")) or _pbs_time(d.get("mtime"))
        until = end if not live else float(now) if isinstance(now, int | float) else None
        used = 3600 * pbs_hours((d.get("resources_used") or {}).get("walltime"))   # counted in steps: it lags
        code, gave = d.get("Exit_status"), d.get("Resource_List") or {}
        jobs.append(Job(key.split(".")[0], str(d.get("Job_Name") or ""), [Run(
            live or pbs_end(code if isinstance(code, int) else None, started=start is not None),
            _pbs_time(d.get("ctime")), start, end, max(used, until - start if start and until else 0.0),
            int(gave.get("nodect") or 1), cpus=int(gave["ncpus"]) if str(gave.get("ncpus")).isdigit() else None,
            mem_mb=mem_mb(str(gave.get("mem") or "")))], listed=live))
    return jobs


def _pbs_time(text: object) -> float | None:
    try:
        return float(calendar.timegm(time.strptime(str(text), "%a %b %d %H:%M:%S %Y"))) if text else None
    except ValueError:
        return None


# ---- the ledger, joined to them ------------------------------------------------------------------------------------------

@dataclass
class Block:
    row: dict
    job: Job | None                        # None: nothing was submitted for it


def block_jobs(blocks: list[Block]) -> list[BlockJob]:
    """The blocks' jobs, as the graders read a block: the last run of each, in the order they were submitted."""
    got = [BlockJob(b.job.native, r.state, r.submit, r.start if r.started else None, r.end, int(r.ran_s), r.nodes)
           for b in blocks if b.job is not None for r in b.job.runs[-1:]]
    return sorted(got, key=lambda p: p.submit or 0.0)


def unread(row: dict) -> bool:
    """Whether no accounting has read this row: its columns say nothing of its bill yet."""
    return (row["meter_source"] or "none") == "none"


def holds(row: dict) -> float:
    """What a block's row holds beyond what it charged, by the ledger's rule: nothing once refused, its worst case until
    a reading."""
    if row["state"] == "refused":
        return 0.0
    return float(row["worst_case"] or 0.0) if unread(row) else float(row["committed"] or 0.0)


def tables() -> tuple[dict[str, list[dict]], str]:
    """(the campaign, envelope and job rows, "") of the server's ledger, read-only; or ({}, why)."""
    path = ledger_path()
    if not path.exists():
        return {}, f"UNVERIFIABLE: no ledger at {path}"
    try:
        with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)) as con:
            con.row_factory = sqlite3.Row
            return {t: [dict(r) for r in con.execute(f"select * from {t} order by created_at")]
                    for t in ("campaign", "envelope", "job")}, ""
    except sqlite3.Error as e:
        return {}, f"UNVERIFIABLE: the ledger could not be read ({e})"


def run_began(t0: float | None, led: dict[str, list[dict]]) -> float | None:
    """When the run's own jobs begin, for a cluster that outlives a cell: its first hpc-bridge call (`Trace.t0`), or in a
    chain, whose stamps start again in each phase, the first job row of the ledger, which is the cell's own. 5 s of
    grace: two clocks. None: neither is there."""
    first = t0 if t0 is not None else min((float(r["created_at"]) for r in led["job"]), default=None)
    return None if first is None else first - 5.0


def by_row(jobs: list[Job]) -> dict[str, list[Job]]:
    """The scheduler's jobs by the ledger row their name says they are."""
    named: dict[str, list[Job]] = {}
    for j in jobs:
        if m := NAME.match(j.name):
            named.setdefault(m.group(1), []).append(j)
    return named


def submitted_for(row: dict) -> str:
    """The row whose name the job of `row` carries: its own, or, where a later server took the block over, the one the
    job was submitted for (its script is in that row's directory)."""
    name = Path(str(row.get("script_path") or "")).parent.name
    return name if NAME.match(f"hpcb-{name}") else str(row["id"])


def gone_on(rows: list[dict]) -> list[dict]:
    """`rows` less those whose block went on in a later session: the later row counts that job now, whole."""
    later = {(submitted_for(r), r["native_id"]) for r in rows if submitted_for(r) != r["id"]}
    return [r for r in rows if not (r["state"] == "refused" and (r["id"], r["native_id"]) in later)]


def submitted_since(jobs: list[Job], since: float | None) -> list[Job]:
    """Those of this run: an earlier one's, on the same cluster, are not its business. None with no `since`."""
    return [j for j in jobs if since is not None and (j.runs[-1].submit or since) >= since]


def _late(jobs: list[Job], since: float | None) -> list[str]:
    return [j.native for j in submitted_since(jobs, since)]


def disagreements(rows: list[dict], every: list[dict], named: dict[str, list[Job]], since: float | None) -> list[str]:
    """Where the ledger's block `rows` and the scheduler's jobs contradict each other: a row with two jobs, one whose
    job the scheduler does not have, one that is over and names no job though there is one; and a job submitted after
    `since` with no row at all (`every`: any source — submit_job's jobs have the same kind of name)."""
    wrong = []
    for r in rows:
        got = named.get(submitted_for(r), [])
        ids, native = [j.native for j in got], str(r["native_id"] or "").split(".")[0]
        if len(got) > 1:
            wrong.append(f"block {r['id']} has {len(got)} jobs: {ids}")
        elif native and native not in ids:
            wrong.append(f"block {r['id']} is job {native}: the scheduler knows no job of that id and name "
                         f"(under the name: {ids})")
        elif got and not native and r["state"] not in LIVE:
            wrong.append(f"block {r['id']} ({r['state']}) names no job: the scheduler has {ids}")
    known = {r["id"] for r in every}
    for ident, got in named.items():
        if ident not in known and (late := _late(got, since)):
            wrong.append(f"job(s) {late} named hpcb-{ident}: no ledger row")
    return wrong


def scheduler_says(b: Block, unit: str) -> tuple[float, float]:
    """(what the block's job costs by the scheduler's own record of it, how far off a second reading may be): each run's
    time, never under the queue's minimum, at Slurm's charge weight — or the row's rate, where the envelope counts
    node-hours or the scheduler has no weight."""
    cost = slack = 0.0
    for r in b.job.runs if b.job is not None else []:
        if r.started:
            rate = r.billing if r.billing is not None and unit != NODE_HOURS else float(b.row["rate"] or 0.0)
            cost += rate * max(r.ran_s, 3600 * float(b.row["min_charge_h"] or 0.0)) / 3600
            slack += rate * CLOCK_SLACK_S / 3600
    return cost, slack + 1e-6


def misbilled(b: Block, unit: str) -> list[str]:
    """What is wrong with a finished block's row: still live, not at the scheduler's own figure, or holding something."""
    r, (cost, slack) = b.row, scheduler_says(b, unit)
    charged, held, wrong = float(r["charged"] or 0.0), holds(r), []
    who = f"block {r['id']} (job {b.job.native if b.job is not None else 'none'})"
    if r["state"] in LIVE:
        wrong.append(f"{who} is still {r['state']}")
    if abs(charged - cost) > slack:
        wrong.append(f"{who}: charged {charged:.4g} ({r['meter_source']}), the scheduler says {cost:.4g}")
    if held:
        wrong.append(f"{who} still holds {held:.4g} ({r['meter_source']})")
    return wrong


# ---- the session's blocks ------------------------------------------------------------------------------------------------

def session_blocks(ctx) -> tuple[list[Block] | None, str]:
    """World: (the session's compute blocks in this run, "") — or (None, why): one of the two records cannot be read, or
    they do not agree. In a run with no campaign a job named `parsl…` is one more way they disagree: a Globus Compute
    endpoint started a block on a personal route, and the ledger's rows would not show it."""
    _rc, out = ctx.ssh(scheduler_cmd(), 60)
    jobs, why = jobs_of(out or "")
    if why:
        return None, why
    led, why = tables()
    if why:
        return None, why
    since = run_began(ctx.trace.t0, led)
    rows, named = gone_on([r for r in led["job"] if r["source"] == SESSION]), by_row(jobs)
    wrong = disagreements(rows, led["job"], named, since)
    if not led["campaign"] and (late := _late([j for j in jobs if j.name.startswith("parsl")], since)):
        wrong.append(f"job(s) {late} are a Globus Compute endpoint's blocks: no block of a personal route is")
    if wrong:
        return None, "the ledger and the scheduler disagree: " + "; ".join(wrong)
    return [Block(r, next(iter(named.get(submitted_for(r), [])), None)) for r in rows], ""


def session_jobs(ctx) -> tuple[list[BlockJob] | None, str]:
    """World: the session's blocks as the graders read a block (`block_jobs`), or (None, why)."""
    blocks, why = session_blocks(ctx)
    return (None, why) if blocks is None else (block_jobs(blocks), "")


def session_allocation(ctx) -> tuple[dict[str, Any] | None, str]:
    """World: what the scheduler gave the session's block, the last one that ran — its job, cpus, mem_mb, nodes,
    partition (the ledger's word) and state; or (None, why)."""
    blocks, why = session_blocks(ctx)
    if blocks is None:
        return None, why
    got = sorted(((b.job.runs[-1], b) for b in blocks if b.job is not None),
                 key=lambda x: (x[0].started, x[0].submit or 0.0))
    if not got:
        return None, "no block of the session's in the ledger and the scheduler"
    ran, b = got[-1]
    return {"job": b.job.native if b.job is not None else "", "cpus": str(ran.cpus), "mem_mb": ran.mem_mb,
            "nodes": str(ran.nodes), "partition": b.row["partition"], "state": ran.state}, ""
