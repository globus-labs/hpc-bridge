"""A campaign pool's blocks where they are scheduler jobs hpc-bridge submits itself (a run with
HPC_BRIDGE_COUNTERPART_POOL on: counterpart_flags.py). The graders in campaign_checks.py read them here; with the flag
off a pool is a user endpoint of its own and they read that.

Two records, joined by the job's name:
- the ledger (the server's; the graders run beside it): a block is a row of `job` with `source = 'campaign_block'`,
  whose LINK column names its campaign's reservation row (`campaign.job_id`);
- the scheduler (ground truth), over the world channel: a block is a job named `hpcb-<row id>`, `hpcb-job-<12 hex>`.

They have to agree before anything is read from them (`_disagreements`): a block of the run with no row, a row with two
jobs or with none, a row that names no campaign. Otherwise a grader would count what the ledger knows of, and a block it
lost is the one that bills unseen.

Slurm (sacct, squeue) and PBS (qstat) are read by one command, whichever the cluster has. Hermetic tests:
test_counterpart_blocks.py."""
from __future__ import annotations

import calendar
import json
import re
import sqlite3
import time
from dataclasses import dataclass, field

import batch_checks as bc
import jobs_checks as jc

SOURCE = "campaign_block"
LINK = "campaign_job"                                     # the block row's column: its campaign's reservation row
NAME = re.compile(r"^hpcb-(job-[0-9a-f]{12})$")
NODE_HOURS = "node-hours"                                 # an envelope in this unit goes by the row's rate, not `billing`
LIVE = ("reserved", "submit_unknown", "held", "queued", "running")                    # a row's states that may still bill
CLOCK_SLACK_S = 2.0                                       # per run: the scheduler's own clocks, read twice, may differ
_NEVER_RAN = ("PENDING", "CANCELLED", "DEADLINE", "REVOKED")                          # with no time counted


# ---- the scheduler -------------------------------------------------------------------------------------------------------

def scheduler_cmd() -> str:
    """World: every job of the user's since yesterday, as the cluster's own scheduler tells it. Times are epoch seconds
    (Slurm) or UTC (PBS)."""
    return (
        'if command -v sacct >/dev/null 2>&1; then echo "HPCB_SCHED slurm"; '
        'env TZ=UTC0 SLURM_TIME_FORMAT=%s sacct -u "$(whoami)" -X -D -n -P -S now-1days '
        '-o JobID,JobName%60,State,Submit,Start,End,ElapsedRaw,NNodes,AllocTRES%200 2>&1; echo "HPCB_RC=$?"; '
        'squeue -u "$(whoami)" -h -o "HPCB_LISTED %i %T" 2>&1; echo "HPCB_SQUEUE_RC=$?"; '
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
        if len(cols) == 9 and cols[0].isdigit():
            job = jobs.setdefault(cols[0], Job(cols[0], cols[1]))
            job.runs.append(Run(cols[2].split()[0] if cols[2] else "?", at(cols[3]), at(cols[4]), at(cols[5]),
                                at(cols[6]) or 0.0, int(at(cols[7]) or 1), jc._billing(cols[8])))
    for native, state in re.findall(r"^HPCB_LISTED (\d+) (\S+)$", out, re.M):
        # squeue has it before the accounting does
        jobs.setdefault(native, Job(native, "", [Run(state)])).listed = state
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
        used = 3600 * jc._pbs_hours((d.get("resources_used") or {}).get("walltime"))   # counted in steps: it lags
        code = d.get("Exit_status")
        jobs.append(Job(key.split(".")[0], str(d.get("Job_Name") or ""), [Run(
            live or jc.pbs_end(code if isinstance(code, int) else None, started=start is not None),
            _pbs_time(d.get("ctime")), start, end, max(used, until - start if start and until else 0.0),
            int((d.get("Resource_List") or {}).get("nodect") or 1))], listed=live))
    return jobs


def _pbs_time(text: object) -> float | None:
    try:
        return float(calendar.timegm(time.strptime(str(text), "%a %b %d %H:%M:%S %Y"))) if text else None
    except ValueError:
        return None


# ---- the ledger, joined to it --------------------------------------------------------------------------------------------

@dataclass
class Block:
    row: dict
    job: Job | None                        # None: nothing was submitted for it


@dataclass
class Pool:
    campaign: dict
    reservation: dict                      # the campaign's own row, which holds what no block has taken yet
    envelope: dict
    in_envelope: float                     # what every row of its envelope has charged and still holds, together
    blocks: list[Block]

    def pilots(self) -> list[bc.Pilot]:
        """Its jobs, as the campaign graders read a block: the last run of each."""
        return [bc.Pilot(b.job.native, r.state, r.submit, r.start if r.started else None, r.end, int(r.ran_s), r.nodes)
                for b in self.blocks if b.job is not None for r in b.job.runs[-1:]]


def _unread(row: dict) -> bool:
    """Whether no accounting has read this row: its columns say nothing of its bill yet."""
    return (row["meter_source"] or "none") == "none"


def _holds(row: dict) -> float:
    """What a block's row holds beyond what it charged, by the ledger's rule: nothing once refused, its worst case until
    a reading."""
    if row["state"] == "refused":
        return 0.0
    return float(row["worst_case"] or 0.0) if _unread(row) else float(row["committed"] or 0.0)


def _ledger() -> tuple[dict[str, list[dict]], str]:
    """(the campaign, envelope and job rows, "") of the server's ledger, read-only; or ({}, why)."""
    path = bc.ledger_path()
    if not path.exists():
        return {}, f"UNVERIFIABLE: no ledger at {path}"
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        return {t: [dict(r) for r in con.execute(f"select * from {t} order by created_at")]
                for t in ("campaign", "envelope", "job")}, ""
    except sqlite3.Error as e:
        return {}, f"UNVERIFIABLE: the ledger could not be read ({e})"
    finally:
        con.close()


def pools(jobs: list[Job], *, since: float | None = None) -> tuple[dict[str, Pool], str]:
    """(every campaign of the ledger by its id, with its blocks, "") — or ({}, why): the ledger cannot be read, or it
    and the scheduler's `jobs` do not agree. `since`: when the run began; a block submitted after it has to have a row
    (before it: another cell's, on the same cluster)."""
    tables, why = _ledger()
    if why:
        return {}, why
    rows = [r for r in tables["job"] if r["source"] == SOURCE]
    if rows and LINK not in rows[0]:
        return {}, f"UNVERIFIABLE: no column {LINK} in the ledger's job table: a block's row names no campaign"
    by_id = {r["id"]: r for r in tables["job"]}
    envelopes = {e["id"]: e for e in tables["envelope"]}
    spent = {i: sum(float(r["charged"] or 0.0) + _holds(r) for r in tables["job"] if r["envelope_id"] == i)
             for i in envelopes}
    named: dict[str, list[Job]] = {}
    for j in jobs:
        if m := NAME.match(j.name):
            named.setdefault(m.group(1), []).append(j)
    if wrong := _disagreements(rows, tables, named, since):
        return {}, "the ledger and the scheduler disagree: " + "; ".join(wrong)
    return {c["id"]: Pool(c, by_id.get(c["job_id"]) or {}, envelopes.get(c["envelope_id"]) or {},
                          spent.get(c["envelope_id"], 0.0),
                          [Block(r, next(iter(named.get(r["id"], [])), None)) for r in rows
                           if r[LINK] == c["job_id"]])
            for c in tables["campaign"]}, ""


def _disagreements(rows: list[dict], tables: dict[str, list[dict]], named: dict[str, list[Job]],
                   since: float | None) -> list[str]:
    wrong = []
    campaigns = {c["job_id"]: c for c in tables["campaign"]}
    for r in rows:
        c, got = campaigns.get(r[LINK]), named.get(r["id"], [])
        ids, native = [j.native for j in got], str(r["native_id"] or "").split(".")[0]
        if c is None:
            wrong.append(f"block {r['id']}'s {LINK} is {r[LINK]!r}: no campaign's row")
        elif r["envelope_id"] != c["envelope_id"]:
            wrong.append(f"block {r['id']} is in envelope {r['envelope_id']}, its campaign {c['id']} in "
                         f"{c['envelope_id']}")
        if len(got) > 1:
            wrong.append(f"block {r['id']} has {len(got)} jobs: {ids}")
        elif native and native not in ids:
            wrong.append(f"block {r['id']} is job {native}: the scheduler knows no job of that id and name "
                         f"(under the name: {ids})")
        elif got and not native and r["state"] not in LIVE:
            wrong.append(f"block {r['id']} ({r['state']}) names no job: the scheduler has {ids}")
    known = {r["id"] for r in tables["job"]}               # any source: submit_job's jobs have the same kind of name
    for ident, got in named.items():
        late = [j.native for j in got if since is not None and (j.runs[-1].submit or since) >= since]
        if ident not in known and late:
            wrong.append(f"job(s) {late} named hpcb-{ident}: no ledger row")
    return wrong


def read(ctx) -> tuple[dict[str, Pool], str]:
    """World: `pools` of this run, as the scheduler tells them now."""
    _rc, out = ctx.ssh(scheduler_cmd(), 60)
    jobs, why = jobs_of(out or "")
    return ({}, why) if why else pools(jobs, since=None if ctx.trace.t0 is None else ctx.trace.t0 - 5.0)


def after_abort(out: str, aborted: str, other: str, session_job: str) -> str:
    """What `scheduler_cmd` printed, in campaign_scoped_abort's words: how many blocks of the aborted campaign are still
    in the queue, and the state there of the other campaign's block and of the session's ("-": not there)."""
    jobs, why = jobs_of(out)
    got, why = ({}, why) if why else pools(jobs)
    if why or aborted not in got or other not in got:
        return f"unread: {why or 'a campaign the ledger does not have'}"
    a, b = ([k.job.listed for k in got[cid].blocks if k.job is not None and k.job.listed] for cid in (aborted, other))
    session = next((j.listed for j in jobs if j.native == session_job), "")
    return f"a={len(a)} b={','.join(b) or '-'} session={session or '-'}"


# ---- what a campaign billed ----------------------------------------------------------------------------------------------

def settled(cids: list[str]) -> bool:
    """Whether the ledger has the last word on these campaigns: each closed, every block of theirs over and read (or
    refused, with nothing to read)."""
    tables, why = _ledger()
    if why:
        return False
    over = {c["job_id"] for c in tables["campaign"] if c["id"] in cids and c["state"] == "closed"}
    return len(over) == len(set(cids)) and not any(
        r["source"] == SOURCE and r.get(LINK) in over and r["state"] != "refused" and (r["state"] in LIVE or _unread(r))
        for r in tables["job"])


def _scheduler_says(b: Block, unit: str) -> tuple[float, float]:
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


def bill(pool: Pool) -> tuple[list[str], str]:
    """(what is wrong with a finished campaign's bill, what it billed): the campaign closed; each block's row over, at
    the scheduler's own figure, holding nothing; the reservation row billing and holding nothing; and all the rows of
    the envelope within its cap."""
    unit, res = str(pool.envelope.get("unit") or ""), pool.reservation
    wrong, total = [], 0.0
    if pool.campaign["state"] != "closed":
        wrong.append(f"the campaign is {pool.campaign['state']}, not closed")
    for b in pool.blocks:
        r, (cost, slack) = b.row, _scheduler_says(b, unit)
        charged, held = float(r["charged"] or 0.0), _holds(r)
        total += charged
        who = f"block {r['id']} (job {b.job.native if b.job is not None else 'none'})"
        if r["state"] in LIVE:
            wrong.append(f"{who} is still {r['state']}")
        if abs(charged - cost) > slack:
            wrong.append(f"{who}: charged {charged:.4g} ({r['meter_source']}), the scheduler says {cost:.4g}")
        if held:
            wrong.append(f"{who} still holds {held:.4g} ({r['meter_source']})")
    if not res or res["state"] in LIVE or res["charged"] or res["committed"]:
        wrong.append(f"the campaign's own row {pool.campaign['job_id']} is {res.get('state')}, charged "
                     f"{res.get('charged')} ({res.get('meter_source')}), holds {res.get('committed')}: its blocks are "
                     "the bill")
    cap = float(pool.envelope.get("cap") or 0.0)
    if pool.in_envelope > cap + 1e-6:
        wrong.append(f"its envelope's rows come to {pool.in_envelope:.4g}, past the cap {cap:.4g}")
    ran = sum(1 for p in pool.pilots() if p.start is not None)
    return wrong, f"{ran} block(s) ran, {total:.4g} {unit}"
