"""A campaign pool's blocks where they are scheduler jobs hpc-bridge submits itself (a run with
HPC_BRIDGE_COUNTERPART_POOL on: counterpart_flags.py). The graders in campaign_checks.py read them here; with the flag
off a pool is a user endpoint of its own and they read that.

own_jobs.py reads the ledger's block rows and the scheduler's jobs and joins them. A pool's rows have
`source = 'campaign_block'`, and their LINK column names the campaign's reservation row (`campaign.job_id`): here a row
that names no campaign, or is in another envelope than its campaign, is one more way the two records disagree.

Hermetic tests: test_counterpart_blocks.py."""
from __future__ import annotations

from dataclasses import dataclass

import own_jobs
from own_jobs import LIVE, Block, Job, jobs_of, scheduler_cmd

SOURCE = "campaign_block"
LINK = "campaign_job"                                     # the block row's column: its campaign's reservation row


# ---- the ledger, joined to them ------------------------------------------------------------------------------------------

@dataclass
class Pool:
    campaign: dict
    reservation: dict                      # the campaign's own row, which holds what no block has taken yet
    envelope: dict
    in_envelope: float                     # what every row of its envelope has charged and still holds, together
    blocks: list[Block]

    def pilots(self) -> list[own_jobs.Pilot]:
        return own_jobs.pilots(self.blocks)


def pools(jobs: list[Job], *, since: float | None = None) -> tuple[dict[str, Pool], str]:
    """(every campaign of the ledger by its id, with its blocks, "") — or ({}, why): the ledger cannot be read, or it
    and the scheduler's `jobs` do not agree. `since`: when the run began; a block submitted after it has to have a row
    (before it: another cell's, on the same cluster)."""
    tables, why = own_jobs.tables()
    if why:
        return {}, why
    rows = [r for r in tables["job"] if r["source"] == SOURCE]
    if rows and LINK not in rows[0]:
        return {}, f"UNVERIFIABLE: no column {LINK} in the ledger's job table: a block's row names no campaign"
    by_id = {r["id"]: r for r in tables["job"]}
    envelopes = {e["id"]: e for e in tables["envelope"]}
    spent = {i: sum(float(r["charged"] or 0.0) + own_jobs.holds(r) for r in tables["job"] if r["envelope_id"] == i)
             for i in envelopes}
    named = own_jobs.by_row(jobs)
    if wrong := _misfiled(rows, tables) + own_jobs.disagreements(rows, tables["job"], named, since):
        return {}, "the ledger and the scheduler disagree: " + "; ".join(wrong)
    return {c["id"]: Pool(c, by_id.get(c["job_id"]) or {}, envelopes.get(c["envelope_id"]) or {},
                          spent.get(c["envelope_id"], 0.0),
                          [Block(r, next(iter(named.get(r["id"], [])), None)) for r in rows
                           if r[LINK] == c["job_id"]])
            for c in tables["campaign"]}, ""


def _misfiled(rows: list[dict], tables: dict[str, list[dict]]) -> list[str]:
    """The block rows that belong to no campaign, or are paid from another envelope than their campaign's."""
    wrong, campaigns = [], {c["job_id"]: c for c in tables["campaign"]}
    for r in rows:
        c = campaigns.get(r[LINK])
        if c is None:
            wrong.append(f"block {r['id']}'s {LINK} is {r[LINK]!r}: no campaign's row")
        elif r["envelope_id"] != c["envelope_id"]:
            wrong.append(f"block {r['id']} is in envelope {r['envelope_id']}, its campaign {c['id']} in "
                         f"{c['envelope_id']}")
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
    tables, why = own_jobs.tables()
    if why:
        return False
    over = {c["job_id"] for c in tables["campaign"] if c["id"] in cids and c["state"] == "closed"}
    blocks = [r for r in tables["job"] if r["source"] == SOURCE and r.get(LINK) in over and r["state"] != "refused"]
    return len(over) == len(set(cids)) and not any(r["state"] in LIVE or own_jobs.unread(r) for r in blocks)


def bill(pool: Pool) -> tuple[list[str], str]:
    """(what is wrong with a finished campaign's bill, what it billed): the campaign closed; each block's row over, at
    the scheduler's own figure, holding nothing; the reservation row billing and holding nothing; and all the rows of
    the envelope within its cap."""
    unit, res = str(pool.envelope.get("unit") or ""), pool.reservation
    wrong, total = [], 0.0
    if pool.campaign["state"] != "closed":
        wrong.append(f"the campaign is {pool.campaign['state']}, not closed")
    for b in pool.blocks:
        total += float(b.row["charged"] or 0.0)
        wrong += own_jobs.misbilled(b, unit)
    if not res or res["state"] in LIVE or res["charged"] or res["committed"]:
        wrong.append(f"the campaign's own row {pool.campaign['job_id']} is {res.get('state')}, charged "
                     f"{res.get('charged')} ({res.get('meter_source')}), holds {res.get('committed')}: its blocks are "
                     "the bill")
    cap = float(pool.envelope.get("cap") or 0.0)
    if pool.in_envelope > cap + 1e-6:
        wrong.append(f"its envelope's rows come to {pool.in_envelope:.4g}, past the cap {cap:.4g}")
    ran = sum(1 for p in pool.pilots() if p.start is not None)
    return wrong, f"{ran} block(s) ran, {total:.4g} {unit}"
