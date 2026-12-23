"""Our billing work still live, by kind: the one list a stop, a teardown and an answer about the session's other
facilities read (the one spend system, step 5: vault `Planned/One spend system.md`, `Modules/live_work.md`).

What it is: everything hpc-bridge starts that bills is a row of the ledger, so what of ours can still bill is the
ledger's live rows. `read` groups them by who ends them: `jobs` (the answer `jobs=`), `campaigns` (`campaigns=`),
`swarms` (`swarms=`) and `blocks` — compute blocks, which a stop releases without a question of its own.

How it works: a live reservation goes to the group its `source` names (`KINDS`). A campaign and a swarm are named by
their own record, not by their reservation: the record also says what of theirs could still start. A source this table
does not know is a job's: asked about, never passed over. The ledger is only read, for any session and any facility;
each caller narrows it to what its answer is about (`LiveWork.campaigns_on`, `swarm_sched.for_stop`,
`sched_jobs.billing_jobs`, which has the meter read this facility's jobs first).
"""
from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from . import ledger_session
from .context import AppCtx
from .ledger import JOB_LIVE, LedgerError, _busy

Row = dict[str, Any]

# A ledger row's `source` (models.JobInfo.source) → the kind of work it is, by the stop's answer that ends it.
KINDS: Mapping[str, str] = {"submit_job": "jobs", "adopt": "jobs", "campaign": "campaigns", "swarm": "swarms",
                            "pool_block": "blocks"}
_CAMPAIGN_LIVE = ("open", "paused", "aborting")
_SWARM_LIVE = ("open", "closing")


@dataclass(frozen=True)
class LiveWork:
    """What of ours can still bill, by kind: the ledger's rows, oldest first."""

    jobs: list[Row] = field(default_factory=list)
    campaigns: list[Row] = field(default_factory=list)
    swarms: list[Row] = field(default_factory=list)
    blocks: list[Row] = field(default_factory=list)

    def campaigns_on(self, endpoint_id: str | None) -> list[Row]:
        """The campaigns whose pool runs on `endpoint_id`: none for None."""
        return [c for c in self.campaigns if endpoint_id is not None and c.get("endpoint_id") == endpoint_id]

    def swarms_on(self, endpoint_id: str | None) -> list[Row]:
        """The swarms whose job was submitted through `endpoint_id`: none for None."""
        return [s for s in self.swarms if endpoint_id is not None and s.get("endpoint_id") == endpoint_id]


def read(app: AppCtx) -> LiveWork:
    """Every kind, in one look at the ledger. No ledger (none yet, or none can live on this state dir) means nothing of
    ours: a single agent's stop never makes one to look. Raises LedgerError where there is one that could not be opened
    or read now (`LedgerBusy` while another process holds it): a stop never takes that for no work."""
    led = ledger_session.ledger_if_any(app)
    if led is None:
        return LiveWork()
    try:
        jobs, campaigns = led.jobs(states=JOB_LIVE), led.campaigns(states=_CAMPAIGN_LIVE)
        swarms = led.swarms(states=_SWARM_LIVE)
    except sqlite3.Error as exc:
        raise _busy(exc) or LedgerError(f"it could not be read: {type(exc).__name__}: {exc}") from exc
    by_kind: dict[str, list[Row]] = {kind: [] for kind in KINDS.values()}
    for row in jobs:
        by_kind[KINDS.get(str(row.get("source")), "jobs")].append(row)
    return LiveWork(jobs=by_kind["jobs"], blocks=by_kind["blocks"], campaigns=campaigns,
                    swarms=[s for s in swarms if s.get("job_id")])


def seen(app: AppCtx) -> LiveWork:
    """`read`, for what an answer names beside its own work: nothing where the ledger could not be read now."""
    try:
        return read(app)
    except LedgerError:
        return LiveWork()
