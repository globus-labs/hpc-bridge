"""Our billing work still live, by kind: the one list a stop, a teardown and an answer about the session's other
facilities read (the one spend system, step 5: vault `Planned/One spend system.md`, `Modules/live_work.md`).

What it is: everything hpc-bridge starts that bills is a row of the ledger, so what of ours can still bill is the
ledger's live rows. `read` groups them by who ends them: `jobs` (the answer `jobs=`), `campaigns` (`campaigns=`),
`swarms` (`swarms=`) and `blocks` — compute blocks, which a stop releases without a question of its own.

How it works: a live reservation goes to the group its `source` names (`KINDS`). A campaign and a swarm are named by
their own record, not by their reservation: the record also says what of theirs could still start. A block of a
campaign's pool that has a row of its own is its campaign's, which is live work until that row is over, its own record
closed or not. A source this table does not know is a job's: asked about, never passed over. `read` only reads, for any
session and any facility; each caller narrows it to what its answer is about (`LiveWork.campaigns_on`,
`swarm_sched.for_stop`, `sched_jobs.billing_jobs`, which has the meter read this facility's jobs first).

A batch has no reservation: it rides the session's compute block, and may hold it against a stop. What of the batches
does is said here too, from `app.batches` and the ledger: `in_flight_note` (rows out), `unknown_note` (submits of
unknown fate), `shared_worker_note` (a one-worker block a row holds) and `at_work` (their ids, for an answer to
show). So is which batches are this process's to run: `runs_elsewhere`, and `let_go` for the ones that no longer
are. `retire_all` is the one write to the ledger: a block that was released or found gone has its config retired
here, by whoever released or found it.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from . import ledger_session
from .context import AppCtx, ShapeRuntime, _no_facility_bound, facility_caps, facility_key
from .ledger import JOB_LIVE, LedgerBusy, LedgerError, _busy
from .pool_backend import uec_hash

Row = dict[str, Any]

# A ledger row's `source` (models.JobInfo.source) → the kind of work it is, by the stop's answer that ends it.
KINDS: Mapping[str, str] = {"submit_job": "jobs", "adopt": "jobs", "campaign": "campaigns", "swarm": "swarms",
                            "pool_block": "blocks", "campaign_block": "campaigns"}
_CAMPAIGN_LIVE = ("open", "paused", "aborting")
_SWARM_LIVE = ("open", "closing")
# A batch's states that may still have rows out on a block (a stop, the unknown-submit note and the status of a batch
# that runs elsewhere read these): `needs_sizing` too — a batch paused for its size (a pilot's proposal, a kill at a
# default memory) lets the rows it had out run on (review F3: a stop by a later server released the block under them).
ACTIVE_STATES = ("admitting", "needs_confirmation", "needs_sizing", "cancelled")


@dataclass(frozen=True)
class LiveWork:
    """What of ours can still bill, by kind: the ledger's rows, oldest first."""

    jobs: list[Row] = field(default_factory=list)
    campaigns: list[Row] = field(default_factory=list)
    swarms: list[Row] = field(default_factory=list)
    blocks: list[Row] = field(default_factory=list)
    campaign_blocks: list[Row] = field(default_factory=list)   # of an untied campaign's pool: under it (`blocks_of`)

    def campaigns_on(self, endpoint_id: str | None) -> list[Row]:
        """The campaigns whose pool runs on `endpoint_id`: none for None, and never one tied to no endpoint
        (`untied_at`), whichever it was opened on."""
        return [c for c in self.campaigns
                if endpoint_id is not None and c.get("endpoint_id") == endpoint_id and not c.get("untied")]

    def untied_at(self, facility: str) -> list[Row]:
        """The campaigns of `facility` whose pool is tied to no endpoint (`PoolBackend.tied_to_endpoint`)."""
        return [c for c in self.campaigns if c.get("untied") and c.get("facility") == facility]

    def blocks_of(self, camp: Row) -> list[Row]:
        """The live rows of the blocks of `camp`'s pool, which a row names by its campaign (`campaign_job`): none where
        its pool's blocks have no rows of their own."""
        return [j for j in self.campaign_blocks if j.get("campaign_job") == camp.get("job_id")]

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
        # …and a closed one a block of whose can still bill (its close did not wait for that block's end)
        up = {j["campaign_job"] for j in jobs if j.get("source") == "campaign_block"}
        if up - {c.get("job_id") for c in campaigns}:
            campaigns = [c for c in led.campaigns() if c["state"] in _CAMPAIGN_LIVE or c.get("job_id") in up]
        swarms = led.swarms(states=_SWARM_LIVE)
    except sqlite3.Error as exc:
        raise _busy(exc) or LedgerError(f"it could not be read: {type(exc).__name__}: {exc}") from exc
    by_kind: dict[str, list[Row]] = {kind: [] for kind in KINDS.values()}
    for row in jobs:
        by_kind[KINDS.get(str(row.get("source")), "jobs")].append(row)
    return LiveWork(jobs=by_kind["jobs"], blocks=by_kind["blocks"], campaigns=campaigns,
                    campaign_blocks=[j for j in by_kind["campaigns"] if j.get("source") == "campaign_block"],
                    swarms=[s for s in swarms if s.get("job_id")])


def seen(app: AppCtx) -> LiveWork:
    """`read`, for what an answer names beside its own work: nothing where the ledger could not be read now."""
    try:
        return read(app)
    except LedgerError:
        return LiveWork()


# ---- the batches on the compute block --------------------------------------------------------------------------------

def _off_block(app: AppCtx, bid: str) -> list[dict[str, Any]]:
    """The batch's rows in flight that are on no live block: theirs ended, and they only wait for a read of their
    results (`SliceFacts.unread`; none known of a batch not run here)."""
    run = app.batches.get(bid)
    if run is None or not (ended := run.backend.facts().unread):
        return []
    return [t for t in ledger_session.ledger_of(app).tasks(bid, states=("in_flight",))
            if (bid, int(t["idx"]), int(t["attempt"])) in ended]


def in_flight_note(app: AppCtx, *, then: str = "call stop_endpoint again", paused: bool = True) -> str | None:
    """What of the batches this process runs holds the compute block, and how to end it — for stop_endpoint's busy
    refusal, and a block switch's (`then`: what to do once they are done; `paused`: whether the caller paused their
    admission, as a stop does). None when nothing does. The ledger's batches on this endpoint count too, not only this
    process's: tasks a killed server sent run on (status(id) collects them here), and releasing the block under them
    would have the endpoint relaunch one for them. Rows whose block ended (`_off_block`) hold nothing here: the stop
    waits for the service's word on their tasks (`AppCtx.sent_checks`, `unknown_note`)."""
    parts = []
    for bid in _ledger_batch_ids(app):
        run = app.batches.get(bid)
        try:
            c = ledger_session.ledger_of(app).counts(bid)
            out = c.get("in_flight", 0)   # the ledger's: a presumed-lost row keeps its future, never the stop
            out -= len(_off_block(app, bid))
        except LedgerError:
            continue
        if out > 0:
            mine = "" if run is not None else " (sent by an earlier hpc-bridge server: status first collects them here)"
            held = (f" (admission is now paused; {c.get('backlog', 0)} row(s) wait in its backlog)" if paused else
                    f" ({c.get('backlog', 0)} row(s) wait in its backlog)")
            parts.append(f"{bid} has {out} task(s) in flight on the block{mine}{held} — end them with "
                         f"cancel('{bid}', 'abort'), or wait for them (status('{bid}', wait_s=60)) and then {then}")
    return "; ".join(parts) or None


def at_work(app: AppCtx) -> list[str]:
    """The batches on this facility's block that admit rows or have some out, for an answer to show: none where the
    ledger will not open now."""
    if (led := ledger_session.ledger_if_it_opens(app)) is None:
        return []
    out = []
    for bid in _ledger_batch_ids(app):
        try:
            if led.batch(bid)["state"] == "admitting" or led.counts(bid).get("in_flight", 0):
                out.append(bid)
        except LedgerError:
            continue
    return out


def _ledger_batch_ids(app: AppCtx) -> list[str]:
    ids = list(app.batches)
    if app.state.endpoint_id is not None:
        try:
            ids += [b["id"] for b in ledger_session.ledger_of(app).batches(endpoint_id=app.state.endpoint_id,
                                                                           states=ACTIVE_STATES)
                    if b["id"] not in app.batches and not b.get("campaign_id")]   # a campaign's: its own stop
        except LedgerError:
            pass
    return ids


def unknown_note(app: AppCtx) -> str | None:
    """The batches with a submit of unknown fate: its POST may have reached the service — in a task group the client
    never learnt — so the task may be queued, and the endpoint can start a block to run it. A row holds the stop from
    its failure until evidence says where the task could run (`SessionBlock.look`: on SSH, its config retired and
    its user endpoint gone with nothing queued) or its copy's result came back; absence from the groups we know is no
    evidence. A row whose block ended and whose task the record does not name (`_off_block`) holds it too until it is
    settled: nothing can ask the service about that task. A stop is never `down` while one holds it — this names them.
    None when there is none."""
    parts = []
    ssh = facility_caps(app).can_meter_scheduler
    for bid in _ledger_batch_ids(app):
        try:
            rows = ledger_session.ledger_of(app).unknown_holding(bid)
            rows += [t for t in _off_block(app, bid) if not t.get("task_id")]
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
    for bid, q in app.batches.items():
        if q.sent and q.backend.shares_worker(rt):
            return (f"The block has one worker and {bid}'s task holds it: this command waits behind the batch's "
                    f"current task (cancel('{bid}', 'drain') stops further batch tasks).")
    return None


def runs_elsewhere(app: AppCtx, bid: str) -> str | None:
    """Why the batch is not for `app`'s facility to run, or None: another facility of the session runs it — this process
    holds its lease already, so a second run would get it too —, or its record names another facility and endpoint. With
    nothing connected yet it may be taken up, to collect what came back (`let_go_elsewhere` once something is)."""
    b = ledger_session.ledger_of(app).batch(bid)
    here, fac, eid = facility_key(app), b.get("facility"), b.get("endpoint_id")
    if (runs := next((facility_key(v) for v in app.views() if v.here is not app.here and bid in v.batches),
                     None)) is not None:
        return f"{bid} runs on {runs}, not on {here}: make the call again with facility={runs!r}"
    if fac in (None, here) or _no_facility_bound(app) or (eid is not None and eid == app.state.endpoint_id):
        return None
    return f"{bid} is on {fac}, not on {here}: connect_facility({fac!r}) first"


def let_go_elsewhere(app: AppCtx) -> None:
    """The batches taken up while nothing was connected (`runs_elsewhere`) that are not of the facility just connected
    in that place: no longer run here — a pass would ask this one's scheduler about their jobs. Their own takes them
    up."""
    for bid, q in list(app.batches.items()):
        if runs_elsewhere(app, bid) is not None:
            if q.loop is not None:
                q.loop.cancel()
            let_go(app, bid)


def let_go(app: AppCtx, bid: str) -> None:
    """This process stops running `bid`, and reads it only (status): another server holds its lease now, or its facility
    is another's. What its rows still out hold of the block is the backend's to say (`RowBackend.let_go`)."""
    q = app.batches.pop(bid, None)
    if q is None:
        return
    q.backend.let_go(app, q)
    q.sent.clear()


def retire_all(app: AppCtx, rt: ShapeRuntime | None, why: str) -> None:
    """Retire the block config of every batch this process runs on `rt` (a stop released it, a reap found it gone)."""
    if rt is None or app.state.endpoint_id is None or not app.batches:
        return
    try:
        ledger_session.ledger_of(app).retire(app.state.endpoint_id, uec_hash(rt), why=why)
    except LedgerBusy:
        raise   # never a skipped retire: a released block's config must admit nothing more (RV4 F3)
    except LedgerError:
        pass
