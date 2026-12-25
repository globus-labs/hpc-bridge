"""What this session has billed, read back from the ledger (the one spend system, step 4: vault `Planned/One spend
system.md` §3 and `Modules/spend_view.md`).

Everything hpc-bridge starts that bills is a row of the ledger: a job, a campaign's pool, a swarm's job — and every
compute block, whose yes reserves one (governance.block_admission). This module does two things with them, at the tool
boundary of every answer (calls._fills_spend):

- `write_clocks` puts each compute block's own clock on its row. The clock is the session's evidence, kept in memory by
  the block's own rules (warmth, cost: when it started, idled, was let go of; vault `Cost control.md`): nothing here
  decides when a block bills. It is all a facility endpoint's block has, and on an SSH endpoint what counts between two
  readings of the scheduler's accounting (`meter.billed`: the larger of the two while it runs, the user's D4).
- `session_bill` sums the session's rows, each at its ONE billed figure (governance.row_billed), in the unit its
  allocation counts in, and never across units (the user's D3). `session_spend` is that sum.

Where no ledger can be opened (a state directory on a network filesystem, a read-only one), and for a block no row
could be reserved for (its walltime is not known, or the ledger was busy), the in-memory clock is the figure, as before:
a spend that cannot be written down is still said. No row counts that block's job as well (`_no_row`).
"""
from __future__ import annotations

import math
import os
import re
import sqlite3
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, TypeVar

from . import cost, governance, ledger_session, meter, sched_channel
from .context import AppCtx, BlockClock, facility_key
from .ledger import JOB_LIVE, Ledger, LedgerError
from .models import BatchStatus, BilledBasis, EndpointStatus, ShellOutcome
from .resources import BILLING_UNITS, NODE_HOURS

# The answers that carry `session_spend` (with_session_spend).
Answer = TypeVar("Answer", bound=ShellOutcome | EndpointStatus | BatchStatus)

# What a ledger that cannot be used now raises: an answer is never lost for one
_UNREADABLE = (LedgerError, sqlite3.Error)
_RESTATE_S = 2.0   # a running clock is written again only once its row's own count has drifted this far from it
# The bases of a billed figure, the weakest first: a sum says the weakest of its parts'.
_WEAKEST: tuple[BilledBasis, ...] = ("worst_case", "clock", "scheduler")


# ---- the block's clock, on its row -----------------------------------------------------------------------------------

def write_clocks(app: AppCtx) -> None:
    """Each compute block's clock (`AppCtx.block_clocks`) on its ledger row, then the rows of those let go of settled
    (`_settle`): once every block whose own job is known has it on its row, so none is taken for another's. A row that
    already says it is not written again. Last, what the releases of their endpoints said of the jobs they cancelled:
    the ones started in a block's place (`_add_replacements`), the ones that had not started (`_free_unstarted`). A
    ledger that cannot be written now is written at the next answer: the clock is in memory still."""
    cost.place_clocks(app)
    open_ = [(rid, c) for rid, c in app.block_clocks.items() if not c.settled]
    if not open_ and not any(c.maybe or c.waiting for c in app.block_clocks.values()):
        return
    try:
        led = ledger_session.ledger_if_any(app)
        if led is None:
            return
        mono, now = time.monotonic(), sched_channel._now()
        rows = [(_write_clock(app, led, rid, c, mono, now), c) for rid, c in open_]   # (oldest block first)
        for n, (row, clock) in enumerate(rows, 1):
            if row is not None and clock.ended is not None:
                _settle(app, led, row, clock, mono, now,
                        later=[c for r, c in rows[n:] if r and not r.get("native_id")])
        _add_replacements(app, led, now)
        _free_unstarted(app, led)
        for rid, clock in open_:   # a block with no row, all gone: one whose job is not known keeps nothing more back
            clock.settled = clock.settled or (clock.gone and not clock.queued and led.job(rid) is None)
    except _UNREADABLE:
        return


def _write_clock(app: AppCtx, led: Ledger, rid: str, clock: BlockClock, mono: float,
                 now: float) -> dict[str, Any] | None:
    """What `clock` knows of its block, on row `rid`: its endpoint, its scheduler job, its hours. Returns the row, or
    None when it stands for the block no more, or the block never had one: its job is kept on its clock then
    (`_no_row`)."""
    row = led.job(rid)
    if row is not None and row.get("state") not in JOB_LIVE:   # settled by a reading, a refusal or another stop
        clock.settled = clock.ended is not None
        return None
    if _same_block_again(app, led, rid, clock):
        return None
    if row is None:
        clock.job = clock.job or _job_of(app, rid)
        return None
    if clock.endpoint_id and row.get("endpoint_id") != clock.endpoint_id:   # whose stop ends it, in any server
        led.update_job(rid, endpoint_id=clock.endpoint_id)
    job = clock.job or _job_of(app, rid)
    if clock.metered and job and not row.get("native_id") and (
            governance.unclaimed(led, row, [job]) or governance.take_over(app, led, row, job)):
        led.update_job(rid, native_id=job)   # its block's own scheduler job: the meter reads what it bills
        row["native_id"] = job
    running = clock.seen and clock.ended is None and cost.clock_runs(app, rid)
    held = cost.clock_hours(app, rid, mono) / clock.nodes
    if clock.seen:   # a block that has run never reads 0
        held = max(held, cost._MIN_BILLED_S / 3600)
    said = meter.clock_hours(row, now)
    drift = _RESTATE_S if running else 1e-3   # (seconds: the last word on a block let go of is exact)
    if clock.seen and (abs(held - said) * 3600 > drift or running != (row.get("clock_at") is not None)):
        upd: dict[str, Any] = {"clock_h": held, "clock_at": now if running else None}
        if not clock.metered and row.get("state") == "reserved":   # nothing reads its scheduler: its worker answered
            upd["state"] = "running"
        led.update_job(rid, **upd)
        row.update(upd)
    return row


def _job_of(app: AppCtx, rid: str) -> str | None:
    """The scheduler job of the block reservation `rid` stands for, once a worker on it said so."""
    return next((rt.block.job for on in app.views() for rt in on.shapes.values() if rt.block.reservation == rid), None)


def _same_block_again(app: AppCtx, led: Ledger, rid: str, clock: BlockClock) -> bool:
    """A block taken for gone (its idle window had passed) can answer again on the next yes: one scheduler job, which
    its FIRST reservation is linked to and metered by. That one stands: this yes's own reservation holds nothing and
    its hours are counted on the first. True when it was so."""
    job = clock.job or _job_of(app, rid)
    if not clock.metered or not job or clock.ended is not None:
        return False
    for other, was in app.block_clocks.items():
        if other == rid or was.ended is None or not was.job or meter.base_id(was.job) != meter.base_id(job):
            continue
        first = led.job(other)
        if first is None or first.get("state") not in JOB_LIVE or not first.get("native_id"):
            continue
        for on in app.views():
            for rt in on.shapes.values():
                if rt.block.reservation == rid:
                    rt.block.reservation = other
        was.hours, was.ended, was.settled, was.seen = was.hours + clock.hours, None, False, was.seen or clock.seen
        led.update_job(other, released_at=None)
        led.drop_reservation(rid, reason=f"the block that answered is {other}'s: counted there")
        clock.hours, clock.settled = 0.0, True
        return True
    return False


def _number(job: str) -> int:
    """A scheduler job's number: the scheduler counts them up as they are submitted."""
    return int(re.split(r"\D", job)[0] or 0)


def _no_row(app: AppCtx, led: Ledger, endpoint_id: str | None) -> tuple[set[str], bool]:
    """The jobs (base ids) of the session's blocks on `endpoint_id` whose yes has no row, and whether the job of one
    there is not known. The in-memory clock counts those blocks (`session_bill`), so no row may count their jobs."""
    blocks = [(c, meter.base_id(c.job)) for rid, c in app.block_clocks.items()
              if c.endpoint_id == endpoint_id and led.job(rid) is None]
    return ({job for _, job in blocks if job},
            any(not job and not c.settled and c.ended != "refused" for c, job in blocks))


def _its_jobs(app: AppCtx, led: Ledger, row: dict[str, Any], clock: BlockClock, later: list[BlockClock]) -> list[str]:
    """The scheduler jobs that came of the block of `row`, which no worker named: those of `BlockClock.maybe` nothing
    else counts. The blocks let go of since (`later`) may be as nameless, with the same jobs to choose from: jobs are
    numbered as they were submitted, so each later block is left one of the last, and this one takes the rest. It takes
    one alone while the job of a block with no row is not known (`_no_row`): any other may be that one's."""
    if not clock.gone or clock.ended == "refused":
        return []
    theirs, unknown = _no_row(app, led, clock.endpoint_id)
    free = governance.unclaimed(led, row, clock.maybe)
    jobs = sorted((j for j in free if meter.base_id(j) not in theirs), key=_number)
    left = sum(1 for c in later if c.gone and c.ended != "refused" and set(c.maybe) & set(jobs))
    return jobs[:1 if unknown else max(1, len(jobs) - left)]


def _settle(app: AppCtx, led: Ledger, row: dict[str, Any], clock: BlockClock, mono: float, now: float, *,
            later: list[BlockClock]) -> None:
    """The row of a block this session let go of (`BlockClock.ended`), the first of these that holds:
    - its scheduler job is linked: the accounting settles it — `released_at`, when its hours ended (it may have idled
      out long before anyone looked), bounds how long that is waited for (governance.released_by) and how far the
      accounting's last reading runs on (meter.billed);
    - it is a job of hpc-bridge's own (`governance.is_own_job`), not linked because its submit's answer was lost: its
      hold stands, for it may run on. A reading finds the job by its name, or that there is none;
    - a stop has seen everything on its endpoint gone (`BlockClock.gone`), and nothing else counts some of the jobs its
      own may be among (`_its_jobs`): they came of it, and the accounting settles each;
    - it ran: it is charged what its clock says, to the latest it can have lived;
    - all is gone there, and something says a block of it may have run (`BlockClock.unread`), but nothing can say what
      that billed: it is charged its worst case, said to be that;
    - no job of it is left that could start or run (the scheduler refused it, it was never sent, such a stop found
      nothing of it): no block came of it, so it holds nothing, and what its yes added to the budget goes with it;
    - else it may still be queued, or run: its hold stands, and this is asked again, until such a stop or that bound."""
    rid, linked = str(row["id"]), bool(row.get("native_id"))
    known = linked or governance.is_own_job(row)   # its job has an id or a name to be read by
    jobs = _its_jobs(app, led, row, clock, later) if not known else []
    over = clock.gone and not clock.queued   # nothing of it is left, nor of ours to start it
    none_came = clock.ended == "refused" or (not known and (over or not (clock.metered or clock.queued)))
    if jobs:   # (one that may have run takes the row, and its hold, before one that had not started)
        governance.link_block_jobs(led, row, sorted(jobs, key=lambda j: meter.base_id(j) in clock.waiting), now)
    elif not known and clock.seen:
        b = governance.row_billed(led, row, now)
        led.update_job(rid, state="ended", sched_state="ENDED", charged=float(b.amount or 0.0), committed=0.0,
                       meter_source=meter.CLOCK, ended_at=now, clock_at=None,
                       reason="its block was let go of: billed by the session's own clock")
        governance.close_settled(led, {str(row["envelope_id"])}, now)
    elif not known and over and clock.unread and clock.ended != "refused":
        governance.charge_worst_case(led, row, now, "its block may have run, and its scheduler job was never known")
    elif not linked and none_came:
        led.drop_reservation(rid, reason="no block came of it")
    elif row.get("released_at") is None:
        led.update_job(rid, released_at=now if clock.until is None else now - max(0.0, mono - clock.until))
    clock.settled = linked or none_came or (clock.seen and not known)


def _add_replacements(app: AppCtx, led: Ledger, now: float) -> None:
    """A block's engine starts another job in the place of one that was killed or cancelled, and a release of its
    endpoint cancels that one too (`BlockClock.maybe`). Each that nothing in the ledger counts ran on this session's
    yes: it gets a row beside the last block of its submitted before it (`governance.link_block_jobs`), which holds that
    block's worst case until the accounting says what it billed. Not these, which may be a block's own:
    - all that a row still live, whose own job is not known, may stand for (`_kept`: until it is known); once such a row
      is over, the one job it was charged for;
    - the job of a block with no row, and any there while that is not known (`_no_row`);
    - any while another session had a block there: a release cancels that one's too, and nothing tells them apart
      (`governance.others_block_since`)."""
    there: dict[str, list[tuple[dict[str, Any], BlockClock]]] = {}
    for rid, clock in app.block_clocks.items():
        row = led.job(rid) if clock.maybe else None
        if row is None or row.get("state") == "refused":   # no block came of it, or none a row may count
            clock.maybe = ()
        else:
            there.setdefault(str(clock.endpoint_id), []).append((row, clock))
    for endpoint_id, blocks in there.items():
        rows = sorted((row for row, _ in blocks if row.get("native_id")), key=lambda r: _number(r["native_id"]))
        if not rows:
            continue
        theirs, unknown = _no_row(app, led, endpoint_id)
        kept = _kept(led, blocks, theirs)
        jobs = governance.unclaimed(led, rows[0], [j for _, c in blocks for j in c.maybe
                                                   if meter.base_id(j) not in kept | theirs])
        if jobs and not unknown and not governance.others_block_since(app, led, endpoint_id,
                                                                      min(float(r["created_at"]) for r in rows)):
            for job in jobs:
                before = [r for r in rows if _number(r["native_id"]) < _number(job)]
                governance.link_block_jobs(led, (before or rows[:1])[-1], [job], now)
        for _, c in blocks:
            c.maybe = tuple(j for j in c.maybe if meter.base_id(j) in kept)


def _kept(led: Ledger, blocks: list[tuple[dict[str, Any], BlockClock]], theirs: set[str]) -> set[str]:
    """The jobs (base ids) on one endpoint that the rows of its `blocks` (oldest first) stand for with no job named on
    them. One still live can still be linked: any of its own. One that is over was charged for one job, by its clock or
    at its worst case: the first there that no earlier row stands for, submitted before the next block whose job is
    known."""
    kept: set[str] = set()
    for n, (row, clock) in enumerate(blocks, 1):
        if row.get("native_id"):
            continue
        its = [j for j in governance.unclaimed(led, row, clock.maybe) if meter.base_id(j) not in kept | theirs]
        if row["state"] not in JOB_LIVE:
            later = next((_number(r["native_id"]) for r, _ in blocks[n:] if r.get("native_id")), math.inf)
            its = sorted((j for j in its if _number(j) < later), key=_number)[:1]
        kept |= {meter.base_id(j) for j in its}
    return kept


def _free_unstarted(app: AppCtx, led: Ledger) -> None:
    """A job that the release which cancelled it listed as not started (`BlockClock.waiting`), nothing of its endpoint
    left since: it billed nothing, so its row — the block's own, or one beside it (`_add_replacements`) — holds nothing,
    whatever the accounting lists (Slurm's lists no job that was never eligible to start). Not where a reading saw it
    run; nor a block's own row where anything else shows that one may have run: a worker's answer, a release or a check
    whose job is not known."""
    for rid, clock in app.block_clocks.items():
        if not clock.waiting or not clock.gone or clock.queued:
            continue
        for row in led.session_rows(app.session_token):
            if (meter.base_id(row.get("native_id")) in clock.waiting and row.get("endpoint_id") == clock.endpoint_id
                    and row.get("metered_at") is None and row.get("live_seen_at") is None
                    and (row["id"] not in app.block_clocks
                         or (row["id"] == rid and not clock.seen and not clock.unread))):
                led.update_job(str(row["id"]), worst_case=0.0, charged=0.0, committed=0.0)
        clock.waiting &= {meter.base_id(j) for j in clock.maybe}   # (one kept back may get its row later)


def _linked(app: AppCtx) -> set[str]:
    """The session's rows that have their scheduler job."""
    try:
        led = ledger_session.ledger_if_any(app)
        return {str(r["id"]) for r in led.session_rows(app.session_token) if r.get("native_id")} if led else set()
    except _UNREADABLE:
        return set()


def settle_released(app: AppCtx, endpoint_id: str, *, asked: int, queued: bool) -> bool:
    """A teardown's release is confirmed: nothing is left on `endpoint_id`, and its login node still answers. The rows
    of the blocks there are settled (`_settle`) — `queued`: less that no block came of one, while a check of ours still
    there may start it. `asked`: `AppCtx.blocks_asked` before that release began (`cost.all_gone`). True: the accounting
    is still to say what a job there billed — a block's no worker had answered on, or one started in a block's place,
    known only now."""
    unnamed = {rid for rid, c in app.block_clocks.items()
               if c.endpoint_id == endpoint_id and not c.settled and not c.seen}
    before = _linked(app)
    cost.all_gone(app, endpoint_id, asked=asked, queued=queued)
    write_clocks(app)
    after = _linked(app)
    return bool(after - before or after & unnamed)


# ---- the session's bill ----------------------------------------------------------------------------------------------

@dataclass
class Bill:
    """What the session has billed so far: `amounts` by unit, never added across units, and each one's `basis` (the
    weakest of its parts'). `unit`: the one an answer about the bound facility speaks in."""

    unit: str
    amounts: dict[str, float] = field(default_factory=dict)
    basis: dict[str, BilledBasis] = field(default_factory=dict)

    @property
    def spent(self) -> float:
        return self.amounts.get(self.unit, 0.0)

    @property
    def other(self) -> dict[str, float]:
        """What was billed in other units than `unit`."""
        return {u: a for u, a in self.amounts.items() if u != self.unit and a > 0}

    def add(self, unit: str, amount: float, basis: BilledBasis) -> None:
        self.amounts[unit] = self.amounts.get(unit, 0.0) + amount
        if amount > 0:
            was = self.basis.get(unit, "scheduler")
            self.basis[unit] = min(was, basis, key=_WEAKEST.index)

    def words(self) -> str:
        """The bill as a sentence says it: "≈ 1.24 node-hours", "≈ 0.53 GPU-hours and ≈ 1.20 node-hours"."""
        return " and ".join(cost.spend_words(a, u) for u, a in ((self.unit, self.spent), *self.other.items()))


def own_figure(row: Mapping[str, Any], amount: float) -> tuple[float, str]:
    """`amount` of ledger row `row`'s envelope unit as its allocation counts it: in the unit the terms it was approved
    on named, where the registry or the allocation listing states one (terms.own_unit); else as it is."""
    if row.get("own_unit") and row.get("own_rate"):
        return amount * float(row["own_rate"]), str(row["own_unit"])
    return amount, str(row.get("unit") or BILLING_UNITS)


def _my_rows(app: AppCtx, led: Ledger) -> list[dict[str, Any]]:
    """The rows this session's yeses made, on every facility, and those of the swarms this server runs (the user
    confirmed each in their own terminal, under the swarm's own id)."""
    here = [s for s in led.swarms() if int(s.get("owner_pid") or 0) == os.getpid()]   # (the rest asks the system)
    mine = [str(s["id"]) for s in here
            if ledger_session.owner_of(app).same_as(str(s.get("owner_host") or ""), os.getpid(), s.get("owner_start"))]
    return led.session_rows(app.session_token, mine)


def _one_price(app: AppCtx, billed: list[dict[str, Any]]) -> bool:
    """May HPC_BRIDGE_CHARGE_FACTOR price these rows? It says what a node-hour costs on ONE facility, in its
    allocation's units, which are not the scheduler's billing units: it prices all of them or none, so no figure of its
    is ever added to one the scheduler counted. None, then, once another facility has billed or a row has no hours to
    price (a job whose rate is not known)."""
    where = {str(r.get("facility")) for r in billed} | set(app.billed_on)
    return len(where) <= 1 and all(float(r.get("rate") or 0.0) > 0 for r in billed)


def session_bill(app: AppCtx) -> Bill:
    """What the session has billed so far: its ledger rows' billed figures, each in its allocation's own unit, and
    beside them the hours of any compute block that has no row. With HPC_BRIDGE_CHARGE_FACTOR in force (`_one_price`)
    every figure is its node-hours × that instead, as the user set it. The ledger is only read: none is made to answer
    this, and one that cannot be read leaves the in-memory figure."""
    mono, now = time.monotonic(), sched_channel._now()
    try:
        led = ledger_session.ledger_if_any(app)
        rows = _my_rows(app, led) if led is not None else []
        figures = [(r, governance.row_billed(led, r, now)) for r in rows] if led is not None else []
    except _UNREADABLE:
        rows, figures = [], []
    factor = cost._factor(app) if _one_price(app, [r for r, b in figures if b.amount]) else None
    bill = Bill(NODE_HOURS if factor is None else BILLING_UNITS)
    here, newest = facility_key(app), None
    for r, b in figures:
        amount, unit = own_figure(r, float(b.amount or 0.0))
        if factor is not None:
            amount = float(b.amount or 0.0) / float(r.get("rate") or 1.0) * int(r.get("nodes") or 1) * factor
            unit = BILLING_UNITS
        bill.add(unit, amount, b.basis)  # type: ignore[arg-type]
        if newest is None or r.get("facility") == here or newest[0] != here:
            newest = (r.get("facility"), unit)
    counted = {str(r["id"]) for r in rows}
    left = cost.held_hours(app, mono) - sum(cost.clock_hours(app, rid, mono) for rid in app.block_clocks
                                            if rid in counted)
    if not counted and app.billed_block_seen:
        left = max(left, cost.node_hours(cost._MIN_BILLED_S, 1))
    if left * 3600 > 1e-3:   # blocks with no row, by the clock alone
        bill.add(*((NODE_HOURS, left) if factor is None else (BILLING_UNITS, left * factor)), "clock")
    billed = [u for u, a in bill.amounts.items() if a > 0]
    if newest is not None and (newest[1] in billed or not billed):
        bill.unit = newest[1]
    elif billed and bill.unit not in billed:
        bill.unit = billed[-1]
    return bill


def with_session_spend(app: AppCtx, out: Answer) -> Answer:
    """THE place an answer's `session_spend` fields are set, at the tool boundary (calls._fills_spend): the session's
    bill (`session_bill`) in the unit of the facility the answer is about, what it billed in other units beside it, and
    where the figure comes from. Answers do not carry them by hand: 69 of 111 had relied on the model's default, 0.0,
    which read as free beside a billed block (the modelling review of 2026-12, M2 C1); the default is None, "not
    known", with no unit claimed. The first fill stands (the tools and the inner functions each wrap)."""
    if "session_spend" not in out.model_fields_set:
        bill = session_bill(app)
        out.session_spend, out.session_spend_unit = bill.spent, bill.unit
        out.session_spend_basis = bill.basis.get(bill.unit)
        out.session_spend_other = bill.other or None
    return out
