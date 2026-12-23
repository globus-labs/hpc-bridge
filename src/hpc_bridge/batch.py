"""Batch phase 1 (vault `Planned/Batch and swarm execution.md` §10): many independent tasks fanned out and collected
through the session's ONE confirmed compute block, instead of an agent looping run_shell.

- **The window.** At most `capacity` tasks are out at once: the block's workers less one kept for interactive work
  (`max(1, workers - 1)`; an unknown count is 1 until a result reports PARSL_WORKER_COUNT). Nothing is retried or
  refilled on a mere presumption of loss, so the window never overfills the interchange.
- **The admission gate.** A task is admitted only while the block's remaining walltime, read from INSIDE the block (the
  canary and every result: SLURM_JOB_END_TIME, `squeue %L`, PBS stime + walltime), is at least task_walltime_s + the
  margin; unknown admits nothing. Past it the batch pauses at needs_confirmation: a task admitted as the block ends
  waits at the interchange, and parsl starts a block nobody confirmed (#204's pattern).
- **No new spend semantics.** The batch rides the block the user confirmed (ensure_endpoint_up's floor, or
  run_batch(confirm_spend=True), the same floor). A block that ends, a reap, a stop or a server restart pauses the
  batch at needs_confirmation; only run_batch(batch_id=…, confirm_spend=True) resumes it. A plain status never does.
- **The ledger** (hpc_bridge.ledger) is the record: the rows, every attempt, its Globus task id and settlement, the
  lease (one admitter and collector per batch), the retired configs.
- **One row** — its template, the wrapper it runs on its worker and its one result line — is `row_engine`'s, shared
  with campaign pools (`pool`).
- **Settling.** A result wins whenever it arrives. On an SSH endpoint `lost` needs evidence (a ManagerLost/WorkerLost
  result, or sacct saying the block's job ended); on a MEP `presumed_lost` is a clock that starts at evidence a block
  started, keeps its window slot and is never retried. Retries only for idempotent batches, and only on evidence. Any
  submit error leaves its row `submit_unknown`: reconciled against the batch's own task group before an idempotent
  row is sent again; a non-idempotent one never is.
"""
from __future__ import annotations

import asyncio
import copy
import dataclasses
import hashlib
import json
import os
import re
import secrets
import shlex
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

from . import cost, dispatch, resources, row_engine, session_shell, warmth
from . import envs as env_mod  # block environments (`envs` is a local name below: the ledger's envelopes)
from . import sizing as sz
from .config import _parse_hhmmss, _task_ceiling_s
from .context import (
    AppCtx,
    Block,
    LetGoRow,
    SentCheck,
    ShapeRuntime,
    _no_facility_bound,
    facility_caps,
    facility_key,
    facility_meta,
    facility_ssh,
    facility_uep,
)
from .ledger import (
    HOLDING,
    JOB_LIVE,
    TERMINAL,
    Ledger,
    LedgerBusy,
    LedgerError,
    NoLedgerHere,
    NotLeaseHolder,
    Owner,
    RetiredConfig,
    UnknownBatch,
    window_for,
)
from .models import (
    BatchCounts,
    BatchSizing,
    BatchStatus,
    BatchTaskResult,
    BlockFacts,
    BlockLeft,
    CancelResult,
    EndpointStatus,
    LedgerEntry,
    ShellOutcome,
    SizingCandidate,
    SizingProposal,
)

MARGIN_S = 30.0                        # a row is admitted only with task_walltime_s + this left on its block
PRESUME_GRACE_S = 600.0                # a MEP task presumed lost: block evidence + task_walltime_s + this
MAX_WAIT_S = 60.0
# A row in flight reaches its worker this long after its admission at most: the submit, the service, the interchange
# (the window admits a row only into a free slot) — independent of the configurable admission margin (MARGIN_S).
DELIVERY_S = 60.0
# How long past its admission a gone server's row in flight can hold a worker of the block: task_walltime_s + this
# (ledger `_on_block`; ledger.HOLD_MARGIN_S is the same value, a test ties them)
HOLD_MARGIN_S = row_engine.WRAPPER_TAIL_S + DELIVERY_S
TICK_S = 2.0
IDLE_TICK_S = 10.0
EVIDENCE_EVERY_S = 30.0                # how often the block's job is looked up while tasks are out (SSH)
EVIDENCE_AFTER_S = 20.0                # …once the oldest task out is older than this
REST_EVERY_S = 10.0                    # after a restart: how often in-flight rows are pulled by REST
UNKNOWN_SETTLE_S = 120.0              # an unknown submit's POST is long over this far past its failure
CALL_BUDGET_S = 100.0                  # one status / cancel call's passes, past its wait_s (under every client timeout)
MARKER_WAIT_S = 30.0                   # how long a MEP cancel waits for its marker task to answer
MARKER_MIN_REMAINING_S = 60.0          # a MEP block with less walltime left gets no marker task (it may be ending)
# A batch's states that may still have rows out on a block (a stop, the unknown-submit note and the stale listing read
# these): `needs_sizing` too — a batch paused for its size (a pilot's proposal, a kill at a default memory) lets the
# rows it had out run on (review F3: a stop by a later server released the block under them).
ACTIVE_STATES = ("admitting", "needs_confirmation", "needs_sizing", "cancelled")
# ...and those a reap of its block pauses at needs_confirmation, naming the reap
PAUSABLE_STATES = ("admitting", "needs_confirmation", "needs_sizing")
SLOT_BUSY_BACKOFF_S = 15.0             # a row a busy slot sent back waits this long × the block's busy streak
SLOT_BUSY_PAUSE = 3                    # consecutive busy rows on the block: the batch pauses, naming why

_ID = re.compile(r"^batch-[0-9a-f]{12}$")
_LOST =re.compile(r"ManagerLost|WorkerLost|lost its worker|worker died|manager .*lost", re.I)
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _now() -> float:
    return time.time()


# ---- pure rules ------------------------------------------------------------------------------------------------------

def admit_ok(remaining_s: float | None, task_walltime_s: float, margin_s: float = MARGIN_S) -> bool:
    """The admission gate: the block's remaining walltime is known and covers the task plus the margin."""
    return remaining_s is not None and remaining_s >= task_walltime_s + margin_s


def presumed_lost(*, admitted_at: float, block_seen_at: float | None, task_walltime_s: float, now: float,
                  grace_s: float = PRESUME_GRACE_S) -> bool:
    """MEP only: a task out with no result is presumed lost once task_walltime_s + the grace have passed since BOTH
    its admission and the first evidence a block started — never counted from the submit alone."""
    if block_seen_at is None:
        return False
    return now - max(admitted_at, block_seen_at) > task_walltime_s + grace_s


def uec_hash(rt: ShapeRuntime | dict) -> str:
    """The identity of the block request a task goes out on (its user endpoint config: on SSH its `hpcb_block` token
    makes each confirmation unique) — what a stop or a reap retires."""
    uec = rt if isinstance(rt, dict) else rt.user_endpoint_config
    return hashlib.sha256(json.dumps(uec, sort_keys=True, default=str).encode()).hexdigest()[:24]


def workers_of(rt: ShapeRuntime) -> int | None:
    w = rt.user_endpoint_config.get("max_workers_per_node")
    try:
        return int(w) if w is not None else None
    except (TypeError, ValueError):
        return None


def capacity_for(workers: int | None) -> int:
    """The window: the block's workers less one kept for interactive work; 1 when the count is unknown or 1."""
    return window_for(workers)


# ---- this process's part of a batch ----------------------------------------------------------------------------------

@dataclass
class _Run:
    batch_id: str
    rt: ShapeRuntime | None
    runner: Any = None
    runner_hash: str | None = None     # the block config `runner` sends with (uec_hash at its build)
    old_runners: list[Any] = field(default_factory=list)   # earlier configs' runners, closed once nothing is out
    futures: dict[tuple[int, int], Any] = field(default_factory=dict)
    guards: dict[tuple[int, int], Any] = field(default_factory=dict)
    sent_on: dict[tuple[int, int], ShapeRuntime] = field(default_factory=dict)
    # the `Block` each row went out on: its result is proof of life for that block only (warmth._same_block)
    sent_block: dict[tuple[int, int], Block] = field(default_factory=dict)
    block_end_at: float | None = None
    block_job: str | None = None
    block_seen_at: float | None = None
    workers_seen: int | None = None
    waiting: str | None = None
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    loop: asyncio.Task[None] | None = None
    last_evidence: float = 0.0
    last_rest: float = 0.0
    last_unsent: float = 0.0
    last_unknown_look: float = 0.0
    adopted: bool = False
    # The user's yes (a resume with confirm_spend) covers the NEXT block while the one in front cannot take a row: on an
    # endpoint hpc-bridge stood up, once nothing of ours runs on it, the batch asks for a fresh block (`_maybe_switch`)
    next_block: bool = False
    ensure_up: Any = None
    last_warm: float = 0.0
    # what the block knowledge above is about: the confirmation it was learnt under (a new one forgets it)
    confirmed_at: float | None = None
    sent_job: dict[tuple[int, int], str | None] = field(default_factory=dict)
    # after a reap on SSH: the reaped block's user endpoint (`uep.<eid>.<uep id>`), whose relaunched pilots — parsl's,
    # for the task that was out on the dead block — this batch cancels for a while (no one confirmed them)
    old_uep: str | None = None
    old_uep_until: float = 0.0
    last_release: float = 0.0
    # one pass at a time (the background loop's and a status call's), and no admission while the next block is
    # being confirmed (`_maybe_switch` drops the shape, then awaits the new block's start)
    passing: asyncio.Lock = field(default_factory=asyncio.Lock)
    switching: bool = False
    # the config hash of the reaped block's user endpoint (`old_uep`): a block confirmed with the SAME config after the
    # reap goes to that same user endpoint, and is the user's, never released
    old_uep_hash: str | None = None
    # blocks of ours that can still bill though no shape holds them: one the next-block switch left to run out its
    # last minutes (job, the wall-clock end), and a block the facility started for a task of ours that reached it
    # after the confirmed one went (the wrong-block guard's job)
    switched_left: list[tuple[str | None, float | None]] = field(default_factory=list)
    relaunched: list[str] = field(default_factory=list)
    marker_future: Any = None          # a MEP abort's marker task, while it is out: never a second one
    marker_written: bool = False       # …and once it wrote the marker, none again
    groups_recorded: set[str] = field(default_factory=set)
    # the other batches holding the block's shared window while this one is refused slots (`_held_by_note`)
    held_by: str | None = None
    # batch row sizing: the block as its check measured it from inside (forgotten with the block), and how many rows in
    # a row found no free slot on its node (`slot_busy`)
    measure: sz.BlockMeasure | None = None
    busy_streak: int = 0

    def remaining(self) -> float | None:
        return None if self.block_end_at is None else self.block_end_at - _now()


def ledger_of(app: AppCtx) -> Ledger:
    if app.ledger is None:
        app.ledger = Ledger.open()
    led: Ledger = app.ledger
    return led


def ledger_if_any(app: AppCtx) -> Ledger | None:
    """The ledger, only to LOOK in it (is a swarm open?): the app's own, else the state dir's when it exists. None means
    nothing was recorded: there is none (it is never created just to look), or none can be kept here (`NoLedgerHere`: a
    network filesystem). Raises LedgerError where one is there but will not open (another process holds it, the file is
    damaged): what it holds is not known, and the caller must not take that for nothing."""
    if app.ledger is not None:
        return app.ledger
    from .state import _state_dir

    if not (_state_dir() / "ledger.sqlite3").exists():
        return None
    try:
        return ledger_of(app)
    except NoLedgerHere:
        return None


def ledger_if_it_opens(app: AppCtx) -> Ledger | None:
    """`ledger_if_any`, for what an answer only adds (a steward's mailbox, a hint, a list to show): None too where the
    ledger will not open now. Never for a decision about spend, or about what of ours a stop would end."""
    try:
        return ledger_if_any(app)
    except LedgerError:
        return None


def owner_of(app: AppCtx) -> Owner:
    if app.batch_owner is None:
        app.batch_owner = Owner.here()
    own: Owner = app.batch_owner
    return own


def journal(record: dict[str, Any]) -> None:
    """An event row in the server's journal (HPC_BRIDGE_JOURNAL): `event`, no `tool` — what the harness grades the
    window and the gate from."""
    path = os.environ.get("HPC_BRIDGE_JOURNAL", "").strip()
    if not path:
        return
    row = {"t": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "ts": round(_now(), 6), "pid": os.getpid(), **record}
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as fh:
            fh.write(json.dumps(row, default=str) + "\n")
    except OSError as exc:
        print(f"hpc-bridge: journal write failed ({exc})", file=sys.stderr)


def _note_block_from_canary(app: AppCtx, run: _Run, rt: ShapeRuntime) -> None:
    """What the shape's last check said of the block, from inside it: its job, its remaining walltime (aged by when
    it answered), its worker count — a first evidence a block started."""
    c = rt.last_canary
    if c is None or not c.ok:
        return
    if rt.block.job is not None and c.worker_job is not None and c.worker_job != rt.block.job:
        return
    if rt.confirmed_at is not None and c.answered_at is not None and c.answered_at < rt.confirmed_at:
        return   # an answer from before this block's confirmation: another block's
    age = max(0.0, time.monotonic() - c.answered_at) if c.answered_at else 0.0
    if c.worker_remaining_s is not None:
        run.block_end_at = _now() - age + c.worker_remaining_s
    if c.worker_job:
        run.block_job = c.worker_job
        if run.block_seen_at is None:
            run.block_seen_at = _now() - age
        try:   # a block the batch runs on (or was confirmed for): on the record, as a result naming it would put it
            ledger_of(app).add_block_seen(run.batch_id, c.worker_job)
        except LedgerError:
            pass
    if c.worker_count:
        run.workers_seen = c.worker_count
        _learn_workers(app, run, c.worker_job, c.worker_count, uec=uec_hash(rt))
    if c.block_measure is not None:   # batch row sizing: what the block is, from inside — the block's, on the ledger
        m = c.block_measure
        if m.workers is None and c.worker_count:
            m = dataclasses.replace(m, workers=c.worker_count)
        run.measure = m
        try:
            ledger_of(app).learn_measure(app.state.endpoint_id, uec_hash(rt), c.worker_job, m.to_dict(), now=_now())
        except LedgerError:
            pass


def measure_of(app: AppCtx, rt: ShapeRuntime | None, run: _Run | None = None) -> sz.BlockMeasure | None:
    """The block `rt` as measured from inside: this batch's note of it, else its check's, else the ledger's. A measure
    that names no worker count (no PARSL_WORKER_COUNT where it ran) takes the one PR 1's window used: a check's or a
    result's, else the config's `max_workers_per_node` — every row of a batch waits for this measure now (review G3),
    so its slots are never more than the block's workers less the interactive one."""
    m = _measured(app, rt, run)
    if m is None or m.workers is not None or rt is None:
        return m
    w = (run.workers_seen if run is not None else None) or workers_of(rt)
    return dataclasses.replace(m, workers=w) if w else m


def _measured(app: AppCtx, rt: ShapeRuntime | None, run: _Run | None) -> sz.BlockMeasure | None:
    if run is not None and run.measure is not None:
        return run.measure
    if rt is None:
        return None
    c = rt.last_canary
    if c is not None and c.ok and c.block_measure is not None and (
            rt.confirmed_at is None or c.answered_at is None or c.answered_at >= rt.confirmed_at):
        m = c.block_measure
        return dataclasses.replace(m, workers=c.worker_count) if m.workers is None and c.worker_count else m
    try:
        d = ledger_of(app).block_measure(app.state.endpoint_id, uec_hash(rt), rt.block.job)
    except LedgerError:
        return None
    return sz.BlockMeasure.from_dict(d)


def _learn_workers(app: AppCtx, run: _Run, job: str | None, workers: int, *, uec: str | None = None) -> None:
    """The block's worker count, as a check or a task on it reported it: on the ledger, the block's for every batch on
    it — the window is the smallest of it and each batch's (review round 2: a count one batch had learnt was lost with
    that batch's admission, and a second batch overfilled the block)."""
    uec = uec or run.runner_hash or (uec_hash(run.rt) if run.rt is not None else None)
    if not uec:
        return
    try:
        ledger_of(app).learn_workers(app.state.endpoint_id, uec, job, int(workers), now=_now())
    except (LedgerError, ValueError, TypeError):
        pass


def _sync_block(app: AppCtx, run: _Run, rt: ShapeRuntime) -> None:
    """A new confirmation (a resume after a reap, a switch) is a new block: forget what was known of the old one."""
    if rt.confirmed_at == run.confirmed_at:
        return
    if run.confirmed_at is not None or run.block_job is not None:
        run.block_end_at = run.block_job = run.block_seen_at = None
        run.workers_seen = None
        run.measure, run.busy_streak = None, 0
    run.confirmed_at = rt.confirmed_at
    _note_block_from_canary(app, run, rt)


def _batch_runner(app: AppCtx, rt: ShapeRuntime) -> Any:
    """The batch's own runner: the compute shape's config (the same user endpoint, so the same confirmed block) on an
    Executor of its own, whose task group the service mints at its first submit and whose results nobody else
    consumes (S1). A COPY of the config: the shape's own changes with the next confirmation (a fresh `hpcb_block`)."""
    eid = app.state.endpoint_id
    ceiling = _task_ceiling_s(rt.user_endpoint_config)
    uec = copy.deepcopy(facility_uep(app).dispatch_uec(rt.user_endpoint_config))
    return app.runner_factory(eid, user_endpoint_config=uec, walltime=ceiling, timeout=5.0)


def _runner_for_block(app: AppCtx, run: _Run, rt: ShapeRuntime) -> Any:
    """The batch's runner for the block the shape is confirmed for NOW: a new one when the shape's config changed (a
    new confirmation's fresh `hpcb_block` is a new user endpoint — tasks sent with the old config would go to the
    reaped block's user endpoint, live 2026-10-31). The old one is kept until its tasks out have settled."""
    h = uec_hash(rt)
    if run.runner is None or run.runner_hash != h:
        if run.runner is not None:
            run.old_runners.append(run.runner)
        run.runner, run.runner_hash = _batch_runner(app, rt), h
    return run.runner


def _close_old_runners(run: _Run) -> None:
    if run.futures or not run.old_runners:
        return
    for r in run.old_runners:
        try:
            r.close()
        except Exception:  # noqa: BLE001
            pass
    run.old_runners.clear()


def _counts(led: Ledger, bid: str) -> dict[str, int]:
    return led.counts(bid)


def _held(c: dict[str, int]) -> int:
    return sum(c.get(s, 0) for s in HOLDING)


def _out_now(c: dict[str, int]) -> int:
    """Tasks that may still be running: in flight or with a submit of unknown fate (a presumed one does not hold a
    stop, as today on a MEP)."""
    return c.get("in_flight", 0) + c.get("submit_unknown", 0)


# ---- pausing ---------------------------------------------------------------------------------------------------------

def _yes_too(reason: str) -> str:
    """What a batch waiting for its size says when the user's yes is owed as well (`needs_yes`)."""
    return f" — and it waits for the user's yes too: {reason}"


def pause(app: AppCtx, bid: str, reason: str) -> None:
    """Admission stops until the user's yes (needs_confirmation). A batch whose size is still owed (needs_sizing, or
    the ledger's `size_owed`) stays at needs_sizing — a reap, a wrong-block refusal, a drain or a restart never turns
    it into a plain yes, which would resume it at the size that was the problem (review R2-B) — and owes the yes too
    (`needs_yes`, with this reason): its resize then moves it to needs_confirmation, never straight to admitting."""
    led = ledger_of(app)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        return
    if b["state"] == "needs_sizing" or b.get("size_owed"):
        old = b.get("needs_yes")
        base = str(b["pause_reason"] or "")
        if old and base.endswith(_yes_too(old)):
            base = base[: -len(_yes_too(old))]
        if old != reason or b["state"] != "needs_sizing":
            led.update_batch(bid, state="needs_sizing", needs_yes=reason, pause_reason=base + _yes_too(reason))
            led.event(bid, "batch.pause", {"reason": reason, "sizing": True})
            journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    elif b["state"] != "needs_confirmation" or b["pause_reason"] != reason:
        led.update_batch(bid, state="needs_confirmation", pause_reason=reason)
        led.event(bid, "batch.pause", {"reason": reason})
        journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    run = app.batches.get(bid)
    if run is not None:
        run.next_block = False   # any pause withdraws the user's yes for the next block: it is asked for again
        run.wake.set()


def pause_all(app: AppCtx, reason: str) -> list[str]:
    """Pause every batch this process admits for (stop_endpoint, before anything is released — callers hold
    app.lock). Returns their ids."""
    out = []
    for bid in list(app.batches):
        try:
            if ledger_of(app).batch(bid)["state"] == "admitting":
                pause(app, bid, reason)
                out.append(bid)
        except LedgerBusy:
            raise   # never a skipped pause: nothing may be released while a batch still admits (RV4 F3)
        except LedgerError:
            continue
    return out


def retire_all(app: AppCtx, rt: ShapeRuntime | None, why: str) -> None:
    """Retire the block config of every batch this process runs on `rt` (a stop released it, a reap found it gone)."""
    if rt is None or app.state.endpoint_id is None or not app.batches:
        return
    try:
        ledger_of(app).retire(app.state.endpoint_id, uec_hash(rt), why=why)
    except LedgerBusy:
        raise   # never a skipped retire: a released block's config must admit nothing more (RV4 F3)
    except LedgerError:
        pass


def in_flight_note(app: AppCtx, *, then: str = "call stop_endpoint again", paused: bool = True) -> str | None:
    """What of the batches this process runs holds the compute block, and how to end it — for stop_endpoint's busy
    refusal, and a block switch's (`then`: what to do once they are done; `paused`: whether the caller paused their
    admission, as a stop does). None when nothing does. The ledger's batches on this endpoint count too, not only this
    process's: tasks a killed server sent run on (status(id) collects them here), and releasing the block under them
    would have the endpoint relaunch one for them."""
    parts = []
    for bid in _ledger_batch_ids(app):
        run = app.batches.get(bid)
        try:
            c = _counts(ledger_of(app), bid)
        except LedgerError:
            continue
        out = c.get("in_flight", 0)   # the ledger's: a presumed-lost row keeps its future, never the stop
        if out:
            mine = "" if run is not None else " (sent by an earlier hpc-bridge server: status first collects them here)"
            held = (f" (admission is now paused; {c.get('backlog', 0)} row(s) wait in its backlog)" if paused else
                    f" ({c.get('backlog', 0)} row(s) wait in its backlog)")
            parts.append(f"{bid} has {out} task(s) in flight on the block{mine}{held} — end them with "
                         f"cancel('{bid}', 'abort'), or wait for them (status('{bid}', wait_s=60)) and then {then}")
    return "; ".join(parts) or None


def at_work(app: AppCtx) -> list[str]:
    """The batches on this facility's block that admit rows or have some out, for an answer to show: none where the
    ledger will not open now."""
    if (led := ledger_if_it_opens(app)) is None:
        return []
    out = []
    for bid in _ledger_batch_ids(app):
        try:
            if led.batch(bid)["state"] == "admitting" or _counts(led, bid).get("in_flight", 0):
                out.append(bid)
        except LedgerError:
            continue
    return out


def _ledger_batch_ids(app: AppCtx) -> list[str]:
    ids = list(app.batches)
    if app.state.endpoint_id is not None:
        try:
            ids += [b["id"] for b in ledger_of(app).batches(endpoint_id=app.state.endpoint_id, states=ACTIVE_STATES)
                    if b["id"] not in app.batches and not b.get("campaign_id")]   # a campaign's: its own stop
        except LedgerError:
            pass
    return ids


def unknown_note(app: AppCtx) -> str | None:
    """The batches with a submit of unknown fate: its POST may have reached the service — in a task group the client
    never learnt — so the task may be queued, and the endpoint can start a block to run it. A row holds the stop from
    its failure until evidence says where the task could run (`_unknown_evidence`: on SSH, its config retired and its
    user endpoint gone with nothing queued) or its copy's result came back; absence from the groups we know is no
    evidence. A stop is never `down` while one holds it — this names them. None when there is none."""
    parts = []
    ssh = facility_caps(app).can_meter_scheduler
    for bid in _ledger_batch_ids(app):
        try:
            rows = ledger_of(app).unknown_holding(bid)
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
    for bid, run in app.batches.items():
        if run.rt is rt and run.futures and (run.workers_seen or workers_of(rt) or 1) <= 1:
            return (f"The block has one worker and {bid}'s task holds it: this command waits behind the batch's "
                    f"current task (cancel('{bid}', 'drain') stops further batch tasks).")
    return None


# ---- the run_batch / status / cancel seams ---------------------------------------------------------------------------

# ensure_up(app, confirm_spend, size=None): the compute block's spend floor (core._batch_ensure_up); `size` a block
# derived from a batch's rows (sizing.DerivedBlock), asked for in the same call
EnsureUp = Callable[..., Awaitable[EndpointStatus]]


def refused(reason: str, *, bid: str | None = None, notice: str | None = None) -> BatchStatus:
    return BatchStatus(batch_id=bid, phase="refused", reason=reason,
                       notice=f"Nothing was recorded or started: {reason}" + (f" {notice}" if notice else ""))


# ---- batch row sizing: the arguments, the facts, the size ------------------------------------------------------------

_SIZE_MAX = 100_000


def _sizing_args(cores: Any, memory_gb: Any, gpus: Any, concurrency: Any, pin: Any, pilot: Any) -> str | None:
    """Why run_batch's sizing arguments are refused (named), or None."""
    for name, v, low in (("cores", cores, 1), ("gpus", gpus, 0), ("concurrency", concurrency, 1)):
        if v is None:
            continue
        if isinstance(v, bool) or not isinstance(v, int):
            return f"{name}={v!r} is not a whole number"
        if not low <= v <= _SIZE_MAX:
            return f"{name}={v!r}: from {low} to {_SIZE_MAX}"
    from .resources import MIN_MEMORY_GB

    if memory_gb is not None and (isinstance(memory_gb, bool) or not isinstance(memory_gb, int | float)
                                  or not MIN_MEMORY_GB <= float(memory_gb) <= _SIZE_MAX):
        return f"memory_gb={memory_gb!r}: GB per row, a number above 0 (at least 1 MB)"
    if not isinstance(pin, bool):
        return f"pin={pin!r}: true or false"
    if isinstance(pilot, bool) or not isinstance(pilot, int) or pilot not in (0, 1, 2):
        return f"pilot={pilot!r}: 0, or 1 or 2 rows to run first"
    return None


def _asked(cores: int | None, memory_gb: float | None, gpus: int | None, concurrency: int | None,
           pin: bool) -> sz.Sizing | None:
    """The size the call gives its rows, or None when it gives none."""
    if cores is None and memory_gb is None and gpus is None and concurrency is None:
        return None
    return sz.Sizing(cores=cores or 1, memory_mb=round(float(memory_gb) * 1024) if memory_gb is not None else None,
                     gpus=gpus or 0, concurrency=concurrency, pin=pin)


def _partition_shape(app: AppCtx) -> Any:
    """What discovery or the registry says of the session's compute partition (models.PartitionShape), or None."""
    from . import resources

    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    parts = facility_meta(app).partitions or facility_ssh(app).profile_partitions
    return resources.shape_of(parts, uec.get("partition"))


def _fixed_workers(app: AppCtx) -> int | None:
    """A facility endpoint's own worker count where its template fixes it (Delta 4, Anvil 128), else None."""
    if facility_caps(app).owns_template:
        return None
    value = facility_uep(app).template_value
    try:
        w = value("max_workers_per_node") if value is not None else None
    except Exception:  # noqa: BLE001 - an unread template fixes nothing we know of
        return None
    return w if isinstance(w, int) and not isinstance(w, bool) and w > 0 else None


def _gb(mb: float | None) -> float | None:
    return None if mb is None else round(mb / 1024, 2)


def facts_of(measure: sz.BlockMeasure | None, shape: Any = None, *, workers_fixed: int | None = None) -> BlockFacts:
    """What a block is (measured), or what one node of its partition would be (the registry's or discovery's)."""
    if measure is not None:
        return BlockFacts(
            source="measured", cpus=measure.cpus, physical_cores=measure.physical_cores,
            threads_per_core=measure.threads_per_core, memory_gb=_gb(measure.mem_limit_mb),
            idle_memory_gb=_gb(measure.idle_mb), gpus=len(measure.gpu_ids), gpu_kind=measure.gpu_kind,
            workers=measure.workers, workers_fixed=workers_fixed is not None, nodes=measure.nodes,
            limits={"cpus_source": measure.cpus_source, "memory_source": measure.mem_source,
                    "rows_per_node": sz.WIDTH_CAP},
            candidates=[SizingCandidate(**c) for c in sz.candidates(
                measure.cpus, _gb(measure.avail_mb), len(measure.gpu_ids),
                workers_fixed=measure.workers if workers_fixed is not None else None)])
    if shape is None:
        return BlockFacts(source="unknown", workers=workers_fixed, workers_fixed=workers_fixed is not None,
                          limits={"rows_per_node": sz.WIDTH_CAP})
    gpus = shape.node_gpus
    limits = {k: v for k, v in (("partition", shape.name), ("kind", shape.kind),
                                ("max_cores_per_job", shape.max_cores_per_job),
                                ("max_cores_per_node", shape.max_cores_per_node),
                                ("max_nodes_per_job", shape.max_nodes_per_job),
                                ("mem_per_core_mb", shape.mem_per_core_mb), ("rows_per_node", sz.WIDTH_CAP))
              if v is not None}
    return BlockFacts(source="partition", cpus=shape.cores, memory_gb=shape.memory_gb, gpus=gpus,
                      workers=workers_fixed, workers_fixed=workers_fixed is not None, limits=limits,
                      candidates=[SizingCandidate(**c) for c in sz.candidates(shape.cores, shape.memory_gb, gpus,
                                                                              workers_fixed=workers_fixed)])


def _sizing_model(s: sz.Sizing | None, *, f: sz.Fit | None = None, defaulted: list[str] | None = None,
                  missing: list[str] | None = None, derived: bool = False) -> BatchSizing:
    mem = f.memory_mb if f is not None and f.memory_mb else (s.memory_mb if s is not None else None)
    return BatchSizing(cores=s.cores if s is not None else None, memory_gb=_gb(mem),
                       gpus=s.gpus if s is not None else None, concurrency=s.concurrency if s is not None else None,
                       pin=s.pin if s is not None else True, slots=f.slots if f is not None else None,
                       bound_by=f.bound_by if f is not None else None, defaulted=list(defaulted or []),
                       missing=list(missing or []), derived=derived)


_HOW_TO_SIZE = ("Size the rows the sbatch way: cores= (CPUs per row, as -c counts them), memory_gb= (per row; a row is "
                "killed at it), gpus= (per row) and concurrency= (at most this many rows at once, as --array=…%N). "
                "`facts` says what the block is (or one node of its partition) and how many rows each size fits — ask "
                "the user in those terms. With no block confirmed, the sized call quotes the block derived from the "
                "rows (its terms, nothing started); then, with the user's yes to those terms, the same call with "
                "confirm_spend=True starts it. Not sure of the size? pilot=1 runs one row alone with the whole block "
                "and proposes cores and memory from what it used.")


def _needs_sizing(*, rows: int, missing: list[str], reason: str, facts: BlockFacts | None = None,
                  sizing: sz.Sizing | None = None, bid: str | None = None, recorded: bool = False) -> BatchStatus:
    lead = "" if recorded else "Nothing was recorded or started. "
    return BatchStatus(batch_id=bid, phase="needs_sizing", tasks=rows, reason=reason, facts=facts,
                       sizing=_sizing_model(sizing, missing=missing), notice=f"{lead}{reason}. {_HOW_TO_SIZE}")


def _would_need(s: sz.Sizing) -> str:
    """The block a sized batch would need, said for the notice (derived as size first would)."""
    n = s.concurrency or 1
    try:
        d = sz.derive_block(dataclasses.replace(s, concurrency=min(n, sz.WIDTH_CAP)))
    except sz.SizingRefusal as exc:
        return str(exc)
    mem = resources.memory_words(d.memory_gb) if d.memory_gb else "the node's memory"
    return (f"{n} row(s) at once of {s.cores} CPU(s) would need a block of {d.cores} CPUs and {mem}"
            + (f" and {d.gpus} GPU(s)" if d.gpus else "") + " — a different block, which needs the user's yes "
            "(stop_endpoint, then run_batch with this size asks for it; or ensure_endpoint_up(cores=…, memory_gb=…))")


def _is_derived(block: Any, derived: sz.DerivedBlock) -> bool:
    """The terms are the derived block: a whole node where it is one, else its cores per node (a size the facility
    refused leaves the terms on the block before it) — the cores asked, where its memory raised them to its per-core
    share (`BlockTerms.cores_asked`: the Anvil live test of 2026-11-10)."""
    if block is None:
        return False
    if derived.whole_node:
        return block.whole_node is True
    asked = block.cores_asked if block.cores_asked is not None else block.cores_per_node
    return asked == derived.cores


def _multi_node(rt: ShapeRuntime, measure: sz.BlockMeasure | None) -> str | None:
    nodes = rt.user_endpoint_config.get("nodes_per_block")
    try:
        n = int(nodes) if nodes is not None else 1
    except (TypeError, ValueError):
        n = 1
    if measure is not None and (measure.nodes or 1) > n:
        n = int(measure.nodes or 1)
    if n > 1:
        return (f"this block has {n} nodes, and a batch runs only on its first node (one worker pool there): its "
                "other nodes would bill and run nothing")
    return None


_MULTI_NODE_NOTE = ("A batch over several nodes is phase 3's campaign pools (not built yet): for now ask for a 1-node "
                    "block (ensure_endpoint_up(nodes=1)), or run the rows with srun from one shell on this block.")


def new_id() -> str:
    return "batch-" + secrets.token_hex(6)


def _home_warning(results_dir: str | None) -> str:
    if results_dir and row_engine.under_home(results_dir):
        return (f" The results directory {results_dir} is under $HOME: a full home breaks logins and the "
                "endpoint's own logs — on a facility with project or scratch space, pass results_dir= there.")
    return ""


async def batch_env(app: AppCtx, env: Any) -> tuple[dict[str, Any] | None, str, BatchStatus | None]:
    """Block environments: the batch's own env (given, else the session's), recorded with it — and its name the batch's
    own (review U8) — with a secret its rows' refusal nonces are made from (`_env_nonce`: a restarted server still
    believes only its own rows' refusals); a built one is built on the login node now (free) — admission waits for it
    — and never changes the block. What its answer says of it is what the session's would (review S14). Returns (the
    record or None, what to say of it, a refusal or None)."""
    record: dict[str, Any] | None = None
    env_said = ""
    env_mod.refresh(app)   # a pending env built meanwhile is the session's now (review R2-S11)
    try:
        espec = env_mod.parse(env) if env is not None else app.env_spec
        if espec is not None and espec.kind != "none":
            env_mod.delivery(espec, access=env_mod.access_of(app), client_python=env_mod.default_python())
            if espec.kind == "requirements":
                k = await env_mod.ensure_built(app, espec)
                if k.info.state == "failed":
                    return None, "", refused(f"the batch's env {k.key} is not there — "
                                              f"{env_mod.failed_words(k.info, k.fault)} Nothing was recorded")
                env_said = env_mod.built_notice(app, env_mod.info_for(k, espec.name)).strip()
            record = {**env_mod.record(app, espec), "nonce_key": secrets.token_hex(16)}
    except env_mod.EnvRefusal as exc:
        return None, "", refused(str(exc))
    return record, env_said, None


async def run_batch(app: AppCtx, *, ensure_up: EnsureUp, command: str | None = None, rows: list[Any] | None = None,
                    task_walltime_s: float | None = None, results_dir: str | None = None, session_id: str = "default",
                    shape: str = "compute", idempotent: bool = False, confirm_spend: bool = False,
                    batch_id: str | None = None, cores: int | None = None, memory_gb: float | None = None,
                    gpus: int | None = None, concurrency: int | None = None, pin: bool | None = None,
                    pilot: int = 0, env: Any = None, campaign_id: str | None = None,
                    agent_id: str = "") -> BatchStatus:
    if shape != "compute":
        return refused(f"run_batch runs on the compute block (shape='compute'); shape {shape!r} is not served")
    try:
        session_shell.Session(session_id, app.scratch_root)
        row_engine.wrapper_code()   # the row wrapper's file: missing, refused here, before a record or a block
    except (ValueError, RuntimeError) as exc:
        return refused(str(exc))
    if (why := _sizing_args(cores, memory_gb, gpus, concurrency, True if pin is None else pin, pilot)) is not None:
        return refused(why)
    if campaign_id is not None:   # batch phase 3a: the rows go to the campaign's own pool (hpc_bridge.pool)
        from . import pool

        if batch_id is not None:
            return refused("run_batch takes a new batch's rows with campaign_id=, never batch_id= with it",
                            bid=batch_id)
        sized_ = any(v is not None for v in (cores, memory_gb, gpus, concurrency, pin)) or bool(pilot)
        return await pool.run_into(app, campaign_id, command=command, rows=rows, task_walltime_s=task_walltime_s,
                                   results_dir=results_dir, session_id=session_id, idempotent=idempotent, env=env,
                                   sized=sized_, agent_id=agent_id, confirm_spend=confirm_spend)
    if batch_id is not None and env is not None:   # never silently ignored (review U7)
        return refused(f"a batch's env is fixed when it starts: run_batch(batch_id={batch_id!r}, env=…) cannot change "
                        "it — cancel this batch and run a new one with the env", bid=batch_id)
    if batch_id is not None:   # a resize names only what it changes (review F4): the rest of the stored size stands
        named = {k: v for k, v in (("cores", cores), ("memory_gb", memory_gb), ("gpus", gpus),
                                   ("concurrency", concurrency), ("pin", pin)) if v is not None}
        return await _resume(app, batch_id, ensure_up=ensure_up, confirm_spend=confirm_spend, resize=named or None)
    pin = True if pin is None else pin
    asked = _asked(cores, memory_gb, gpus, concurrency, pin)
    try:
        command, rows, wall, _names = row_engine.validate(command, rows, task_walltime_s)
    except row_engine.BatchRefusal as exc:
        return refused(str(exc))
    if results_dir is not None and not row_engine.RESULTS_DIR_RE.match(results_dir):
        return refused(f"results_dir {results_dir!r} is not a plain absolute path (or one under $HOME / ~)")
    env_record, env_said, env_refusal = await batch_env(app, env)
    if env_refusal is not None:
        return env_refusal
    pre = app.shapes.get("compute")
    approved = pre is not None and pre.spend_confirmed and pre.reap.why is None
    derived: sz.DerivedBlock | None = None
    if not approved and not pilot:
        # SIZE FIRST, the sbatch way: with no block, its size comes from the rows, before any spend question
        shape_ = _partition_shape(app)
        fixed = _fixed_workers(app)
        if asked is None:
            return _needs_sizing(rows=len(rows), missing=["cores", "memory_gb", "concurrency"],
                                 reason="no block is confirmed yet, and its size comes from the rows",
                                 facts=facts_of(None, shape_, workers_fixed=fixed))
        if not asked.concurrency:
            return _needs_sizing(rows=len(rows), missing=["concurrency"], sizing=asked,
                                 reason="a block derived from the rows needs a concurrency: how many rows at once",
                                 facts=facts_of(None, shape_, workers_fixed=fixed))
        try:
            derived = sz.derive_block(asked, shape=shape_, workers_fixed=fixed,
                                      whole_gb=facility_caps(app).whole_gb_memory)
        except sz.SizingRefusal as exc:
            return refused(str(exc))
    # a yes starts a block derived from the rows only when an answer of this process quoted exactly it (review round
    # 2: an agent's FIRST call, with the yes the user gave to the session's default terms, had started a derived block
    # no answer named — smaller there; 8 cores × 8 at once is 65 CPUs): otherwise this call quotes it, starting nothing.
    # Exactly it: on this facility, endpoint, partition and account too (`_quote_key`, review round 3)
    unseen = derived is not None and confirm_spend and _quote_key(app, derived) not in app.batch_quoted
    st = await ensure_up(app, confirm_spend and not unseen, size=derived)
    if (derived is not None and st.status in ("needs_confirmation", "needs_account")
            and not _is_derived(st.block, derived)):
        # the facility would not take the derived size (a partition's caps, a facility template that renders none
        # of it): its own refusal, never a spend question about another block — nor one the yes could not answer
        return refused("the block derived from the rows cannot be asked for here", notice=st.notice)
    if st.status in ("needs_confirmation", "needs_account"):
        out = BatchStatus(phase=st.status, tasks=len(rows), block=st.block,
                          reason="the compute block's spend is not confirmed" if st.status == "needs_confirmation"
                          else "the facility needs an allocation account for the block",
                          notice=f"{st.notice or ''} Nothing was recorded: once the user confirms, call run_batch "
                                 "again (with confirm_spend=True, or after ensure_endpoint_up(confirm_spend=True)).")
        if derived is not None and asked is not None:
            words = derived.words(asked)
            if out.block is not None:
                out.block.derived_from = words
                app.batch_quoted.add(_quote_key(app, derived))   # these terms are now shown: the next yes starts them
            fixed = _fixed_workers(app)
            out.sizing = _sizing_model(asked, derived=True)
            out.sizing.slots = asked.concurrency
            mem = resources.memory_words(derived.memory_gb) if derived.memory_gb else "the node's memory"
            unsaid = (" This yes was for a block no answer had shown yet, so nothing started: these are its terms — "
                      "with the user's yes to THEM, send the same call again (confirm_spend=True)." if unseen else "")
            b0 = out.block
            held = b0.cores_per_node if b0 is not None and b0.cores_asked == derived.cores else None
            cpus = (f"{derived.cores} CPUs — raised to {held}, its memory's per-core share (the terms below say it)"
                    if held and held > derived.cores else f"{derived.cores} CPUs")
            out.notice = (f"The block derived from the batch: {words} = {cpus}, {mem}"
                          + (f", {derived.gpus} GPU(s)" if derived.gpus else "") + ", one node, "
                          + (f"{derived.workers} workers ({derived.workers - 1} rows at once and one for interactive "
                             "commands)" if derived.workers else
                             f"the facility's own {fixed} workers per node" if fixed else
                             "the facility's own workers per node (measured once it runs)")
                          + f".{unsaid} {out.notice}")
            b = out.block
            if b is not None and b.whole_node and b.cores_per_node:
                fits = min((b.cores_per_node - 1) // asked.cores, sz.WIDTH_CAP)
                out.notice = (f"This partition hands out whole nodes only: the block is a whole node "
                              f"({b.cores_per_node} CPUs) and bills as one — up to {fits} rows of {asked.cores} CPUs "
                              f"would fit it at once (concurrency={fits}), not only the {asked.concurrency} asked. "
                              + out.notice)
        elif pilot:
            out.notice = (f"A pilot of {pilot} row(s) runs alone on this block — the partition's proposed size, said "
                          f"in the terms above — then {_pilot_then(pilot, len(rows))}. {out.notice}")
        return out
    rt = app.shapes.get("compute")
    if st.status not in ("up", "provisioning") or rt is None or app.state.endpoint_id is None:
        return refused(f"the compute block is not available ({st.status}): {st.notice or ''}".strip())
    if hold := warmth.held_block(rt):   # #212: nothing is sent to a held block, so no row of it would ever run
        return refused(f"{hold}, so no row would run on it.", notice=st.notice)
    block_wall = _parse_hhmmss(rt.user_endpoint_config.get("walltime"))
    if block_wall and wall > block_wall - MARGIN_S:
        fits = int(block_wall - MARGIN_S)
        return refused(f"task_walltime_s {wall:g} s does not fit the block: its walltime is {int(block_wall)} s, and "
                        f"a task needs task_walltime_s + {MARGIN_S:g} s of it left to be admitted, so this batch would "
                        f"never start a row. Ask the user for a longer block (ensure_endpoint_up's walltime=), or rows "
                        f"of at most {fits} s.")
    measure = measure_of(app, rt)
    if (why := _multi_node(rt, measure)) is not None:
        return refused(why, notice=_MULTI_NODE_NOTE)
    # the rows' size on an approved block: what the call gave, checked against what the block MEASURED; none given
    # on a CPU-only block: 1 CPU each, pinned, the block's share of memory, as many as fit (said so); a GPU block asks
    defaulted: list[str] = []
    sized = asked
    if asked is None and not pilot:
        if measure is not None and measure.gpu_ids:
            return _needs_sizing(rows=len(rows), missing=["cores", "gpus", "memory_gb"],
                                 reason=f"this block has {len(measure.gpu_ids)} GPU(s): say how many each row takes "
                                        "(gpus=0 for none), and its cores and memory",
                                 facts=facts_of(measure, workers_fixed=_fixed_workers(app)))
        sized = sz.Sizing(cores=1, pin=pin)
        defaulted = ["cores", "memory_gb", "concurrency"]
    elif asked is None:
        sized = sz.Sizing(cores=1, pin=pin)
    elif asked.memory_mb is None:
        defaulted = ["memory_gb"]   # the block's share: a kill at it asks, as any default does
    assert sized is not None
    capped = ""
    memory_mb = sized.memory_mb
    if measure is not None and pilot and asked is not None:
        # the pilot runs with the whole block, but the rows it sizes must fit it at all (review F5c: a GPU pilot on a
        # block with fewer GPUs sat `admitting`, silent)
        f = sz.fit(measure, dataclasses.replace(asked, concurrency=None))
        if f.why_not:
            return refused(f.why_not, notice=_would_need(asked))
    if measure is not None and not pilot:
        f = sz.fit(measure, sized)
        if f.why_not:
            return refused(f.why_not, notice=_would_need(sized))
        memory_mb = f.memory_mb
        if sized.concurrency and f.slots < sized.concurrency:
            capped = (f" At most {f.slots} at once fit this block (bound by its {f.bound_by}), not the "
                      f"{sized.concurrency} asked: {_would_need(sized)}.")
    bid = new_id()
    rd = results_dir or f"{app.scratch_root.rstrip('/')}/batches"
    if not row_engine.RESULTS_DIR_RE.match(row_engine.batch_dir(rd, bid)):
        return refused(f"the default results directory {rd!r} cannot be used; pass results_dir=")
    led = ledger_of(app)
    # the block's config retired (a stop released it, a reap found it gone) is decided HERE, before anything is recorded
    # (review round 3: the batch was recorded on a block this call's yes had just built, then paused to ask for a
    # second yes while the block billed). The yes counts for the config, as ensure_endpoint_up's yes after a stop
    # starts a block on it and as a resume's yes takes it back; with no yes on the call, nothing is recorded and one
    # question is asked
    if (retired := led.retired(app.state.endpoint_id, uec_hash(rt))) is not None:
        if not confirm_spend:
            return BatchStatus(phase="needs_confirmation", tasks=len(rows), block=st.block,
                               reason="the block's config was retired",
                               notice=f"The block's config was retired ({retired}): a new batch runs on it only with "
                                      "the user's yes — the same call with confirm_spend=True. Nothing was recorded.")
        led.unretire(app.state.endpoint_id, uec_hash(rt))
    owner = owner_of(app)
    run = _Run(bid, rt, runner=_batch_runner(app, rt), runner_hash=uec_hash(rt), ensure_up=ensure_up)
    _note_block_from_canary(app, run, rt)
    cap = capacity_for(run.workers_seen or workers_of(rt))
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall, capacity=cap, results_dir=rd,
                  idempotent=idempotent, endpoint_id=app.state.endpoint_id, uec_hash=uec_hash(rt),
                  session_id=session_id, owner=owner, facility=facility_key(app),   # (the envelopes' key)
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], now=_now(),
                  cores=sized.cores, memory_mb=memory_mb, gpus=sized.gpus, concurrency=sized.concurrency,
                  pin=sized.pin, pilot=pilot, sized=asked is not None or bool(pilot), sizing_defaulted=defaulted,
                  env=env_record)
    if run.block_job:   # the block its first check saw, on the record (a restart's presumption counts from it)
        led.add_block_seen(bid, run.block_job)
    app.batches[bid] = run
    async with app.lock:
        admitted = _admit_locked(app, run)
    _start_loop(app, run)
    out = _status_of(app, bid, detail="summary", offset=0, limit=50)
    out.admitted = admitted
    out.block = st.block
    if out.block is not None and derived is not None and asked is not None:
        out.block.derived_from = derived.words(asked)
        if out.sizing is not None:
            out.sizing.derived = True
    dashed = row_engine.dash_rows(command, rows, _names)
    if dashed:
        shown = ", ".join(str(i) for i in dashed[:10]) + ("…" if len(dashed) > 10 else "")
        out.notice = ((out.notice or "") + f" Row(s) {shown} give a placeholder a value starting with '-': a command "
                      "may read it as an option. Put `--` before the placeholder (`rm -- {f}`), or give paths as "
                      "`./-name`.")
    s = out.sizing
    if pilot:
        how = f"a pilot first: {pilot} row(s) alone with the whole block, then {_pilot_then(pilot, len(rows))}"
    elif s is not None and s.slots is not None:
        how = (f"at most {s.slots} out at once ({s.cores} CPU{'s' if s.cores != 1 else ''}"
               + (f", {s.memory_gb:g} GB" if s.memory_gb else "") + (f", {s.gpus} GPU(s)" if s.gpus else "")
               + f" each{', pinned' if s.pin else ''}; bound by the block's {s.bound_by}, one worker kept for your "
               "interactive commands)")
    else:
        how = (f"at most {out.capacity} out at once (the block's workers less one kept for your interactive "
               "commands; the block's size is measured when its check answers)")
    if defaulted:
        how += (". Sized by default — 1 CPU per row, pinned, and the block's share of memory: a row that needs more "
                "threads runs slower, and one over its memory is stopped and the batch asks; pass cores= / "
                "memory_gb= to size the rows yourself")
    out.notice = (f"{bid}: {len(rows)} row(s) accepted; {admitted} admitted now, {how}.{capped} Results land in "
                  f"{row_engine.batch_dir(rd, bid)}. Follow "
                  f"it with status('{bid}', wait_s=60); stop it with cancel('{bid}'). " + (out.notice or "")).strip()
    if env_said:   # the batch's own built env, said as the session's would be (review S14)
        out.notice = f"{out.notice} The batch's env: {env_said}"
    return out


def _merged(b: dict[str, Any], named: dict[str, Any]) -> sz.Sizing:
    """A resize over the stored size: only what the call names changes (review F4: a resize of cores and memory had
    dropped the rows' GPUs, reset their cores, re-enabled the pin); memory, unnamed, is the block's share again (the
    default, as ruled — it was sized for the old rows). While a pilot runs, the batch row holds the WHOLE block's size:
    the user's own (`pilot_saved`) is what a resize merges over (review R2-A)."""
    base = json.loads(b.get("pilot_saved") or "null") or b
    return sz.Sizing(cores=int(named.get("cores", base.get("cores") or 1)),
                     memory_mb=round(float(named["memory_gb"]) * 1024) if "memory_gb" in named else None,
                     gpus=int(named.get("gpus", base.get("gpus") or 0)),
                     concurrency=named.get("concurrency", base.get("concurrency")),
                     pin=bool(named.get("pin", b.get("pin", 1))))


def _rederive(app: AppCtx, b: dict[str, Any], pre: ShapeRuntime | None) -> tuple[sz.DerivedBlock, sz.Sizing] | None:
    """A batch resumed with no block confirmed in this session (a server restart, a stop): when the user sized its rows
    with a concurrency, the block derived from them again (`sizing.derive_block`, as size first derives it) and that
    size — review G2: the yes had confirmed the new session's DEFAULT block, and the batch lost its own. None: the
    session's confirmed block serves (a reaped one keeps the batch's own config), or nothing to derive from (an unsized
    batch, a pilot, no concurrency)."""
    if pre is not None and pre.spend_confirmed:
        return None
    if not b.get("sized") or b.get("cores") is None:
        return None
    base = json.loads(b.get("pilot_saved") or "null") or b
    if not base.get("concurrency") or (b.get("pilot") and not b.get("pilot_saved")):
        return None
    defaulted = json.loads(b.get("sizing_defaulted") or "[]")
    s = sz.Sizing(cores=int(base.get("cores") or 1),
                  memory_mb=None if "memory_gb" in defaulted else base.get("memory_mb"),
                  gpus=int(base.get("gpus") or 0), concurrency=int(base["concurrency"]), pin=bool(b.get("pin", 1)))
    try:
        return sz.derive_block(s, shape=_partition_shape(app), workers_fixed=_fixed_workers(app),
                               whole_gb=facility_caps(app).whole_gb_memory), s
    except sz.SizingRefusal:
        return None


def _pilot_then(pilot: int, rows: int) -> str:
    """What a pilot's batch does once its pilot rows ran (review round 2's addendum: a pilot of every row had been said
    to stop for a size, and ran to `done` with no proposal)."""
    if pilot >= rows:
        return ("the batch runs to its end (the pilot is every row): its result reports each row's use (peak_rss_mb, "
                "cpu_s, wall_s) and the size that use suggests (`proposal`) — a size for the next batch")
    return "it stops at needs_sizing with a size proposed from what they used"


def _pilot_done_proposal(app: AppCtx, run: _Run, b: dict[str, Any]) -> None:
    """A pilot batch that ran to its end with its pilot never closed (the pilot was every row): the user's own size
    restored, and the size its rows' use suggests recorded as its `proposal` — the done answer carries it, as a pilot's
    pause does (sizing.pilot_proposal)."""
    led = ledger_of(app)
    bid = run.batch_id
    saved = json.loads(b.get("pilot_saved") or "null")
    if saved:
        _restore_pilot(led, bid, saved)
    measure = measure_of(app, run.rt, run)
    ran = [t for t in led.tasks(bid, states=TERMINAL) if int(t.get("attempt") or 0) > 0]
    if measure is None or not ran:
        return
    p = sz.pilot_proposal([_use_of(t) for t in ran], measure, gpus=int((saved or b).get("gpus") or 0))
    led.update_batch(bid, proposal=json.dumps({"cores": p.cores, "memory_gb": p.memory_gb, "gpus": p.gpus,
                                               "concurrency": p.concurrency, "evidence": p.evidence}, default=str))


def _derived_key(d: sz.DerivedBlock) -> tuple[Any, ...]:
    """A derived block's size, comparable (`_quote_key`)."""
    return (d.cores, d.memory_gb, d.gpus, d.workers, d.nodes, d.whole_node)


def _quote_key(app: AppCtx, d: sz.DerivedBlock) -> tuple[Any, ...]:
    """The terms a yes to a derived block would start it on, comparable: the facility and the endpoint bound, the
    partition and account the block goes out with, and its size — what an answer quoted is what a yes starts
    (`AppCtx.batch_quoted`). Review round 3: keyed by the size alone, a quote outlived its facility, account and
    partition (a yes after a re-bind started 65 CPUs on another account that no answer of that binding had named)."""
    rt = app.shapes.get("compute")
    uec = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, "compute")
    return (app.machine or facility_meta(app).name, app.state.endpoint_id, uec.get("partition"),
            uec.get("account"), *_derived_key(d))


async def _resume(app: AppCtx, bid: str, *, ensure_up: EnsureUp, confirm_spend: bool,
                  resize: dict[str, Any] | None = None) -> BatchStatus:
    if not _ID.match(bid):
        return refused(f"{bid!r} is not a batch id (batch-<12 hex>)", bid=bid)
    led = ledger_of(app)
    if not led.has_batch(bid):
        return refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: a campaign's batch resumes with its campaign
        from . import pool

        return await pool.resume_batch(app, bid, confirm_spend=confirm_spend)
    owner = owner_of(app)
    if bid not in app.batches:
        if (why := _elsewhere(app, bid)) is not None:
            return refused(why, bid=bid)
        # a batch this process does not run: taken over as a restart's is (`_adopt`) — one that was admitting is paused
        # first, so only the user's yes (confirm_spend) resumes it (rule 4: its spend lived in the dead process)
        if _adopt(app, bid) is None:
            lease = led.holder(bid)
            return refused(f"{bid} is held by another hpc-bridge server ({lease.holder}, heartbeat "
                            f"{int(_now() - lease.heartbeat)} s ago): only that server admits for it. "
                            f"status('{bid}') reads it from here.", bid=bid)
    elif not led.take_lease(bid, owner, now=_now()).ok:
        _let_go(app, bid)
        return refused(f"{bid} is held by another hpc-bridge server now: status('{bid}') reads it from here.", bid=bid)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        if resize:   # never ignored without a word (review round 3: a done pilot names "a size for the next batch")
            sizes = ", ".join(f"{k}={v}" for k, v in resize.items())
            return refused(f"{bid} is {b['state']}: it has no rows left to run, so a size changes nothing there — "
                            f"start a new batch with it: run_batch(command=…, rows=…, {sizes})", bid=bid)
        return _status_of(app, bid)
    if (rec := env_rec(b)) is not None:
        if rec.get("unbuildable"):   # never another yes that cannot work (review S1): only another env mends it
            return refused(f"{bid}'s env cannot be used ({rec['unbuildable']}): a yes cannot mend it — the user must "
                            f"change the env: cancel('{bid}', 'abort'), then run the batch again with a working env",
                            bid=bid)
        if confirm_spend and env_mod.record_state(app, rec) == "failed" and env_mod.rebuild_record(app, rec):
            # the user's yes after a failed rebuild tries it ONCE more (review S1); a second failure is final
            led.update_batch(bid, env=json.dumps({**rec, "retried": True}))
            b = led.batch(bid)
    pre = app.shapes.get("compute")
    if resize is not None:
        # the rows' new size, for the backlog (rows out keep what they hold) — merged over the stored one, checked
        # against the block as measured, and recorded BEFORE any spend question: it changes no block (review F8: an
        # unconfirmed block's question had dropped it)
        merged = _merged(b, resize)
        m = measure_of(app, pre, app.batches.get(bid))
        if m is not None and pre is not None:
            if (why := _multi_node(pre, m)) is not None:
                return refused(why, bid=bid, notice=_MULTI_NODE_NOTE)
            f = sz.fit(m, merged)
            if f.why_not:
                return refused(f.why_not, bid=bid, notice=_would_need(merged))
        led.update_batch(bid, cores=merged.cores, memory_mb=merged.memory_mb, gpus=merged.gpus,
                         concurrency=merged.concurrency, pin=int(merged.pin), sized=1, pilot=0, proposal=None,
                         pilot_saved=None, size_owed=0,
                         sizing_defaulted=json.dumps(["memory_gb"] if merged.memory_mb is None else []))
        b = led.batch(bid)
    # the size still owed is the LEDGER's — the sizing pause's flag, its pending proposal — never the state alone: a
    # pause that had overwritten needs_sizing let a yes resume the rows at the size that was the problem (review R2-B)
    sizing_wanted = resize is None and (b["state"] == "needs_sizing" or bool(b.get("size_owed"))
                                        or bool(b.get("proposal")))
    # the yes is owed when the block is not confirmed, or when the batch's own record says so (a pause while it waited
    # for its size, a restart's adoption: `needs_yes`) — this process may have confirmed its block for other work
    unconfirmed = pre is None or not pre.spend_confirmed or pre.reap.why is not None or bool(b.get("needs_yes"))
    resumes = False
    if resize is not None and b["state"] == "needs_sizing":
        # the size is in: out of needs_sizing NOW, before the block is asked for (review R2-J: a block that did not
        # answer as up left it there, and the yes then asked for the size again) — what is left is the yes, or nothing
        yes = b.get("needs_yes")
        why = (f"its rows' size is recorded; the block needs the user's yes — {yes}" if yes else
               "its rows' size is recorded; the block needs the user's yes" if unconfirmed else
               "its rows' size is recorded, but the block did not answer as up when it was: "
               f"run_batch(batch_id='{bid}', confirm_spend=True) resumes it")
        led.update_batch(bid, state="needs_confirmation", pause_reason=why, needs_yes=None)
        led.event(bid, "batch.pause", {"reason": why})
        resumes = not unconfirmed   # a size that fits the confirmed block needs no new yes
        b = led.batch(bid)
    if sizing_wanted and not confirm_spend:
        out = _status_of(app, bid)
        # never the size and the yes in one call where the block is not confirmed: the size first — its answer quotes
        # the block it needs — then the user's yes for THAT block (review round 1: the one-call form started a block no
        # answer had shown)
        both = (f"its size first, {_resize_call(bid, int(b.get('gpus') or 0))} — the answer quotes the block it needs —"
                f" then the user's yes for that block: run_batch(batch_id='{bid}', confirm_spend=True)" if unconfirmed
                else _resize_call(bid, int(b.get("gpus") or 0)))
        out.notice = (f"{bid} waits for its rows' size ({b['pause_reason']}): {both}. " + (out.notice or "")).strip()
        return out
    # its block gone (no block confirmed in this session: a server restart, a stop), a batch whose rows the user sized
    # asks for the block derived from them again, as size first did — never the session's default (review G2)
    again = _rederive(app, b, pre)
    derived, sized_as = again if again is not None else (None, None)
    quoted = derived is not None and _quote_key(app, derived) in app.batch_quoted
    asked_yes = not confirm_spend and b["state"] == "needs_confirmation" and not resumes
    if derived is not None and sized_as is not None and (asked_yes or (confirm_spend and not quoted)):
        # the yes is asked for THAT block: its terms first, and a yes starts only a block an answer of this process
        # showed (review round 1: after a restart, a new size and the yes in one call had started a 65-CPU block
        # nobody saw) — a yes for another, or for none shown, is answered with the terms
        st0 = await ensure_up(app, False, size=derived)
        if st0.block is None or not _is_derived(st0.block, derived):
            return refused("the block derived from the batch's rows cannot be asked for here", bid=bid,
                            notice=st0.notice)
        app.batch_quoted.add(_quote_key(app, derived))
        out = _status_of(app, bid)
        out.phase, out.block = "needs_confirmation", st0.block
        out.block.derived_from = derived.words(sized_as)
        kept = " Its new size is recorded." if resize is not None else ""
        unseen = (" This yes was for a block no answer had shown yet, so nothing started." if confirm_spend else "")
        out.notice = (f"{bid}'s block is gone; it resumes on the block derived from its rows again — "
                      f"{derived.words(sized_as)} (`block`: its terms) — once the user says yes to THAT block: "
                      f"run_batch(batch_id='{bid}', confirm_spend=True).{kept}{unseen} {st0.notice or ''}").strip()
        return out
    if asked_yes:
        out = _status_of(app, bid)
        kept = " Its new size is recorded." if resize is not None else ""
        out.notice = (f"{bid} is paused ({b['pause_reason']}); it resumes only on the user's yes: "
                      f"run_batch(batch_id='{bid}', confirm_spend=True).{kept} " + (out.notice or "")).strip()
        return out
    if (confirm_spend and pre is not None and pre.reap.why and b["state"] in ("needs_confirmation", "needs_sizing")
            and "reaped" in str(b["pause_reason"] or "")):
        # the batch's own pause already told the user the block was reaped (its reason names it): this yes is for
        # the new block, given knowing the old one is gone — the first call to find the reap was the batch's
        pre.reap.told = True
    st = await ensure_up(app, confirm_spend, size=derived)
    if derived is not None and st.status in ("needs_confirmation", "needs_account") and not _is_derived(st.block,
                                                                                                       derived):
        return refused("the block derived from the batch's rows cannot be asked for here", bid=bid,
                        notice=st.notice)
    if derived is not None and sized_as is not None and st.block is not None:
        st.block.derived_from = derived.words(sized_as)
    if st.status in ("needs_confirmation", "needs_account"):
        if resumes:   # the block was confirmed when the size came, and is not now: the size is in, the yes is not
            pause(app, bid, "its rows' size is recorded; the block needs the user's yes")
        out = _status_of(app, bid)
        out.phase, out.block = st.status, st.block
        kept = (f" Its new size is recorded: run_batch(batch_id='{bid}', confirm_spend=True) resumes it once the user "
                "says yes." if resize is not None else "")
        out.notice = f"{st.notice or ''} {bid} stays paused until the block is confirmed.{kept}".strip()
        return out
    rt = app.shapes.get("compute")
    if st.status not in ("up", "provisioning") or rt is None or app.state.endpoint_id is None:
        out = _status_of(app, bid)
        out.notice = f"the compute block is not available ({st.status}): {st.notice or ''}".strip()
        return out
    if hold := warmth.held_block(rt):   # #212: a held block runs no row — paused, saying why
        pause(app, bid, hold)
        out = _status_of(app, bid)
        out.notice = f"{bid} is paused: {hold}. {st.notice or ''}".strip()
        return out
    if sizing_wanted:   # the yes came (the block is confirmed), but not the size: the batch still waits for it
        # the yes is given: what is owed now is the size alone (needs_sizing, whatever a pause had said)
        base, yes = str(b["pause_reason"] or ""), b.get("needs_yes")
        if yes and base.endswith(_yes_too(yes)):
            base = base[: -len(_yes_too(yes))]
        led.update_batch(bid, state="needs_sizing", pause_reason=base, needs_yes=None, size_owed=1)
        out = _status_of(app, bid)
        out.block = st.block
        out.notice = (f"The block is confirmed; {bid} still waits for its rows' size ({base}): "
                      f"{_resize_call(bid, int(b.get('gpus') or 0))}. " + (out.notice or "")).strip()
        return out
    h = uec_hash(rt)
    if confirm_spend:
        led.unretire(app.state.endpoint_id, h)   # the user's yes is consent to this block's config again
    run = app.batches.get(bid)
    if run is None or run.rt is not rt:
        old = run
        run = _Run(bid, rt, runner=_batch_runner(app, rt), runner_hash=uec_hash(rt))
        if old is not None:   # results of tasks sent on the old block still settle through their own futures
            run.futures, run.guards, run.sent_on = old.futures, old.guards, old.sent_on
            run.sent_block = old.sent_block
            run.sent_job, run.old_runners = old.sent_job, old.old_runners + ([old.runner] if old.runner else [])
            run.adopted = old.adopted   # rows a dead server queued are still reconciled after the resume
            run.old_uep, run.old_uep_until, run.old_uep_hash = old.old_uep, old.old_uep_until, old.old_uep_hash
            run.switched_left, run.relaunched = old.switched_left, old.relaunched
            if old.loop is not None and not old.loop.done():
                old.loop.cancel()
        app.batches[bid] = run
    run.ensure_up = ensure_up
    if run.block_end_at is None:   # never over what a result said since: a check can be older than that
        _note_block_from_canary(app, run, rt)
    led.update_batch(bid, state="admitting", pause_reason=None, uec_hash=h, endpoint_id=app.state.endpoint_id,
                     cancel_requested=None, needs_yes=None)
    led.event(bid, "batch.resume", {"by": str(owner)})
    journal({"event": "batch.resume", "batch_id": bid})
    wall = float(led.batch(bid)["task_walltime_s"])
    if confirm_spend and run.remaining() is not None and not admit_ok(run.remaining(), wall):
        run.next_block = True   # the block in front cannot take a row: the yes is for the next one
        receipt = await _maybe_switch(app, run)
        if receipt is not None:
            st = receipt
    async with app.lock:
        admitted = _admit_locked(app, run)
    _start_loop(app, run)
    out = _status_of(app, bid)
    out.admitted, out.block = admitted, st.block
    out.notice = f"{bid} resumed: {admitted} admitted now. " + (out.notice or "")
    return out


async def status(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50,
                 wait_s: float = 0.0) -> BatchStatus:
    if not isinstance(bid, str) or not _ID.match(bid):
        kind = bid.split("-", 1)[0] if isinstance(bid, str) and "-" in bid else ""
        return refused(f"{bid!r} is no batch id (batch-<12 hex>)" + (f"; {kind}- ids come with a later phase"
                                                                       if kind == "job" else ""), bid=None)
    if detail not in ("summary", "failed", "page"):
        return refused(f"detail must be summary, failed or page, not {detail!r}", bid=bid)
    try:
        led = ledger_of(app)
    except LedgerError as exc:
        return refused(str(exc), bid=bid)
    if not led.has_batch(bid):
        return refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: its campaign's pool runs it (hpc_bridge.pool)
        from . import pool

        return await pool.status_batch(app, bid, detail=detail, offset=offset, limit=limit, wait_s=wait_s)
    run = app.batches.get(bid)
    if run is None:
        run = _adopt(app, bid)
    if run is not None:
        wait = max(0.0, min(float(wait_s or 0.0), MAX_WAIT_S))
        deadline = time.monotonic() + wait + CALL_BUDGET_S
        busy = False
        # the baseline is the batch as the call found it: a change the call's own first pass makes (its last rows
        # collected, the batch done) ends the wait too (review round 1)
        before = change_key(led, bid)
        try:
            await tick(app, bid, deadline=deadline, lock_wait_s=min(CALL_BUDGET_S, LOCK_WAIT_S))
        except PassBusy:
            busy = True
        if app.batches.get(bid) is run and isinstance(run, _Run):
            _start_loop(app, run)   # the steps a tool call leaves (a switch, a block check) are the loop's
            if wait > 0 and not busy:
                busy = await _wait_for_change(app, run, wait, deadline, before)
        out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
        if busy:
            out.notice = (out.notice or "") + _BUSY_NOTE
        return out
    out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
    if led.batch(bid)["state"] in ACTIVE_STATES and (why := _elsewhere(app, bid)) is not None:
        out.notice = f"{out.notice or ''} This is its record; nothing was collected: {why}.".strip()
    return out


def change_key(led: Ledger, bid: str) -> tuple[Any, ...]:
    """What status(wait_s) waits to see change: the phase (a pause, a drain, the batch's end), and the rows that need
    the agent — failed, lost (or presumed so), of unknown fate. A row that completes, or one admitted, does not end
    the wait: the demo of 2026-11-03 spent one status call, and one agent turn, per row of a 20-row batch."""
    c = led.counts(bid)
    return (led.batch(bid)["state"], *(c.get(k, 0) for k in ("failed", "lost", "presumed_lost", "submit_unknown")))


def _settled(led: Ledger, run: _Run) -> bool:
    """Nothing more can happen without the user: the batch admits nothing (done, cancelled, paused or drained) and
    nothing of it is out (review round 1: a drained or aborted batch's last rows settle `done` / `cancelled`, which
    `change_key` does not watch, so its wait slept to the end)."""
    bid = run.batch_id
    return led.batch(bid)["state"] != "admitting" and not _out_now(led.counts(bid)) and not run.futures


async def _wait_for_change(app: AppCtx, run: _Run, wait: float, deadline: float,
                           before: tuple[Any, ...] | None = None) -> bool:
    """Until the phase changes or a row needs the agent (`change_key`, against `before`: the batch as the call found
    it), or nothing more can happen (`_settled`), or `wait` is up — rows that complete cleanly are reported, never
    waited on. The background loop does the passes when it runs; otherwise this call does, as the loop would. Returns
    whether a pass was found busy (the answer says so)."""
    led = ledger_of(app)
    bid = run.batch_id
    if before is None:
        before = change_key(led, bid)
    if change_key(led, bid) != before or _settled(led, run):
        return False
    end = time.monotonic() + wait
    while (left := end - time.monotonic()) > 0 and app.batches.get(bid) is run:
        looping = run.loop is not None and not run.loop.done()
        run.wake.clear()
        try:
            await asyncio.wait_for(run.wake.wait(), timeout=min(left, 0.5 if looping else TICK_S))
        except TimeoutError:
            pass
        if not looping:
            try:
                await tick(app, bid, deadline=deadline)
            except PassBusy:
                return True
        if change_key(led, bid) != before or _settled(led, run):
            return False
    return False


def _elsewhere(app: AppCtx, bid: str) -> str | None:
    """Why the batch is not for `app`'s facility to run, or None: another facility of the session runs it — this process
    holds its lease already, so a second run would get it too —, or its record names another facility and endpoint. With
    nothing connected yet it may be taken up, to collect what came back (`let_go_elsewhere` once something is)."""
    b = ledger_of(app).batch(bid)
    here, fac, eid = facility_key(app), b.get("facility"), b.get("endpoint_id")
    if (runs := next((facility_key(v) for v in app.views() if v.here is not app.here and bid in v.batches),
                     None)) is not None:
        return f"{bid} runs on {runs}, not on {here}: make the call again with facility={runs!r}"
    if fac in (None, here) or _no_facility_bound(app) or (eid is not None and eid == app.state.endpoint_id):
        return None
    return f"{bid} is on {fac}, not on {here}: connect_facility({fac!r}) first"


def let_go_elsewhere(app: AppCtx) -> None:
    """The batches taken up while nothing was connected (`_elsewhere`) that are not of the facility just connected in
    that place: no longer run here — a pass would ask this one's scheduler about their jobs. Their own takes them up."""
    for bid, run in list(app.batches.items()):
        if _elsewhere(app, bid) is not None:
            if run.loop is not None:
                run.loop.cancel()
            _let_go(app, bid)


def _adopt(app: AppCtx, bid: str) -> _Run | None:
    """A batch this process does not run: take its lease when the holder is gone (a stale heartbeat, a dead pid on
    this host) — to collect, never to admit: a batch that was admitting asks again (spend lived in that process). None:
    another server holds it, or it is another facility's to run (`_elsewhere`)."""
    if _elsewhere(app, bid) is not None:
        return None
    led = ledger_of(app)
    lease = led.take_lease(bid, owner_of(app), now=_now())
    if not lease.ok:
        return None
    b = led.batch(bid)
    run = _Run(bid, None, adopted=True)
    app.batches[bid] = run
    if b["state"] in ("admitting", "needs_sizing"):
        # one waiting for its size owes the yes as well (`pause` keeps it at needs_sizing): a resize alone never
        # resumes it on whatever block this process has confirmed for other work (review R2-I)
        pause(app, bid, f"the hpc-bridge server that ran {bid} stopped (a restart): its spend confirmation lived in "
                        "that process, so admission resumes only on the user's yes")
    _start_loop(app, run)   # what the dead server sent is collected (or presumed) without a tool call
    return run


async def cancel(app: AppCtx, bid: str, *, mode: str = "drain") -> CancelResult:
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(bid), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    if not isinstance(bid, str) or not _ID.match(bid):
        return CancelResult(id=str(bid), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{bid!r} is no batch id (batch-<12 hex>)")
    led = ledger_of(app)
    if not led.has_batch(bid):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"no batch {bid} in the ledger")
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: that batch alone, in its campaign
        from . import pool

        return await pool.cancel_batch(app, bid, mode)
    run = app.batches.get(bid) or _adopt(app, bid)
    b = led.batch(bid)
    if run is None and (why := _elsewhere(app, bid)) is not None and not _runs_in_another_server(app, b):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"Refused, nothing was changed: {why}.")
    if run is None:   # another live server holds it: ask it (any process may — a cancel only lowers spend)
        led.update_batch(bid, cancel_requested=mode)
        c = _counts(led, bid)
        return CancelResult(id=bid, status="draining" if _out_now(c) else "down", mode=mode,  # type: ignore[arg-type]
                            in_flight=_out_now(c),
                            notice=f"{bid} is held by another hpc-bridge server ({b['owner_host']} pid "
                                   f"{b['owner_pid']}); the {mode} was recorded in the ledger and that server applies "
                                   "it at its next pass.")
    deadline = time.monotonic() + CALL_BUDGET_S
    dropped, marker = await _apply_cancel(app, run, mode, deadline=deadline)
    busy = False
    try:
        await tick(app, bid, deadline=deadline, lock_wait_s=min(CALL_BUDGET_S, LOCK_WAIT_S))
    except PassBusy:
        busy = True
    _start_loop(app, run)
    c = _counts(led, bid)
    out = _out_now(c)
    left = _blocks_left(app, run)
    wall = int(float(b["task_walltime_s"]))
    if mode == "abort" and out and marker is None:
        how = (f"each one's wrapper sees the {row_engine.CANCEL_MARKER} marker within ~2 s and kills its command "
               "(rc 143); call cancel again or status to see them settle")
    elif mode == "abort" and out:
        how = (f"the {row_engine.CANCEL_MARKER} marker was not written ({marker}), so nothing has told them to stop: "
               f"each runs to its end — at most task_walltime_s ({wall} s), when its wrapper kills it — or until the "
               "block ends")
    if mode == "abort":
        word = f"aborted: {dropped} backlog row(s) cancelled; " + (
            f"{out} task(s) still in flight — {how}" if out else "nothing of it is in flight")
    else:
        word = (f"drained: admission stopped, {c.get('backlog', 0)} row(s) kept in the backlog (resume with "
                f"run_batch(batch_id='{bid}', confirm_spend=True)); " +
                (f"{out} task(s) in flight finish on their own" if out else "nothing of it is in flight"))
    tail = (f" {len(left)} block(s) of ours can still bill (the session's until stop_endpoint, or its idle release): "
            "see blocks_left." if left else "")
    return CancelResult(id=bid, status="draining" if out else "down", mode=mode,  # type: ignore[arg-type]
                        backlog_dropped=dropped, in_flight=out, blocks_left=left,
                        notice=f"{bid} {word}.{tail}" + (_BUSY_NOTE if busy else ""))


def _runs_in_another_server(app: AppCtx, b: dict[str, Any]) -> bool:
    """Whether the batch's lease is a live server's other than this one."""
    host, pid, started = str(b.get("owner_host") or ""), int(b.get("owner_pid") or 0), b.get("owner_start")
    return not owner_of(app).same_as(host, pid, started) and ledger_of(app).holder_alive(Owner(host, pid, started))


async def _apply_cancel(app: AppCtx, run: _Run, mode: str, *, deadline: float | None = None) -> tuple[int, str | None]:
    """Apply a drain or an abort. Returns (backlog rows dropped, why the CANCELLED marker was not written — None when
    it was, or when nothing was out to need it)."""
    led = ledger_of(app)
    bid = run.batch_id
    b = led.batch(bid)
    led.update_batch(bid, cancel_requested=None)
    run.next_block = False   # a cancel never asks for another block
    if mode == "drain":
        if b["state"] not in ("done", "cancelled"):
            pause(app, bid, f"drained by cancel('{bid}', 'drain'): the backlog is kept")
        return 0, None
    dropped = led.cancel_backlog(bid, now=_now())
    led.update_batch(bid, state="cancelled", pause_reason="aborted by cancel")
    led.event(bid, "batch.abort", {"backlog_dropped": dropped})
    journal({"event": "batch.pause", "batch_id": bid, "reason": "abort"})
    if _out_now(_counts(led, bid)) or run.futures:
        ok, why = await write_cancel_marker(app, run, row_engine.batch_dir(str(b["results_dir"]), bid),
                                            deadline=deadline)
        return dropped, None if ok else why
    return dropped, None


def _marker_block_why_not(app: AppCtx, run: _Run) -> str | None:
    """Why a MEP marker task may NOT be sent now, or None when it may. It is a submit: it may only go to the block the
    batch's tasks run on, while that block is confirmed, live and not ending, its config not retired, with a worker the
    batch keeps free — else it would revive the user endpoint and start a block nobody confirmed (#204's pattern), or
    wait behind the very row it is meant to end."""
    rt = app.shapes.get("compute")
    if run.runner is None or rt is None or run.rt is not rt:
        return "no confirmed block of this batch's is bound here (a restart, a stop or a switch)"
    if not rt.spend_confirmed or rt.reap.why:
        return "the block's spend is no longer confirmed" + (f" (reaped: {rt.reap.why})" if rt.reap.why else "")
    if hold := warmth.held_block(rt):   # #212
        return hold
    if run.runner_hash != uec_hash(rt) or (app.state.endpoint_id is not None
                                           and ledger_of(app).retired(app.state.endpoint_id, uec_hash(rt))):
        return "the block's config was retired"
    rem = run.remaining()
    if rem is None or rem < MARKER_MIN_REMAINING_S:
        return "the block's remaining walltime is unknown or nearly gone"
    if (run.workers_seen or workers_of(rt) or 1) <= 1:
        return ("the block has one worker, which the batch's task holds: a marker task would wait behind the very row "
                "it is meant to end")
    return None


async def write_cancel_marker(app: AppCtx, run: _Run, results_dir: str, *,
                              deadline: float | None = None) -> tuple[bool, str]:
    """The CANCELLED marker in the batch's own directory, which each running wrapper watches: over the free login shape
    on an SSH endpoint; on a facility MEP as ONE small task on the batch's confirmed, live block
    (`_marker_block_why_not`) — never a second while one is out. Returns (written, why not)."""
    cmd = (f"mkdir -p {row_engine.quoted_dir(results_dir)} && touch {row_engine.quoted_dir(results_dir)}/"
           f"{row_engine.CANCEL_MARKER} && echo HPCB_MARKED")
    try:
        if facility_caps(app).has_login_channel:
            out = await app.login_channel.runner(app)(cmd)
            if "HPCB_MARKED" in (out.stdout or ""):
                return True, ""
            return False, "the login shape did not answer for it"
        if run.marker_written:   # a marker is never taken back: no second task for it
            return True, ""
        fut = run.marker_future
        if fut is None:
            if (why := _marker_block_why_not(app, run)) is not None:
                return False, why
            rt = app.shapes.get("compute")
            guard = warmth._new_guard(rt) if rt is not None else None
            fut = run.marker_future = run.runner.submit(session_shell.guard_prefix(guard) + cmd)
        budget = MARKER_WAIT_S if deadline is None else max(0.0, min(MARKER_WAIT_S, deadline - time.monotonic()))
        try:
            res = await asyncio.to_thread(fut.result, budget)
        except TimeoutError:
            return False, (f"its task was sent to the block but has not run within {int(budget)} s — no other is "
                           "sent; it lands once a worker frees")
        run.marker_future = None
        if "HPCB_MARKED" in row_engine.shell_fields(res)[1]:
            run.marker_written = True
            return True, ""
        return False, "its task ran but did not write it (another block answered, or the results dir is unwritable)"
    except Exception as exc:  # noqa: BLE001 - the marker is best effort; the answer says the tasks are still out
        run.marker_future = None
        print(f"hpc-bridge: the cancel marker could not be written ({type(exc).__name__}: {exc})", file=sys.stderr)
        return False, f"{type(exc).__name__}: {exc}"


def _iso(wall: float | None) -> str | None:
    return None if wall is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(wall))


def _bill_end(wall: float | None) -> float | None:
    """The latest a block whose run ends at `wall` (wall clock) can bill to: that end and the charge allowance a
    facility may bill past it (resources.CHARGE_ALLOWANCE_S) — every BlockLeft.bill_until here reads it."""
    return None if wall is None else wall + resources.CHARGE_ALLOWANCE_S


def _blocks_left(app: AppCtx, run: _Run) -> list[BlockLeft]:
    """Every block of ours that can still bill: the session's confirmed block; the ones a stop, detach, reconnect or
    switch left draining on this endpoint (`app.left_blocks`, a facility endpoint's); the one the batch's next-block
    switch left to run out its last minutes; a block the facility started for a task of ours after the confirmed one
    went; and, for a while after a reap, the reaped block's user endpoint, which may start a pilot for the task that
    was out on it. Each `bill_until` is the latest it can bill to: its end and the charge allowance (`_bill_end`; a
    left block's `until` carries it already, warmth._bill_end)."""
    out: list[BlockLeft] = []
    named: set[str] = set()
    ssh = facility_caps(app).can_cancel_blocks
    rt = app.shapes.get("compute")
    if rt is not None and rt.spend_confirmed:
        job = rt.block.job or run.block_job
        how = ("stop_endpoint() releases it" if ssh else
               "the facility idle-releases it once no work is sent (nothing here can cancel it); the user's own "
               f"scancel {job} ends it now" if job else "the facility idle-releases it once no work is sent")
        out.append(BlockLeft(job_id=job, bill_until=_iso(_bill_end(run.block_end_at)), how_to_end=how))
        if job:
            named.add(str(job))
    now_m, now_w = time.monotonic(), _now()
    for left in warmth._prune_left(app):
        if left.endpoint_id not in (None, app.state.endpoint_id) or (left.job and left.job in named):
            continue
        until = None if left.until is None else now_w + (left.until - now_m)
        what = ("a check of ours still queued there" if left.kind == "check" else
                f"a job that may be queued there ({left.held}, no job id read)" if left.kind == "held" else
                f"left draining by a {left.how}")
        out.append(BlockLeft(job_id=left.job, bill_until=_iso(until), how_to_end=(
            f"{what}: the facility idle-releases it once no work is sent (nothing here can cancel it)"
            + (f"; the user's own scancel {left.job} ends it now" if left.job else ""))))
        if left.job:
            named.add(str(left.job))
    for job, end in run.switched_left:   # a job unknown here is never taken for another block: always listed
        if (end is None or end > now_w) and not (job and str(job) in named):
            out.append(BlockLeft(job_id=job, bill_until=_iso(end), how_to_end=(
                "the block in front when the batch moved to the next one: it runs out its last minutes with nothing of "
                "ours on it" + ("; stop_endpoint() cancels it" if ssh else f"; the user's own scancel {job} ends it"))))
            if job:
                named.add(str(job))
    for job in run.relaunched:
        if job not in named:
            out.append(BlockLeft(job_id=job, how_to_end=(
                "the facility started it for a task of ours that reached it after the confirmed block went; it "
                "idle-releases once no work is sent" + ("; stop_endpoint() cancels it" if ssh else
                                                        f"; the user's own scancel {job} ends it now"))))
            named.add(job)
    if run.old_uep and now_w < run.old_uep_until:
        out.append(BlockLeft(job_id=None, bill_until=_iso(_bill_end(run.old_uep_until)), how_to_end=(
            f"the reaped block's user endpoint ({run.old_uep}) may start a pilot for the task that was out on it: "
            f"hpc-bridge cancels its pilots by that marker until {_iso(run.old_uep_until)}")))
    return out


# ---- one pass: collect, settle, admit -------------------------------------------------------------------------------

def _start_loop(app: AppCtx, run: _Run) -> None:
    if not app.batch_autoloop or (run.loop is not None and not run.loop.done()):
        return
    from .sched_channel import detached_context  # (sched_channel imports this module)

    # never the starting call's ride list: what the loop reads later is said by no answer
    # (sched_channel.SSH_RIDES, r2 S4)
    run.loop = app.reconciler.start_or_none("batch", _loop(app, run.batch_id), key=run.batch_id,
                                            context=detached_context())


async def _loop(app: AppCtx, bid: str) -> None:
    while True:
        run = app.batches.get(bid)
        if run is None:
            return
        try:
            await tick(app, bid)
            b = ledger_of(app).batch(bid)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a pass that fails is logged; the next one tries again
            print(f"hpc-bridge: batch {bid} pass failed: {type(exc).__name__}: {exc}", file=sys.stderr)
            b = {"state": "admitting"}
        idle = not run.futures and b["state"] != "admitting" and not _still_settling(app, run)
        if idle and b["state"] in ("done", "cancelled", "needs_confirmation", "needs_sizing"):
            if run.runner is not None and b["state"] in ("done", "cancelled"):
                try:
                    run.runner.close()
                except Exception:  # noqa: BLE001
                    pass
            return
        run.wake.clear()
        try:
            await asyncio.wait_for(run.wake.wait(), timeout=TICK_S if run.futures else IDLE_TICK_S)
        except TimeoutError:
            pass


def _still_settling(app: AppCtx, run: _Run) -> bool:
    """Something of the batch may still settle without this process's futures — a row in flight it did not send (a
    restart), a submit of unknown fate — or the reaped block's user endpoint is still watched: the loop keeps going."""
    if run.old_uep and _now() < run.old_uep_until:
        return True
    try:
        c = _counts(ledger_of(app), run.batch_id)
        holding = bool(facility_caps(app).personal_route and ledger_of(app).unknown_holding(run.batch_id))
    except LedgerError:
        return False
    return bool(c.get("in_flight", 0) + c.get("submit_unknown", 0)) or holding


class PassBusy(Exception):
    """A tool call's pass could not start within its budget: the background loop's pass holds the batch (a block being
    confirmed, a slow lookup). The call answers from the ledger instead."""


LOCK_WAIT_S = 10.0   # the most a tool call waits for the loop's pass to finish before answering from the ledger


async def tick(app: AppCtx, bid: str, *, deadline: float | None = None, lock_wait_s: float = LOCK_WAIT_S) -> int:
    """One pass over a batch this process holds: settle what came back, reconcile unknown submits, presume or look for
    evidence, then admit what the window, the gate and the lease allow. Returns how many it admitted. `deadline`
    (monotonic): a TOOL CALL's pass — it waits for a running pass at most until then (PassBusy), never starts a
    next-block switch or a block check (the background loop's, which has no budget to keep), and skips the lookups
    that could outlast it."""
    run = app.batches.get(bid)
    if run is None:
        return 0
    if deadline is None:
        async with run.passing:
            return await _tick(app, bid, run, None)
    try:
        await asyncio.wait_for(run.passing.acquire(),
                               timeout=max(0.0, min(lock_wait_s, deadline - time.monotonic())))
    except TimeoutError:
        raise PassBusy(bid) from None
    try:
        return await _tick(app, bid, run, deadline)
    finally:
        run.passing.release()


_BUSY_NOTE = (" A pass of this batch's background loop is still running (a block being confirmed, or a slow lookup), "
              "so this answer is the ledger's view as of now.")


def _room(deadline: float | None, need_s: float) -> bool:
    return deadline is None or deadline - time.monotonic() >= need_s


async def _no_login(app: AppCtx) -> bool:
    """No Globus login is stored (`login_flow.login_required`, a local read; no flow: no gating)."""
    return app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required)


async def _tick(app: AppCtx, bid: str, run: _Run, deadline: float | None = None) -> int:
    led = ledger_of(app)
    if not led.heartbeat(bid, owner_of(app)):
        _let_go(app, bid)   # another process took the lease: this one reads, never admits
        return 0
    b = led.batch(bid)
    if b.get("cancel_requested"):
        await _apply_cancel(app, run, str(b["cancel_requested"]), deadline=deadline)
    _collect(app, run)
    if _room(deadline, 20):
        await _rest_pull(app, run)
        await _reconcile_unsent(app, run)
        await _reconcile(app, run)
    _presume(app, run)
    if _room(deadline, 40):
        await _evidence(app, run)
        await _release_old_uep(app, run)
        await _unknown_evidence(app, run)
    if deadline is None and await _no_login(app):
        # the background loop's, with no Globus login stored (it left while the batch ran): its next block and its
        # block check would reach Globus, and a login armed from here would open a browser with nobody asking — the
        # batch pauses instead, saying how to go on (what is out is still collected above)
        if led.batch(bid)["state"] == "admitting":
            pause(app, bid, "no Globus login is stored on this machine (it left while the batch ran): call "
                            "authenticate() and give the user its link, then resume the batch")
    elif deadline is None:   # the background loop's alone: a switch confirms a block and may take minutes
        await _maybe_switch(app, run)
        await _maybe_warm(app, run)
    async with app.lock:
        n = _admit_locked(app, run)
    _maybe_done(app, run)
    _close_old_runners(run)
    run.wake.set()
    return n


def _admit_locked(app: AppCtx, run: _Run) -> int:
    """Admit what may go now (callers hold app.lock: a stop, a switch, a teardown cannot interleave)."""
    led = ledger_of(app)
    bid = run.batch_id
    b = led.batch(bid)
    if b["state"] != "admitting" or run.switching:
        return 0
    rt = app.shapes.get("compute")
    if rt is None or (run.rt is not None and rt is not run.rt):
        pause(app, bid, "the compute block this batch ran on was released (stop_endpoint, a switch or a teardown)")
        return 0
    if run.rt is None:
        run.rt = rt
    if rt.reap.why:
        pause(app, bid, f"the block is gone (reaped): {rt.reap.why}")
        return 0
    if not rt.spend_confirmed:
        pause(app, bid, "the block's spend is no longer confirmed")
        return 0
    if hold := warmth.held_block(rt):   # #212: a row is a task to the block request, which a hold never gets
        pause(app, bid, hold)
        return 0
    _runner_for_block(app, run, rt)
    _sync_block(app, run, rt)
    if run.block_end_at is None:
        _note_block_from_canary(app, run, rt)
    if not led.counts(bid).get("backlog", 0):
        return 0   # nothing left to admit: the gate has nothing to hold back, and asks for no block
    if (rec := env_rec(b)) is not None:   # block environments: rows go only once their env is there
        if rec.get("unbuildable"):
            pause(app, bid, f"the batch's env {rec.get('key')} cannot be used: {rec['unbuildable']}")
            return 0
        state = env_mod.record_state(app, rec)
        if state == "building":
            run.waiting = (f"the batch's env {rec.get('key')} is being built on the login node (free): nothing is "
                           "admitted until it is ready")
            return 0
        if state == "failed":
            why = env_mod.record_error(app, rec)
            if rec.get("retried"):   # the user's one retry failed too: final, said as such (review S1)
                _env_unusable(app, bid, rec, f"its rebuild on the login node failed again — {why}")
            else:
                pause(app, bid, f"the batch's env {rec.get('key')} could not be rebuilt on the login node — {why} The "
                                "user's yes tries the build once more; if it fails again, only another env mends it")
            return 0
        if (now := env_mod.current_record(app, rec)) != rec:
            led.update_batch(bid, env=json.dumps(now))
            b = led.batch(bid)   # the rows sent below carry the record as it stands now: its arch included (SS3)
    remaining = run.remaining()
    need = float(b["task_walltime_s"]) + MARGIN_S
    if remaining is None:
        run.waiting = ("the block's remaining walltime is not known yet (its first check has not answered from inside "
                       "it): nothing is admitted until it is")
        return 0
    run.waiting = None
    if not admit_ok(remaining, float(b["task_walltime_s"])) and run.next_block:
        run.waiting = (f"the block in front (job {run.block_job or '?'}) has ~{max(0, int(remaining))} s of walltime "
                       "left, too little for a row; the next block, which the user confirmed, is asked for once the "
                       "tasks on this one finish" + ("" if _fresh_ok(app) else " and this one ends"))
        return 0
    if not admit_ok(remaining, float(b["task_walltime_s"])):
        job = f" (job {run.block_job})" if run.block_job else ""
        pause(app, bid, f"the block{job} has ~{max(0, int(remaining))} s of walltime left, under task_walltime_s + "
                        f"the {MARGIN_S:g} s margin ({int(need)} s): the rest needs a new block, which needs the "
                        f"user's yes — run_batch(batch_id='{bid}', confirm_spend=True)")
        return 0
    slot: row_engine.Slot | None = None
    measure = measure_of(app, rt, run) if b.get("cores") is not None else None
    if b.get("cores") is not None and measure is None:
        # sized or not (review G3: an unsized row admitted before the measure ran with no slot and no memory watch):
        # every row of a batch recorded with a size waits for the block's own measure
        run.waiting = ("the block's size is not measured yet (its first check has not answered from inside it): "
                       "nothing is admitted until it is — each row then runs in a slot of its own, watched at its "
                       "memory")
        return 0
    if measure is not None:   # batch row sizing: the rows' slots on the block as it measured
        sized = _sized_now(app, run, rt, b, measure)
        if sized is None:
            return 0
        b = led.batch(bid)
        f = sz.fit(measure, sized)
        cap = f.slots
        # the node lock directory's name carries the block's token: every row of every batch on it the same one
        slot = row_engine.Slot(cores=sized.cores, cpu_ids=measure.cpu_ids, gpus=sized.gpus, gpu_ids=measure.gpu_ids,
                               gpu_kind=measure.gpu_kind, memory_mb=sized.memory_mb, pin=sized.pin,
                               token=led.slot_token(app.state.endpoint_id, uec_hash(rt), now=_now()))
    else:
        cap = capacity_for(run.workers_seen or workers_of(rt))
    if cap != int(b["capacity"] or 0):
        led.update_batch(bid, capacity=cap)
    row_engine.wrapper_code()   # read before a row is reserved: a missing file raises with nothing changed
    try:
        # on a facility endpoint a gone server's row can still be delivered late and run: it holds its slot there
        rows = led.reserve(bid, owner_of(app), cap, uec_hash=uec_hash(rt), now=_now(), block_job=run.block_job,
                           margin_s=HOLD_MARGIN_S, by_sender=facility_caps(app).personal_route)
    except RetiredConfig as exc:
        pause(app, bid, f"the block's config was retired ({exc}): a new block needs the user's yes")
        return 0
    except NotLeaseHolder:
        _let_go(app, bid)
        return 0
    # refused slots its own window had room for: name the batches holding the block's, and the remedy
    run.held_by = _held_by_note(led, rows.holders, ssh=facility_caps(app).personal_route)
    if run.held_by and not _held(led.counts(bid)):
        run.waiting = run.held_by
    names = {"index"}
    for row in led.tasks(bid):
        r = json.loads(row["row_json"])
        names |= set(r) if isinstance(r, dict) else {"row"}
    session = session_shell.Session(str(b["session_id"] or "default"), app.scratch_root)
    sent = 0
    for t in rows:
        if _send(app, run, rt, b, t.index, t.attempt, t.row, names, session, remaining, need, slot=slot):
            sent += 1
    return sent


def _sized_now(app: AppCtx, run: _Run, rt: ShapeRuntime, b: dict[str, Any],
               measure: sz.BlockMeasure) -> sz.Sizing | None:
    """The batch's row size on this measured block, as admission uses it — or None after pausing it: a block of several
    nodes (refused), a row that cannot fit (needs_sizing, with the numbers), a defaulted size on a block with GPUs
    (asks), a pilot whose rows have all run (needs_sizing, with the proposal). A pilot's rows run with the whole block;
    a default memory is the block's share, resolved here once."""
    led = ledger_of(app)
    bid = run.batch_id
    if (why := _multi_node(rt, measure)) is not None:
        pause_sizing(app, bid, f"{why}. {_MULTI_NODE_NOTE}")
        return None
    defaulted = json.loads(b.get("sizing_defaulted") or "[]")
    if "cores" in defaulted and measure.gpu_ids:
        pause_sizing(app, bid, f"this block has {len(measure.gpu_ids)} GPU(s): say how many each row takes "
                               "(gpus=0 for none), and its cores and memory")
        return None
    pilot = int(b.get("pilot") or 0)
    if pilot and not b.get("proposal"):
        saved = json.loads(b.get("pilot_saved") or "null") or {
            "cores": b.get("cores"), "memory_mb": b.get("memory_mb"), "gpus": b.get("gpus"),
            "concurrency": b.get("concurrency")}
        user = sz.Sizing(cores=int(saved.get("cores") or 1), memory_mb=saved.get("memory_mb"),
                         gpus=int(saved.get("gpus") or 0), pin=bool(b.get("pin", 1)))
        if (f := sz.fit(measure, user)).why_not:   # the rows the pilot sizes cannot fit this block at all
            _restore_pilot(led, bid, saved)
            pause_sizing(app, bid, f"{f.why_not}: {_would_need(user)}")
            return None
        tasks = led.tasks(bid)
        # run = out or settled; a row sent back (a busy slot, a reap's requeue) runs again (review F5a)
        ran = [t for t in tasks if int(t.get("attempt") or 0) > 0 and t["state"] in (*HOLDING, *TERMINAL)]
        settled = [t for t in ran if t["state"] in TERMINAL]
        if len(settled) >= min(pilot, len(tasks)):
            _restore_pilot(led, bid, saved)
            p = sz.pilot_proposal([_use_of(t) for t in settled], measure, gpus=user.gpus)
            cores = (f"{p.cores} CPU(s)" if p.cores is not None else
                     "no CPU count (their CPU-seconds could not be read, or they were killed before their end: "
                     "ask the user for cores=)")
            pause_sizing(app, bid, f"the pilot's {len(settled)} row(s) ran: their use suggests {cores} and "
                                   f"{p.memory_gb:g} GB per row, {p.concurrency} at once on this block — confirm or "
                                   f"change it with the user, then {_resize_call(bid, user.gpus)}", proposal=p)
            return None
        # the pilot's rows hold the whole block — its CPUs, its memory, its GPUs — the user's own size kept aside
        whole = (measure.cpus, measure.avail_mb, len(measure.gpu_ids))
        if not b.get("pilot_saved"):
            led.update_batch(bid, pilot_saved=json.dumps(saved))
        if (b.get("cores"), b.get("memory_mb"), b.get("gpus"), b.get("concurrency")) != (*whole, pilot):
            led.update_batch(bid, cores=whole[0], memory_mb=whole[1], gpus=whole[2], concurrency=pilot)
        if pilot - len(ran) <= 0:
            return None   # the pilot's rows are out: nothing else of the batch runs beside them
        return sz.Sizing(cores=whole[0], memory_mb=whole[1], gpus=whole[2], concurrency=pilot,
                         pin=bool(b.get("pin", 1)))
    sized = sz.Sizing(cores=int(b["cores"]), memory_mb=b.get("memory_mb"), gpus=int(b.get("gpus") or 0),
                      concurrency=b.get("concurrency"), pin=bool(b.get("pin", 1)))
    f = sz.fit(measure, sized)
    if f.why_not:
        pause_sizing(app, bid, f"{f.why_not}: {_would_need(sized)}; or size the rows to fit it: "
                               f"{_resize_call(bid, sized.gpus)}")
        return None
    if sized.memory_mb is None and f.memory_mb:
        led.update_batch(bid, memory_mb=f.memory_mb)
        sized = dataclasses.replace(sized, memory_mb=f.memory_mb)
    return sized


def _restore_pilot(led: Ledger, bid: str, saved: dict[str, Any]) -> None:
    """The pilot is over: the batch's size is the user's own again (a resize merges over it)."""
    led.update_batch(bid, cores=saved.get("cores"), memory_mb=saved.get("memory_mb"), gpus=saved.get("gpus"),
                     concurrency=saved.get("concurrency"), pilot_saved=None)


def _resize_call(bid: str, gpus: int | None) -> str:
    """The call that sizes the batch's backlog — naming gpus= where its rows have GPUs (a resize keeps what it does not
    name, but the user should see the GPUs are part of the size)."""
    return f"run_batch(batch_id='{bid}', cores=…, memory_gb=…" + (", gpus=…" if gpus else "") + ")"


def _use_of(t: dict[str, Any]) -> dict[str, Any]:
    """A settled row's own use, as the pilot proposal reads it."""
    return {"index": t.get("idx"), "cpu_s": t.get("cpu_s"), "wall_s": t.get("wall_s"),
            "peak_rss_kb": t.get("peak_rss_kb"), "nproc": t.get("nproc"), "rc": t.get("rc"), "why": t.get("why")}


def pause_sizing(app: AppCtx, bid: str, reason: str, *, proposal: sz.Proposal | None = None) -> None:
    """Admission stops at needs_sizing: the rows' size is the user's to give (run_batch(batch_id=…, cores=…, …)); rows
    out run to their end. No spend is involved: the block stays the confirmed one — unless the batch already waited for
    the user's yes (paused, adopted after a restart): that is owed still (`needs_yes`). The size owed is the ledger's
    (`size_owed`), cleared only by a resize."""
    led = ledger_of(app)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        return
    fields: dict[str, Any] = {"state": "needs_sizing", "pause_reason": reason, "size_owed": 1}
    yes = b.get("needs_yes") or (b["pause_reason"] if b["state"] == "needs_confirmation" else None)
    if yes:
        fields["needs_yes"], fields["pause_reason"] = yes, reason + _yes_too(yes)
    if proposal is not None:
        fields["proposal"] = json.dumps({"cores": proposal.cores, "memory_gb": proposal.memory_gb,
                                         "gpus": proposal.gpus, "concurrency": proposal.concurrency,
                                         "evidence": proposal.evidence}, default=str)
    if b["state"] != "needs_sizing" or b["pause_reason"] != fields["pause_reason"] or not b.get("size_owed"):
        led.update_batch(bid, **fields)
        led.event(bid, "batch.pause", {"reason": reason, "sizing": True})
        journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    run = app.batches.get(bid)
    if run is not None:
        run.next_block = False
        run.wake.set()


def _held_by_note(led: Ledger, holders: dict[str, int], *, ssh: bool) -> str | None:
    """Which other batches hold the block's shared window while this batch is refused slots (`reserve`'s own count,
    `Reserved.holders`), and what frees them — never silently. A row in flight frees its slot as it settles, and
    cancel(abort) ends it; a row of unknown fate holds until evidence, which no cancel gives: on SSH, a stop or reap
    that retires its config once its user endpoint has exited (`_unknown_evidence`); on a facility endpoint only its
    result arriving (nothing here can tell when it no longer can run)."""
    if not holders:
        return None
    unknown = {h: sum(1 for r in led.unknown_holding(h) if r.get("state") == "submit_unknown") for h in holders}
    named = ", ".join(f"{h} ({n} row(s) out" + (f", {unknown[h]} of them of unknown fate" if unknown[h] else "")
                      + f", {led.batch(h)['state']})" for h, n in list(holders.items())[:5])
    text = f" The block's window is shared, and other batches hold its slots: {named}."
    if any(n > unknown[h] for h, n in holders.items()):
        text += (" Rows in flight free their slots as they settle, and rows here are admitted then. status('<id>') "
                 "shows such a batch; cancel('<id>', 'abort') ends its rows in flight if the user no longer wants it.")
    if any(unknown.values()):
        text += (" A row of unknown fate (its submit failed; the service may still have queued it) holds its slot "
                 "until there is evidence it cannot run, and cancelling its batch does not free it: "
                 + ("a stop_endpoint (or the block's reap) that retires its config frees it once its user endpoint has "
                    "exited." if ssh else
                    "on a facility endpoint it frees only when its result arrives; until then the window stays smaller "
                    "by that row."))
    return text


def _send(app: AppCtx, run: _Run, rt: ShapeRuntime, b: dict[str, Any], index: int, attempt: int, row: Any,
          names: set[str], session: session_shell.Session, remaining: float, need: float, *,
          slot: row_engine.Slot | None = None) -> bool:
    led = ledger_of(app)
    bid = run.batch_id
    guard = warmth._new_guard(rt)
    env_sh = None
    nonce = None
    if (rec := env_rec(b)) is not None:   # block environments: the batch's own env, activated in the row
        nonce = _env_nonce(bid, rec, index, attempt)
        env_sh = env_mod.activation_sh(env_mod.activation_of(rec), nonce)
    script = row_engine.task_script(row_engine.substitute(str(b["command"]), row, index, names),
                                    results_dir=row_engine.batch_dir(str(b["results_dir"]), bid), index=index,
                                    attempt=attempt, task_walltime_s=float(b["task_walltime_s"]), session=session,
                                    guard=guard, fields=row_engine.row_values(row, index, names), slot=slot,
                                    env_sh=env_sh, env_nonce=nonce)
    try:
        fut = run.runner.submit(script)
    except Exception as exc:  # noqa: BLE001 - the Executor refused before sending (shut down): never sent
        led.settle(bid, index, attempt, "backlog", only_from=("in_flight",))
        rt.runner_stale = True
        run.runner = None
        print(f"hpc-bridge: batch {bid} row {index} was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
        return False
    key = (index, attempt)
    run.futures[key] = fut
    run.guards[key] = guard
    run.sent_on[key] = rt
    run.sent_block[key] = rt.block
    run.sent_job[key] = run.block_job
    rt.batch_inflight += 1
    rt.block.rows += 1   # our work on THIS block: it vouches for no other (warmth._confirm_worker)
    tid = getattr(fut, "task_id", None)
    if tid:
        led.settle(bid, index, attempt, "in_flight", only_from=("in_flight",), sent_job=run.block_job,
                   sent_uec=run.runner_hash, task_id=str(tid))
    else:
        led.settle(bid, index, attempt, "in_flight", only_from=("in_flight",), sent_job=run.block_job,
                   sent_uec=run.runner_hash)
    try:
        loop = asyncio.get_running_loop()
        fut.add_done_callback(lambda _f, ev=run.wake: loop.call_soon_threadsafe(ev.set))
    except RuntimeError:
        pass
    c = _counts(led, bid)
    journal({"event": "batch.admit", "batch_id": bid, "index": index, "attempt": attempt, "task_id": tid,
              "in_flight": _held(c), "capacity": int(led.batch(bid)["capacity"] or 1),
              "remaining_s": round(remaining, 1), "need_s": round(need, 1), "job_id": run.block_job,
              # batch row sizing: what the row holds of the block's pool (None: an unsized row, a worker)
              "cores": slot.cores if slot else None, "memory_mb": slot.memory_mb if slot else None,
              "gpus": slot.gpus if slot else None})
    return True


def env_rec(b: dict[str, Any]) -> dict[str, Any] | None:
    """The batch's env as the ledger records it (block environments: envs.record), or None."""
    try:
        rec = json.loads(b.get("env") or "null")
    except ValueError:
        return None
    return rec if isinstance(rec, dict) and rec.get("key") else None


def _env_nonce(bid: str, rec: dict[str, Any], index: int, attempt: int) -> str:
    """The activation nonce of one attempt's row (block environments: envs.nonce_for, from the batch record's own
    secret), so this server — or one restarted on the same ledger — believes a refusal only from that attempt's
    activation (review N12), and keeps no table of them (review U9)."""
    return env_mod.nonce_for(rec, bid, int(index), int(attempt))


def _fresh_ok(app: AppCtx) -> bool:
    """A new block can be asked for beside the one in front: an endpoint hpc-bridge stood up, whose each confirmation
    gets its own compute user endpoint (`fresh_ueps`); a facility MEP keeps one user endpoint, max_blocks 1."""
    return facility_caps(app).owns_template and facility_uep(app).fresh_ueps


async def _maybe_switch(app: AppCtx, run: _Run) -> EndpointStatus | None:
    """The confirmed next block, once nothing of ours runs on the one in front: drop that shape (its block runs out its
    last minutes on its own — no task of ours left on it) and confirm a fresh one (a new user endpoint, a new block).
    Returns the confirming answer (its receipt), or None when nothing was switched."""
    rt = app.shapes.get("compute")
    led = ledger_of(app)
    b = led.batch(run.batch_id)
    rem = run.remaining()
    c = led.counts(run.batch_id)
    if not c.get("backlog", 0) or b["state"] != "admitting":
        run.next_block = False   # nothing left for a next block to run, or the batch was paused, drained or stopped
        return None
    if (not run.next_block or run.ensure_up is None or rt is None or rt is not run.rt or not _fresh_ok(app)
            or rem is None or admit_ok(rem, float(b["task_walltime_s"])) or run.futures or rt.inflight
            or rt.batch_inflight or c.get("submit_unknown", 0) or c.get("in_flight", 0)
            or warmth._live_task_handles(app, "compute")):
        return None
    old_job = run.block_job
    async with app.lock:
        if app.shapes.get("compute") is not rt or led.batch(run.batch_id)["state"] != "admitting":
            return None
        # the block in front runs out its last minutes on its own: banked to its end and the charge allowance a facility
        # may bill past it (resources.bill_bound_s), and named until then — while it can bill
        warmth._bank_warm_interval(rt, app)
        billed = resources.bill_bound_s(rem)
        if billed > 0:
            cost.accrue(rt, app, cost.node_hours(billed, cost._block_nodes(rt, app)))
        cost.end_block(rt, app, "left")   # it runs out its last minutes on its own
        run.switched_left.append((old_job, _now() + max(0.0, billed)))
        warmth._drop_compute_shape_locked(app)
        run.switching = True
    try:
        st: EndpointStatus = await run.ensure_up(app, True)
    finally:
        run.switching = False
    if st.status not in ("up", "provisioning"):   # a question, a refusal (the operator's ceiling), a call in flight…
        pause(app, run.batch_id, f"the next block could not be confirmed ({st.status}): {st.notice or ''}".strip())
        return st
    new = app.shapes.get("compute")
    run.rt = new
    if new is not None:
        _runner_for_block(app, run, new)
    run.block_end_at = run.block_job = run.block_seen_at = None
    run.workers_seen, run.next_block = None, False
    run.measure, run.busy_streak = None, 0
    if new is not None:
        _note_block_from_canary(app, run, new)
        led.update_batch(run.batch_id, uec_hash=uec_hash(new))
    led.event(run.batch_id, "batch.next_block", {"after": old_job})
    journal({"event": "batch.resume", "batch_id": run.batch_id, "reason": f"the next block, after job {old_job}"})
    return st


async def _maybe_warm(app: AppCtx, run: _Run) -> None:
    """Nothing known of the block yet (it is still starting, or a new one was just asked for) and nothing of the batch
    out: check it, as a run_shell would, at most every 10 s, so the batch learns when it answers."""
    if run.futures or run.remaining() is not None or _now() - run.last_warm < 10.0:
        return
    rt = app.shapes.get("compute")
    if rt is None or not rt.spend_confirmed or ledger_of(app).batch(run.batch_id)["state"] != "admitting":
        return
    run.last_warm = _now()
    async with app.lock:
        if app.shapes.get("compute") is rt:
            await warmth._ensure_warm_runner(app, "compute")
    if app.shapes.get("compute") is rt:
        _note_block_from_canary(app, run, rt)


def _drop(run: _Run, key: tuple[int, int]) -> None:
    run.futures.pop(key, None)
    run.guards.pop(key, None)
    run.sent_job.pop(key, None)
    block = run.sent_block.pop(key, None)
    if block is not None and block.rows > 0:
        block.rows -= 1
    rt = run.sent_on.pop(key, None)
    if rt is not None and rt.batch_inflight > 0:
        rt.batch_inflight -= 1


def _let_go(app: AppCtx, bid: str) -> None:
    """Another server holds `bid`'s lease now: this one stops running it, and reads it only (status). Its rows still
    out are the ledger's, which the lease holder collects; their counts come off this server's runtime and block too
    (`_drop`) — nothing here ticks the run again, so left up they would read as work on the block for good, and as an
    earlier block's after a reap (review round 2 of the spend clock, N2: D9's clock never ended). Still running on
    the block they went out on, they are kept as `AppCtx.let_go_rows` until they end — their own future, or the
    ledger's row for their attempt settled by the lease holder (warmth._let_go_ended): work on that block, an earlier
    block's after a reap, and no idle presumption while they run (review round 3, N7: they were counted nowhere). No
    time bound ends them (review round 4, N8: one queued behind a relaunched block ran past it)."""
    run = app.batches.pop(bid, None)
    if run is None:
        return
    kept = [r for r in app.let_go_rows if not warmth._let_go_ended(app, r)]
    for key in {*run.futures, *run.sent_on, *run.sent_block}:
        fut, block = run.futures.get(key), run.sent_block.get(key)
        if fut is not None and block is not None and not fut.done():
            kept.append(LetGoRow(block=block, future=fut, endpoint_id=app.state.endpoint_id, batch_id=bid,
                                 index=key[0], attempt=key[1]))
        _drop(run, key)
    app.let_go_rows = kept


def _collect(app: AppCtx, run: _Run) -> None:
    led = ledger_of(app)
    for r in [run.runner, *run.old_runners]:
        tg = getattr(r, "task_group_id", None) if r is not None else None
        if tg and str(tg) not in run.groups_recorded:
            # on the record as soon as the service minted it: every runner's (reconciliation reads them all, and a
            # server that restarts too)
            led.add_task_group(run.batch_id, str(tg))
            run.groups_recorded.add(str(tg))
    for key, fut in list(run.futures.items()):
        index, attempt = key
        tid = getattr(fut, "task_id", None)
        if tid:
            t = led.task(run.batch_id, index)
            if t is not None and t.get("attempt") == attempt and not t.get("task_id"):
                led.set_task_id(run.batch_id, index, attempt, str(tid))
        if not fut.done():
            continue
        guard, sent_block = run.guards.get(key), run.sent_block.get(key)
        _drop(run, key)
        if fut.cancelled():
            led.settle(run.batch_id, index, attempt, "backlog", only_from=("in_flight",))
            continue
        exc = fut.exception()
        if exc is not None and tid and _client_side(exc):
            # the SDK's own machinery failed (its result watcher quit: a laptop asleep, a network down) — not the task,
            # which runs on in the block. It keeps its slot (nothing is refilled on it), the runner is rebuilt, and its
            # result is pulled by REST (`_rest_pull`: a row out with a task id and no future here)
            _runner_broken(run, exc)
            continue
        if exc is not None:
            _settle_failure(app, run, index, attempt, exc, sent=bool(tid))
            continue
        _settle_result(app, run, index, attempt, fut.result(), guard, sent_block)


def _client_side(exc: BaseException) -> bool:
    """A future's exception that is the SDK's own (its AMQP result watcher gave up and failed every open future: "SDK
    thread quit unexpectedly.", a connection it could not reopen, a channel it could not keep) — not the task's result,
    which a TaskExecutionFailed is (a ManagerLost / WorkerLost included)."""
    return not (type(exc).__name__ == "TaskExecutionFailed" or _LOST.search(str(exc)))


def _runner_broken(run: _Run, exc: BaseException) -> None:
    if run.runner is not None:
        print(f"hpc-bridge: batch {run.batch_id}: the SDK's result channel failed ({type(exc).__name__}: {exc}); "
              "rebuilding its runner, results by REST", file=sys.stderr)
        run.old_runners.append(run.runner)
        run.runner, run.runner_hash = None, None
    run.last_rest = 0.0


def _settle_failure(app: AppCtx, run: _Run, index: int, attempt: int, exc: BaseException | str, *, sent: bool) -> None:
    led = ledger_of(app)
    bid = run.batch_id
    text = exc if isinstance(exc, str) else f"{type(exc).__name__}: {exc}"
    if not sent:   # the submit itself failed: the POST may still have reached the service (S4)
        led.settle(bid, index, attempt, "submit_unknown", only_from=("in_flight",),
                   evidence=f"the submit failed: {text[:300]}", unknown_since=_now(), unheld=None)
        event(bid, "batch.settle", index, attempt, "submit_unknown")
        return
    holding = list(HOLDING)
    if _LOST.search(text):
        if led.batch(bid)["idempotent"]:
            led.settle(bid, index, attempt, "backlog", only_from=holding,
                       evidence=f"retry on evidence: {text[:300]}")
            event(bid, "batch.settle", index, attempt, "retry")
        else:
            led.settle(bid, index, attempt, "lost", only_from=holding, settled_by="evidence: " + text[:200],
                       evidence=text[:1000])
            event(bid, "batch.settle", index, attempt, "lost")
        return
    led.settle(bid, index, attempt, "failed", only_from=holding, settled_by="result", tail=text[-4000:],
               evidence=text[:1000])
    event(bid, "batch.settle", index, attempt, "failed")


def event(bid: str, kind: str, index: int, attempt: int, state: str, **extra: Any) -> None:
    journal({"event": kind, "batch_id": bid, "index": index, "attempt": attempt, "state": state, **extra})


def _settle_result(app: AppCtx, run: _Run, index: int, attempt: int, res: Any, guard: Any,
                   sent_block: Block | None = None) -> None:
    """A row's result. `sent_block`: the `Block` it went out on, from its future (None: pulled by REST, or after a
    restart — which block it ran on is not known here, so it vouches for none)."""
    led = ledger_of(app)
    bid = run.batch_id
    rc, out, err = row_engine.shell_fields(res)
    holding = list(HOLDING)
    wrong_block = None
    if guard is not None and rc is not None:
        wrong_block = session_shell.refusal(rc, err, guard)
    elif rc == session_shell.WRONG_BLOCK_EXIT and session_shell.WRONG_BLOCK_MARKER in err:
        wrong_block = session_shell.Refusal(None)
    if wrong_block is not None:   # it reached ANOTHER block than the one it went out on and ran nothing
        led.settle(bid, index, attempt, "backlog", only_from=holding, evidence="refused on a replacement block")
        rt = app.shapes.get("compute")
        if wrong_block.job and wrong_block.job not in run.relaunched and wrong_block.job != run.block_job:
            run.relaunched.append(wrong_block.job)
            led.add_block_seen(bid, wrong_block.job)
        if not warmth._same_block(rt, sent_block):
            # it went out on an earlier block — one a reap, a rejection or a switch has replaced since — or on one not
            # known here (pulled by REST after a restart): that block's end is known already, or is not this block's
            # to say. The block confirmed now is not the one it was sent to: it is left alone (review round 4 of the
            # spend clock, N10: it was reaped, the user's yes withdrawn and D9's clock banked)
            event(bid, "batch.settle", index, attempt, "backlog", reason="refused on a block it was not sent to")
            return
        job = "job " + wrong_block.job if wrong_block.job else "a job hpc-bridge cannot read"
        why = (f"the confirmed block (job {run.block_job or '?'}) is gone: a task of {bid} reached another block "
               f"({job}) and refused to run there")
        if rt is run.rt and rt.reap.why is None:
            warmth._mark_reaped(app, rt, why, warmth._release_bound(app, "compute", rt), kicked=True)
        retire_all(app, run.rt, why)
        pause(app, bid, f"the block was reaped — {why}")
        return
    rep = row_engine.parse_result(out)
    if rep is None:
        led.settle(bid, index, attempt, "failed", only_from=holding, rc=rc, settled_by="result",
                   tail=(out or "")[-row_engine.TAIL_BYTES:], stderr_tail=(err or "")[-row_engine.STDERR_TAIL_BYTES:],
                   evidence="the task's wrapper printed no result line")
        event(bid, "batch.settle", index, attempt, "failed")
        return
    _learn_block(app, run, rep, sent_block)
    if rep.rc == env_mod.ENV_RC and (rec := env_rec(led.batch(bid))) is not None:
        nonce = _env_nonce(bid, rec, index, attempt)
        ref = env_mod.refusal(rep.rc, rep.stderr_tail or err, nonce) or env_mod.refusal_mark(rep.env_refused, nonce)
        if ref is not None:   # its env refused it on its node, before its command: it ran nothing
            _env_refused(app, run, index, attempt, rec, ref)
            return
    if rep.duplicate:   # this task was a second copy of an attempt that already ran: its own result is elsewhere
        led.settle(bid, index, attempt, "submit_unknown", only_from=("in_flight",),
                   evidence="a duplicate of this attempt answered; the one that ran is reconciled from the task group",
                   unknown_since=_now(), unheld=None)
        return
    if rep.slot_busy:
        _slot_busy(app, run, index, attempt)
        return
    if rep.why in ("lock_dir", "tmpdir") and rep.ran is not True:
        _lock_dir_refused(app, run, index, attempt, rep)
        return
    run.busy_streak = 0
    fields: dict[str, Any] = {"rc": rep.rc, "tail": rep.tail, "stderr_tail": rep.stderr_tail,
                              "stdout_path": rep.stdout_path, "stdout_bytes": rep.stdout_bytes,
                              "truncated": int(rep.truncated), "job_id": rep.job, "host": rep.host,
                              "workers": rep.workers, "remaining_s": rep.remaining_s, "started_at": rep.started,
                              # batch row sizing: the attempt's own use, from inside its block
                              "peak_rss_kb": rep.peak_rss_kb, "cpu_s": rep.cpu_s, "wall_s": rep.wall_s,
                              "nproc": rep.nproc, "cpus": rep.cpus, "gpu_ids": rep.gpu_ids, "why": rep.why,
                              "threads": rep.threads, "oom_kills": rep.oom_kills,
                              "pinned": None if rep.pinned is None else int(rep.pinned),
                              "r_samples": rep.r_samples, "r_over": rep.r_over,
                              "srun": None if rep.srun is None else int(rep.srun)}
    if rep.cancelled:
        state, by = "cancelled", f"evidence: the {row_engine.CANCEL_MARKER} marker (cancel abort)"
    elif rep.no_space:
        state, by = "failed", "result: too little free space in the results directory"
    elif rep.error:
        state, by = "failed", f"result: {rep.error}"
    elif rep.why == "memory":
        state, by = "failed", f"result: killed at its memory (rc {row_engine.MEMORY_RC})"
    else:
        state = "done" if rep.rc == 0 else "failed"
        by = "result: the wrapper's own timeout (rc 124)" if rep.timed_out else "result"
    b = led.batch(bid)
    # whether THIS attempt's memory was the default is its own record (review F6: a row still out at the default when
    # the user resized was judged by the batch's new flags, and failed for good)
    held = led.task(bid, index) or {}
    default_kill = rep.why == "memory" and bool(held.get("req_mem_default"))
    # a pilot row holds the whole block: killed at that memory, the pilot is over (review R2-A2)
    pilot_kill = rep.why == "memory" and bool(b.get("pilot_saved"))
    if (default_kill or pilot_kill) and b.get("idempotent"):
        # killed at a memory hpc-bridge chose, not the user: it runs again at the size the user picks
        state, by = "backlog", (f"retry at the size the user picks: killed at the "
                                f"{'pilot' if pilot_kill else 'default'} memory (rc {row_engine.MEMORY_RC})")
    led.settle(bid, index, attempt, state, only_from=holding, settled_by=by, **fields)
    event(bid, "batch.settle", index, attempt, state, rc=rep.rc, job_id=rep.job, remaining_s=rep.remaining_s)
    if pilot_kill:
        _pilot_killed(app, run, index, b, rep)
    elif default_kill and "memory_gb" in json.loads(b.get("sizing_defaulted") or "[]"):
        _default_memory_killed(app, run, index, b, rep)   # the batch's memory is still a default: ask for a size


def _slot_busy(app: AppCtx, run: _Run, index: int, attempt: int) -> None:
    """The row found no free slot on its node and ran nothing: back to the backlog, after a backoff that grows with the
    block's busy streak (never a spin); the third in a row pauses the batch, saying why — a slot the server does not
    know of is held (a row an earlier server left, a process left running)."""
    led = ledger_of(app)
    bid = run.batch_id
    run.busy_streak += 1
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence="no free slot on its node within the claim wait: it ran nothing",
               not_before=_now() + SLOT_BUSY_BACKOFF_S * run.busy_streak)
    event(bid, "batch.settle", index, attempt, "slot_busy")
    if run.busy_streak >= SLOT_BUSY_PAUSE:
        job = f" (job {run.block_job})" if run.block_job else ""
        pause(app, bid, f"{run.busy_streak} rows in a row found no free slot on the block's node{job}, though the "
                        "ledger has room: something hpc-bridge does not know of holds its CPUs or GPUs — a row an "
                        "earlier server sent, or a process a row left running. Find it (run_shell: ps -eo "
                        "pid,pgid,etime,args), end it, then resume with "
                        f"run_batch(batch_id='{bid}', confirm_spend=True)")
        run.busy_streak = 0


def _env_refused(app: AppCtx, run: _Run, index: int, attempt: int, rec: dict[str, Any],
                 ref: env_mod.Refused) -> None:
    """The row's env refused it on its node (block environments): it ran nothing, so it goes back to the backlog, never
    failed. A built env gone from its root (a scratch purge) is rebuilt on the login node (free) and admission waits
    for it; one whose build failed there is rebuilt on the user's yes, once (review S1). What no rebuild and no yes can
    mend — built only for another architecture than the node's, the user's line failing there, a directory not the
    user's alone, a record whose text this server does not hold — pauses the batch for good, saying the env must change
    (`_env_unusable`)."""
    led = ledger_of(app)
    bid = run.batch_id
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence=f"its env {ref.key} refused it on its node ({ref.why}): it ran nothing")
    event(bid, "batch.settle", index, attempt, "env_refused")
    # what the node said is believed as run_shell's refusal is (review R2-S2: one path) — a `.failed` mark makes the
    # env failed here, so the user's yes sends the build once
    env_mod.believe_refusal(app, env_mod._known_of(app, rec), ref.why)
    if ref.why == "gone":
        if not env_mod.rebuild_record(app, rec):
            _env_unusable(app, bid, rec, "it is gone from its node, and its requirements carry an index's credentials, "
                                         "which hpc-bridge never keeps on disk: this server cannot rebuild it")
        return
    if ref.why == "failed":
        pause(app, bid, f"the batch's env {ref.key} failed to build on the node (its mark there says so) — the user's "
                        "yes tries the build once more; if it fails again, only another env mends it")
        return
    if ref.why == "arch":
        here, *built = ref.detail.split() or ["?"]
        why = (f"it was built for {', '.join(built) or 'another architecture'}; the block's node is {here}: building "
               "an env on a node of another architecture needs per-architecture endpoint venvs (a follow-up, not "
               "built) — run the batch with an existing env there (env={\"activate\": …})")
    elif ref.why == "unsafe":
        why = (f"it is in a directory that is not the user's alone ({env_mod.said(ref.detail)!r}: owned by another "
               "user, or writable by its group or anyone)")
    elif (nomodule := env_mod.module_words(ref.detail, rec.get("line"))):
        why = f"its line could not activate it on the block's node — {nomodule}"
    else:
        why = (f"its line could not activate it on the block's node ({env_mod.said(ref.detail)}) — run the batch with "
               "a line that works on the compute nodes")
    _env_unusable(app, bid, rec, why)


def _env_unusable(app: AppCtx, bid: str, rec: dict[str, Any], why: str) -> None:
    """The batch's env cannot be used, and a yes cannot mend it (review S1: never ask for a yes that cannot work): the
    record says so (`unbuildable`), the batch pauses, and its status tells the agent the user must change the env."""
    led = ledger_of(app)
    led.update_batch(bid, env=json.dumps({**rec, "unbuildable": env_mod.said(why, 600)}))
    pause(app, bid, f"the batch's env {rec.get('key')} cannot be used: {why}")


def _lock_dir_refused(app: AppCtx, run: _Run, index: int, attempt: int, rep: row_engine.TaskReport) -> None:
    """The row's node refused its slot lock directory (`why: lock_dir`: it could not be made — a full or read-only
    /tmp — or it is not this user's private one): it ran nothing, so it goes back to the backlog, never failed; and the
    batch pauses naming the directory and the cause, as a busy slot's pause does — every row sent to that node would be
    refused the same way until someone fixes it (review R2-C). The same for a node whose TMPDIR cannot hold the row's
    output pipes (`why: tmpdir`: a `mktemp -d` or `mkfifo` that failed — review round 2)."""
    led = ledger_of(app)
    bid = run.batch_id
    what = "its output pipes in the node's TMPDIR" if rep.why == "tmpdir" else "its node's slot lock directory"
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence=f"refused by {what}, it ran nothing: {rep.error or 'no reason given'}")
    event(bid, "batch.settle", index, attempt, rep.why or "lock_dir")
    on = f" on {rep.host}" if rep.host else ""
    job = f" (job {rep.job or run.block_job})" if (rep.job or run.block_job) else ""
    act = "make its output pipes" if rep.why == "tmpdir" else "claim its slot"
    pause(app, bid, f"a row could not {act}{on}{job}: {rep.error or 'its slot lock directory is unusable'}. "
                    "Look at it there (run_shell: ls -ld it; df -h the node's TMPDIR), fix it, then resume with "
                    f"run_batch(batch_id='{bid}', confirm_spend=True)")


# a proposal from rows killed before their end: their CPU time is lost with them (no evidence), never "1 CPU"
_NO_CPU = "no CPU count (a row killed before its end leaves no evidence of its CPUs: ask the user for cores=)"


def _use_of_report(index: int, rep: row_engine.TaskReport) -> dict[str, Any]:
    """A row's own use, from its result, as the proposal reads it."""
    return {"index": index, "cpu_s": rep.cpu_s, "wall_s": rep.wall_s, "peak_rss_kb": rep.peak_rss_kb,
            "nproc": rep.nproc, "rc": rep.rc, "why": rep.why}


def _pilot_killed(app: AppCtx, run: _Run, index: int, b: dict[str, Any], rep: row_engine.TaskReport) -> None:
    """A pilot row killed at its memory — the WHOLE block's: the pilot is over, as a pilot ends (`_sized_now`): the
    user's own size restored (a resize merges over it), the batch at needs_sizing with a proposal from that row
    (review R2-A2)."""
    led = ledger_of(app)
    bid = run.batch_id
    saved = json.loads(b.get("pilot_saved") or "null") or {}
    _restore_pilot(led, bid, saved)
    gpus = int(saved.get("gpus") or 0)
    whole = f"{int(b['memory_mb']) / 1024:.2f} GB" if b.get("memory_mb") else "all of it"
    again = ("it runs again at the size the user picks" if b.get("idempotent") else
             "it is not run again (not idempotent: run it again yourself if it is safe to)")
    measure = measure_of(app, run.rt, run)
    if measure is None:
        pause_sizing(app, bid, f"pilot row {index} was killed at its memory, the block's whole ({whole}); {again}. "
                               f"Size the rows with the user: {_resize_call(bid, gpus)}")
        return
    p = sz.pilot_proposal([_use_of_report(index, rep)], measure, gpus=gpus)
    cores = f"{p.cores} CPU(s)" if p.cores is not None else _NO_CPU
    fits = (f"{p.concurrency} at once on this block" if p.concurrency else
            "none of which fits this block: a bigger block, or rows that need less")
    pause_sizing(app, bid, f"pilot row {index} was killed at its memory, the block's whole ({whole}); {again}. Its use "
                           f"suggests {cores} and {p.memory_gb:g} GB per row, {fits} — confirm or change it with the "
                           f"user, then {_resize_call(bid, gpus)}", proposal=p)


def _default_memory_killed(app: AppCtx, run: _Run, index: int, b: dict[str, Any],
                           rep: row_engine.TaskReport) -> None:
    """A row killed at a DEFAULT memory (the block's share, which the user did not choose): the batch stops at
    needs_sizing with a size measured from that row — never killing row after row on a default."""
    measure = measure_of(app, run.rt, run)
    if measure is None:
        return
    gpus = int(b.get("gpus") or 0)
    p = sz.pilot_proposal([_use_of_report(index, rep)], measure, gpus=gpus)
    limit = f"{int(b['memory_mb']) / 1024:.2f} GB" if b.get("memory_mb") else "its default"
    again = ("it runs again at the size the user picks" if b.get("idempotent") else
             "it is not run again (not idempotent: run it again yourself if it is safe to)")
    cores = f"{p.cores} CPU(s)" if p.cores is not None else _NO_CPU
    pause_sizing(app, run.batch_id, f"row {index} was killed at the default memory ({limit}, the block's share — not "
                                    f"a size the user chose); {again}. Its own use suggests {cores} and "
                                    f"{p.memory_gb:g} GB per row, {p.concurrency} at once on this block — confirm or "
                                    f"change it with the user, then {_resize_call(run.batch_id, gpus)}",
                 proposal=p)


def _learn_block(app: AppCtx, run: _Run, rep: row_engine.TaskReport, sent_block: Block | None = None) -> None:
    led = ledger_of(app)
    if rep.remaining_s is not None:
        # remaining_s held when the wrapper wrote its result (`ended`): a result delivered late (REST after the laptop
        # slept, a restart) never reads as fresh, and a worker clock ahead of ours adds no time (code review C2)
        run.block_end_at = (_now() if rep.ended is None else min(_now(), rep.ended)) + rep.remaining_s
    if rep.job:
        if run.block_job != rep.job:
            run.block_job = rep.job
        if run.block_seen_at is None:
            run.block_seen_at = _now()
        led.add_block_seen(run.batch_id, rep.job)
    if rep.workers:
        run.workers_seen = rep.workers
        _learn_workers(app, run, rep.job, rep.workers)
    rt = app.shapes.get("compute")
    if warmth._same_block(rt, sent_block):   # a worker of the block it went out on answered: liveness, as a task's is
        rt.block.warm_confirmed_at = time.monotonic()


def _maybe_done(app: AppCtx, run: _Run) -> None:
    led = ledger_of(app)
    c = _counts(led, run.batch_id)
    if c.get("backlog", 0) == 0 and _held(c) == 0 and not run.futures:
        b = led.batch(run.batch_id)
        if b["state"] not in ("done", "cancelled"):
            if b.get("pilot") and not b.get("proposal"):   # a pilot of every row: its size, on the done answer
                _pilot_done_proposal(app, run, b)
            led.update_batch(run.batch_id, state="done", pause_reason=None)
            led.event(run.batch_id, "batch.done", c)


def lookup_client(app: AppCtx, run: _Run | None = None) -> Any:
    candidates = [run.runner] if run is not None and run.runner is not None else []
    candidates += [getattr(app.shapes.get(n), "runner", None) for n in ("login", "compute")]
    for r in candidates:
        client = getattr(r, "task_client", lambda: None)() if r is not None else None
        if client is not None:
            return client
    return None


async def _rest_pull(app: AppCtx, run: _Run) -> None:
    """Rows in flight whose future this process does not hold (a restart): pulled by REST, results first."""
    led = ledger_of(app)
    held = {t for (t, _a) in run.futures}
    rows = [t for t in led.tasks(run.batch_id, states=HOLDING) if t.get("task_id") and t["idx"] not in held]
    if not rows or (run.last_rest and _now() - run.last_rest < REST_EVERY_S):
        return
    client = lookup_client(app, run)
    if client is None:
        return
    run.last_rest = _now()
    try:
        got = await asyncio.to_thread(row_engine.collect_rest, client, [str(t["task_id"]) for t in rows])
    except Exception as exc:  # noqa: BLE001 - the service unreachable: try again next pass
        print(f"hpc-bridge: batch {run.batch_id}: REST pull failed ({exc})", file=sys.stderr)
        return
    for t in rows:
        r = got.get(str(t["task_id"]))
        if r is None or r.state == "pending":
            continue
        if r.state == "failed":
            _settle_failure(app, run, int(t["idx"]), int(t["attempt"]), r.error, sent=True)
        else:
            _settle_result(app, run, int(t["idx"]), int(t["attempt"]), r.result, None)


async def _reconcile_unsent(app: AppCtx, run: _Run) -> None:
    """After a restart: a row the dead server admitted whose task id it never recorded (it died between its queueing and
    the service's answer). The batch's task group says what was sent: a task in it the ledger does not know, once it
    answers, settles the row its HPCB_RESULT names; while one is still pending nothing is decided; once every task of
    the recorded groups is accounted for, an idempotent row still without one goes back to the backlog. A
    non-idempotent one never does on absence alone, as `_reconcile` rules (code review C4): a runner rebuilt before the
    server died mints a group at its first submit, recorded only at its next pass, so the row's task may be in a group
    no record names. Its fate cannot be learnt — no task id to pull, no group naming it — so it is settled lost, saying
    so: kept in flight it was presumed lost, held its slot, and the batch never finished (code review, round 2)."""
    if not run.adopted:
        return
    led = ledger_of(app)
    mine = set(run.futures)   # this process's own sends: their ids come with the service's answer
    unsent = [t for t in led.tasks(run.batch_id, states=("in_flight",))
              if not t.get("task_id") and (int(t["idx"]), int(t["attempt"])) not in mine]
    groups = led.task_groups(run.batch_id)
    client = lookup_client(app, run)
    # no group on the record (the server died before the service's first answer): nothing can be reconciled — those
    # rows are presumed in time instead (`_presume`)
    if not unsent or not groups or client is None or (run.last_unsent and _now() - run.last_unsent < REST_EVERY_S):
        return
    run.last_unsent = _now()
    ids = await row_engine.group_tasks(client, run.batch_id, groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for t in led.tasks(run.batch_id) if t.get("task_id")}
    strays = [i for i in ids if i not in known]
    got = await asyncio.to_thread(row_engine.collect_rest, client, strays) if strays else {}
    pending = False
    for tid, res in got.items():
        if res.state == "pending":
            pending = True
            continue
        rep = row_engine.parse_result(row_engine.shell_fields(res.result)[1]) if res.state == "success" else None
        if rep is None or rep.duplicate:
            continue
        row = led.task(run.batch_id, rep.index)
        if row is not None and row["state"] == "in_flight" and int(row["attempt"]) == rep.attempt:
            led.set_task_id(run.batch_id, rep.index, rep.attempt, tid)
            _settle_result(app, run, rep.index, rep.attempt, res.result, None)
    if pending:
        return
    idempotent = bool(led.batch(run.batch_id)["idempotent"])
    for t in led.tasks(run.batch_id, states=("in_flight",)):
        if t.get("task_id") or (int(t["idx"]), int(t["attempt"])) in mine:
            continue
        if idempotent:
            led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "backlog", only_from=("in_flight",),
                       evidence="never sent, as far as the record can tell: the server that queued it died first, and "
                                "its recorded task groups list nothing for it; sent again (idempotent)")
            event(run.batch_id, "batch.settle", int(t["idx"]), int(t["attempt"]), "never_sent")
            continue
        why = ("its fate is unknown: the server that sent it died before recording its task, and the recorded task "
               "groups list nothing for it — it may have run in a group no record names. Not sent again: the batch is "
               "not idempotent")
        led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "lost", only_from=("in_flight",),
                   settled_by=f"evidence: {why}", evidence=why)
        event(run.batch_id, "batch.settle", int(t["idx"]), int(t["attempt"]), "lost")


async def _reconcile(app: AppCtx, run: _Run) -> None:
    """submit_unknown rows: the batch's task group, asked for every task in it. A task the ledger does not know is
    pulled and, once it has a result, settles the row its HPCB_RESULT names; while one is still pending, nothing is
    sent again. With none left, an idempotent row goes back to the backlog (a new attempt); a non-idempotent one
    never does — it keeps its slot until the user cancels."""
    led = ledger_of(app)
    unknown = led.tasks(run.batch_id, states=("submit_unknown",))
    if not unknown:
        return
    groups = led.task_groups(run.batch_id)
    client = lookup_client(app, run)
    if not groups or client is None:
        return
    ids = await row_engine.group_tasks(client, run.batch_id, groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for t in led.tasks(run.batch_id) if t.get("task_id")}
    strays = [i for i in ids if i not in known]
    pending = False
    if strays:
        got = await asyncio.to_thread(row_engine.collect_rest, client, strays)
        for tid, res in got.items():
            if res.state == "pending":
                pending = True
                continue
            if res.state != "success":
                continue
            rep = row_engine.parse_result(row_engine.shell_fields(res.result)[1])
            if rep is None or rep.duplicate:
                continue
            row = led.task(run.batch_id, rep.index)
            if row is not None and row["state"] == "submit_unknown" and int(row["attempt"]) == rep.attempt:
                led.settle(run.batch_id, rep.index, rep.attempt, "submit_unknown", task_id=tid,
                           unheld="its copy's result came back (the batch's task group)")
                _settle_result(app, run, rep.index, rep.attempt, res.result, None)
    if pending or not led.batch(run.batch_id)["idempotent"]:
        return   # a non-idempotent row is never sent again, nor called lost on absence: the failed POST may have
        # queued its task in a group of its own, which no runner ever learnt
    for t in led.tasks(run.batch_id, states=("submit_unknown",)):
        # idempotent: sent again. Its first copy may still be queued in a group we never learnt, so the row keeps
        # holding the stop (`unknown_since`) until evidence clears it
        led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "backlog", only_from=("submit_unknown",),
                   evidence="reconciled: no task of ours in the batch's known task groups answers for it; sent again "
                            "(idempotent)")


def _presume(app: AppCtx, run: _Run) -> None:
    """A task out past its clock (block evidence + task_walltime_s + the grace) is presumed lost — never retried, it
    only unblocks a stop or a cancel; a later result still wins. On a MEP every row out (no evidence channel exists
    there); on SSH only a row this process holds no future for (a dead server sent it: its evidence may never come).
    Never a submit of unknown fate: its task may be queued where no clock of ours can see it (`_unknown_evidence`). The
    block evidence is this process's, else the ledger's (a block seen before the restart: any admission needed one).

    Its slot (Ledger.reserve): on SSH it follows the server that SENT it — held while that sender runs and the row was
    sent to the block in front; a gone sender's row, past task_walltime_s + HOLD_MARGIN_S since its admission, holds
    nothing (its wrapper has ended), whoever holds the lease now. On a facility endpoint it holds its slot for the
    batch's own window whoever sent it, as before the sender was recorded: a late delivery there can still run."""
    led = ledger_of(app)
    wall = float(led.batch(run.batch_id)["task_walltime_s"])
    seen = run.block_seen_at
    held = set(run.futures)
    ssh = facility_caps(app).can_meter_scheduler
    any_seen = bool(json.loads(led.batch(run.batch_id).get("blocks_seen") or "[]"))
    for t in led.tasks(run.batch_id, states=("in_flight",)):
        key = (int(t["idx"]), int(t["attempt"]))
        if ssh and key in held:
            continue
        if not t.get("admitted_at"):
            continue
        evidence = seen if seen is not None else (float(t["admitted_at"]) if any_seen else None)
        if presumed_lost(admitted_at=float(t["admitted_at"]), block_seen_at=evidence, task_walltime_s=wall,
                         now=_now()):
            led.settle(run.batch_id, int(t["idx"]), int(t["attempt"]), "presumed_lost", only_from=("in_flight",),
                       settled_by="presumption", evidence="no result past task_walltime_s + the grace since a block "
                                                          "was seen; it keeps its slot and is never retried")
            event(run.batch_id, "batch.settle", int(t["idx"]), int(t["attempt"]), "presumed_lost")


# how long the reaped block's user endpoint is watched for a relaunched pilot, and its rows hold a stop
# (`_keep_counted`)
RELEASE_OLD_UEP_S = 300.0
RELEASE_EVERY_S = 15.0


async def _release_old_uep(app: AppCtx, run: _Run) -> None:
    """After a reap on SSH: parsl starts a block for the task that was out on the dead one (it stays outstanding until
    the interchange declares its manager lost, ~105 s: S8) — a block nobody confirmed (#204's pattern). That user
    endpoint's config is retired and nothing of ours runs there any more (the batch and the interactive shape wait for
    the user's yes, which asks for a fresh one), so its pilots are cancelled, by its own `uep.<eid>.<uep id>` marker —
    never the endpoint-wide one, which would take the new block too."""
    if (not run.old_uep or _now() > run.old_uep_until
            or not facility_caps(app).can_cancel_blocks
            or _now() - run.last_release < RELEASE_EVERY_S):
        return
    cur = app.shapes.get("compute")
    if cur is not None and cur.spend_confirmed and run.old_uep_hash is not None and uec_hash(cur) == run.old_uep_hash:
        # the block the user confirmed after the reap went to the SAME user endpoint (the same config: no fresh one per
        # confirmation here): its pilot carries that marker and is the user's block — never released
        run.old_uep = None
        return
    run.last_release = _now()
    mark = shlex.quote(run.old_uep)
    cmd = (f"ids=$(squeue -h -u \"$USER\" -o '%i|%o' 2>/dev/null | awk -F'|' -v m={mark} 'index($2,m){{print $1}}'); "
           '[ -n "$ids" ] && scancel $ids 2>/dev/null; echo "HPCB_RELEASED $ids"')
    try:
        res = await app.login_channel.runner(app)(cmd)
    except Exception:  # noqa: BLE001 - try again next pass
        return
    _, _, ids = (res.stdout or "").partition("HPCB_RELEASED")   # (squeue's lines: an id on each)
    jobs = [j for j in ids.split() if session_shell._JOB_ID.fullmatch(j)]
    led = ledger_of(app)
    cost.offer_cancelled(app, str(app.state.endpoint_id), jobs)   # a block ran there: the session's spend counts it
    for j in jobs:
        led.add_block_seen(run.batch_id, j)
        led.event(run.batch_id, "batch.release", {"job": j, "uep": run.old_uep})
        journal({"event": "batch.release", "batch_id": run.batch_id, "job_id": j, "uep": run.old_uep})


async def _unknown_evidence(app: AppCtx, run: _Run) -> None:
    """SSH only: an unknown submit stops holding the stop once evidence says its task can never run nor start a block
    — the config it went out with is retired (a stop or a reap: nothing of ours submits with it again), and the user
    endpoint that config targets has exited, with no pilot of it queued, in two looks a few seconds apart. A task
    left pending at the service does not start a user endpoint again; only a new submit with its config would (spike
    S5). Counted from the failure (`unknown_since`), never the admission: the POST is long over by then. The row stays
    what it was in the ledger (its fate is still unknown), with that evidence (`unheld`)."""
    if not facility_caps(app).can_meter_scheduler or app.state.endpoint_id is None:
        return
    now = _now()
    if now - run.last_unknown_look < EVIDENCE_EVERY_S:
        return
    led = ledger_of(app)
    rows = [r for r in led.unknown_holding(run.batch_id)
            if r.get("unknown_since") and now - float(r["unknown_since"]) >= UNKNOWN_SETTLE_S
            and r.get("sent_uec") and led.retired(app.state.endpoint_id, str(r["sent_uec"]))]
    if not rows:
        return
    run.last_unknown_look = now
    seen = json.loads(led.batch(run.batch_id).get("blocks_seen") or "[]")
    by_job: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        job = str(r.get("sent_job") or (seen[-1] if seen else ""))
        if session_shell._JOB_ID.fullmatch(job):
            by_job.setdefault(job, []).append(r)
    for job, group in by_job.items():
        q = shlex.quote(job)
        cmd = (f"u=$(sacct -X -n -P -j {q} -o SubmitLine%800 2>/dev/null | grep -o 'uep\\.[0-9a-f.-]*' | head -n 1); "
               'if [ -z "$u" ]; then echo "HPCB_UEPX none"; else '
               'a=$(ps -eo args 2>/dev/null); sleep 3; b=$(ps -eo args 2>/dev/null); '
               'q=$(squeue -h -u "$USER" -o %o 2>/dev/null | grep -cF "$u"); '
               "echo \"HPCB_UEPX $u $(printf '%s\\n' \"$a\" | grep -cF \"$u\") "
               "$(printf '%s\\n' \"$b\" | grep -cF \"$u\") $q ${#a} ${#b}\"; fi")
        try:
            res = await app.login_channel.runner(app)(cmd)
        except Exception:  # noqa: BLE001 - no evidence this pass
            continue
        m = re.search(r"HPCB_UEPX (uep\.[0-9a-f-]{36}\.[0-9a-f-]{36}) (\d+) (\d+) (\d+) (\d+) (\d+)", res.stdout or "")
        if not m or m.group(2) != "0" or m.group(3) != "0" or m.group(4) != "0" or "0" in (m.group(5), m.group(6)):
            continue
        why = (f"its user endpoint ({m.group(1)}) has exited with no pilot of it queued, and the config it went out "
               "with is retired: a task left pending at the service does not start it again (only a new submit with "
               "that config would), so this submit can neither run nor start a block")
        for r in group:
            led.settle(run.batch_id, int(r["idx"]), int(r["attempt"]), str(r["state"]), unheld=why)
            event(run.batch_id, "batch.unheld", int(r["idx"]), int(r["attempt"]), str(r["state"]), reason=why)


_ENDED = ("CANCELLED", "TIMEOUT", "FAILED", "COMPLETED", "NODE_FAIL", "PREEMPTED", "OUT_OF_MEMORY", "BOOT_FAIL",
          "DEADLINE", "F")


async def _evidence(app: AppCtx, run: _Run) -> None:
    """SSH only: while tasks are out, look up the job(s) they were sent to on the free login shape now and then; a job
    the scheduler says has ended settles the tasks out on it `lost`, on that evidence (a reaped block: sacct says
    CANCELLED). The rows are the ledger's — a dead server's too — and each one's job is the one it was sent to (this
    process's record, else the ledger's `sent_job`, else the last block the batch saw)."""
    if not facility_caps(app).can_meter_scheduler:
        return
    now = _now()
    led = ledger_of(app)
    out_rows = led.tasks(run.batch_id, states=("in_flight",))
    if not out_rows:
        return
    oldest = min((float(t["admitted_at"]) for t in out_rows if t.get("admitted_at")), default=None)
    if oldest is None or now - oldest < EVIDENCE_AFTER_S or now - run.last_evidence < EVIDENCE_EVERY_S:
        return
    run.last_evidence = now
    seen = json.loads(led.batch(run.batch_id).get("blocks_seen") or "[]")
    fallback = run.block_job or (str(seen[-1]) if seen else None)
    by_job: dict[str, list[tuple[int, int]]] = {}
    for t in out_rows:
        key = (int(t["idx"]), int(t["attempt"]))
        job = run.sent_job.get(key) if key in run.sent_job else (t.get("sent_job") or None)
        job = job or fallback
        if job and session_shell._JOB_ID.fullmatch(str(job)):
            by_job.setdefault(str(job), []).append(key)
    for job, keys in by_job.items():
        await _evidence_for(app, run, job, keys, now)


def _keep_counted(app: AppCtx, run: _Run, keys: list[tuple[int, int]], now: float) -> None:
    """The tasks of rows about to be settled on their block's end go on the endpoint's evidence (`AppCtx.sent_checks`):
    parsl counts a task out on a dead block until it gives the block's manager up (~105 s: S8), and each 60 s poll until
    then can start a block for it — so a stop waits for the service's word on them, never for the rows' alone (fake
    cluster 2026-12-22: `down`, and a block for them 10 s later). Nothing is awaited between this and the settling, so
    no stop finds the rows settled and their tasks not kept."""
    if app.state.endpoint_id is None or not facility_caps(app).can_cancel_blocks:
        return
    led, client = ledger_of(app), lookup_client(app, run)
    kept = []
    for key in keys:
        fut, row = run.futures.get(key), led.task(run.batch_id, key[0]) or {}
        tid = getattr(fut, "task_id", None) or row.get("task_id")
        if fut is not None or tid:
            kept.append(SentCheck(future=fut, client=client, task_id=str(tid) if tid else None, what="row",
                                  sent_at=float(row.get("admitted_at") or now), ceiling_at=now + RELEASE_OLD_UEP_S))
    warmth._keep_checks(app, app.state.endpoint_id, kept)


async def _evidence_for(app: AppCtx, run: _Run, job: str, keys: list[tuple[int, int]], now: float) -> None:
    led = ledger_of(app)
    q = shlex.quote(job)
    cmd = (f"s=$(squeue -h -j {q} -o %T 2>/dev/null | head -n 1); "
           f"a=$(sacct -X -n -P -j {q} -o State 2>/dev/null | head -n 1 | awk '{{print $1}}'); "
           f"u=$(sacct -X -n -P -j {q} -o SubmitLine%800 2>/dev/null | grep -o 'uep\\.[0-9a-f.-]*' | head -n 1); "
           f"p=$(qstat -x -f {q} 2>/dev/null | sed -n 's/^ *job_state = //p' | head -n 1); "
           'echo "HPCB_JOB_STATE squeue=$s sacct=$a pbs=$p uep=$u"')
    try:
        res = await app.login_channel.runner(app)(cmd)
    except Exception:  # noqa: BLE001 - no evidence this pass
        return
    m = re.search(r"HPCB_JOB_STATE squeue=(\S*) sacct=(\S*) pbs=(\S*) uep=(\S*)", res.stdout or "")
    if not m:
        return
    sq, sa, pb = m.group(1), m.group(2), m.group(3)
    if sq in ("RUNNING", "COMPLETING", "PENDING", "CONFIGURING", "SUSPENDED") or pb in ("R", "Q", "E", "H"):
        return
    state = sa if sa in _ENDED else ("F" if pb == "F" else "")
    if not state:
        return
    why = f"sacct says the block's job {job} is {state}" if state != "F" else f"PBS says the block's job {job} finished"
    rt = run.rt
    # the block confirmed now is the one that ended only if these rows went out on it, or the job is its own (a dead
    # server's rows, which this process never sent): rows of an earlier block (a check found it gone, and the user
    # confirmed the next) say nothing of it (review round 4 of the spend clock, N10). `run.block_job` is no ground: it
    # still names the earlier block until the pass after a confirmation (`_sync_block` runs after this one)
    on_bound = rt is not None and (any(warmth._same_block(rt, run.sent_block.get(k)) for k in keys)
                                   or (rt.block.job is not None and job == rt.block.job))
    if re.fullmatch(r"uep\.[0-9a-f-]{36}\.[0-9a-f-]{36}", m.group(4) or "") and job == run.block_job:
        run.old_uep, run.old_uep_until = m.group(4), now + RELEASE_OLD_UEP_S
        run.old_uep_hash = run.runner_hash or (uec_hash(rt) if rt is not None else None)
    _keep_counted(app, run, keys, now)
    for key in keys:
        index, attempt = key
        _drop(run, key)
        if led.batch(run.batch_id)["idempotent"]:
            led.settle(run.batch_id, index, attempt, "backlog", only_from=list(HOLDING),
                       evidence=f"retry on evidence: {why}")
        else:
            led.settle(run.batch_id, index, attempt, "lost", only_from=list(HOLDING), settled_by=f"evidence: {why}",
                       evidence=why)
        event(run.batch_id, "batch.settle", index, attempt, "lost", reason=why)
    full = f"the block (job {job}) ended under the batch — {why}"
    if not on_bound:
        return
    if rt is not None and job in (run.block_job, rt.block.job):   # (`run.block_job` may still name the earlier block)
        if app.shapes.get("compute") is rt and rt.reap.why is None:
            warmth._mark_reaped(app, rt, full, warmth._release_bound(app, "compute", rt), kicked=False)
        retire_all(app, rt, full)
    if led.batch(run.batch_id)["state"] in PAUSABLE_STATES:
        pause(app, run.batch_id, f"the block was reaped — {full}; its tasks out were settled lost, the backlog is kept")


# ---- the answer ------------------------------------------------------------------------------------------------------

def _over(t: dict[str, Any], b: dict[str, Any] | None) -> list[str]:
    """What a settled row ran over (sizing.over_size), from its own use and what its attempt held."""
    if t.get("state") not in TERMINAL or b is None or b.get("cores") is None:
        return []
    return sz.over_size(cores=t.get("req_cores") or b.get("cores"), memory_mb=t.get("req_memory_mb") or
                        b.get("memory_mb"), pinned=_ran_pinned(t, b), cpu_s=t.get("cpu_s"), wall_s=t.get("wall_s"),
                        threads=t.get("threads"), peak_rss_kb=t.get("peak_rss_kb"), why=t.get("why"),
                        r_over=t.get("r_over"), r_samples=t.get("r_samples"))


def _ran_pinned(t: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether the attempt REALLY ran pinned — the wrapper's own word (taskset missing or refusing leaves it unpinned);
    the batch's asked pin only where the attempt said nothing (review W8)."""
    return bool(t["pinned"]) if t.get("pinned") is not None else bool(b.get("pin", 1))


def task_result(t: dict[str, Any], b: dict[str, Any] | None = None) -> BatchTaskResult:
    pk = t.get("peak_rss_kb")
    return BatchTaskResult(
        index=int(t["idx"]), state=t["state"], attempt=int(t["attempt"] or 0), row=json.loads(t["row_json"]),
        exit_code=t.get("rc"), tail=t.get("tail") or "", stderr_tail=t.get("stderr_tail") or "",
        stdout_path=t.get("stdout_path"), stdout_bytes=t.get("stdout_bytes"), truncated=bool(t.get("truncated")),
        job_id=t.get("job_id"), host=t.get("host"), started_at=t.get("started_at"), settled_by=t.get("settled_by"),
        task_id=t.get("task_id"), peak_rss_mb=round(pk / 1024, 1) if isinstance(pk, int) else None,
        cpu_s=t.get("cpu_s"), wall_s=t.get("wall_s"), nproc=t.get("nproc"), cpus=t.get("cpus"),
        gpu_ids=t.get("gpu_ids"), why=t.get("why"),
        pinned=None if t.get("pinned") is None else bool(t["pinned"]), over_size=_over(t, b),
        srun_steps=None if t.get("srun") is None else bool(t["srun"]))


def gpu_note(app: AppCtx, run: _Run | None, b: dict[str, Any]) -> str:
    """A batch of 0-GPU rows on a GPU block whose kind documents no value that hides every device (all but CUDA's
    empty CUDA_VISIBLE_DEVICES): its rows are NOT kept off the GPUs, and the answer says so (review W7)."""
    if b.get("cores") is None or int(b.get("gpus") or 0) > 0:
        return ""
    m = measure_of(app, run.rt if run is not None else app.shapes.get("compute"), run)
    if m is None or not m.gpu_ids or m.gpu_kind in row_engine.GPU_HIDE_KINDS:
        return ""
    return (f" GPU visibility is not restricted for this batch's rows: the block's {len(m.gpu_ids)} GPU(s) are of "
            f"kind {m.gpu_kind or 'unknown'}, which has no value documented to hide every device — its rows can see "
            "them (pass gpus= to give each row its own).")


def _proposal_of(b: dict[str, Any]) -> SizingProposal | None:
    try:
        d = json.loads(b.get("proposal") or "null")
    except ValueError:
        return None
    return SizingProposal(**d) if isinstance(d, dict) else None


def _sizing_of(app: AppCtx, run: _Run | None, b: dict[str, Any]) -> BatchSizing | None:
    """A sized batch's rows and what the block (as measured) gives them."""
    if b.get("cores") is None:
        return None
    s = sz.Sizing(cores=int(b["cores"]), memory_mb=b.get("memory_mb"), gpus=int(b.get("gpus") or 0),
                  concurrency=b.get("concurrency"), pin=bool(b.get("pin", 1)))
    m = measure_of(app, run.rt if run is not None else app.shapes.get("compute"), run)
    f = sz.fit(m, s) if m is not None else None
    return _sizing_model(s, f=f if f is not None and not f.why_not else None,
                         defaulted=json.loads(b.get("sizing_defaulted") or "[]"))


def _over_note(led: Ledger, bid: str, b: dict[str, Any]) -> str:
    """The settled rows that ran over their size, named, with the resize that fits the rest."""
    if b.get("cores") is None:
        return ""
    over: dict[str, list[int]] = {}
    loose: list[int] = []
    steps: list[int] = []
    for t in led.tasks(bid, states=TERMINAL):
        for what in _over(t, b):
            over.setdefault(what, []).append(int(t["idx"]))
        if b.get("pin", 1) and t.get("pinned") is not None and not t["pinned"]:
            loose.append(int(t["idx"]))
        if t.get("srun"):
            steps.append(int(t["idx"]))

    def rows(idx: list[int]) -> str:
        return ", ".join(str(i) for i in idx[:8]) + ("…" if len(idx) > 8 else "")

    text = ""
    if loose:
        text += (f" Row(s) {rows(loose)} ran NOT pinned (taskset was missing on the node or refused the mask): they "
                 "could use every CPU of the block.")
    if steps:
        text += (f" Row(s) {rows(steps)} ran srun steps: a step runs on CPUs Slurm picks within the block, not the "
                 "row's slot (it may share another row's), and outside the row's memory watch.")
    if over:
        said = "; ".join(f"{what}: row(s) {rows(idx)}" for what, idx in over.items())
        text += (f" Rows ran over their size ({said}) — each result carries its peak_rss_mb, cpu_s and nproc. "
                 f"{_resize_call(bid, int(b.get('gpus') or 0))} sizes the rows still in the backlog.")
    return text


def _status_of(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50) -> BatchStatus:
    led = ledger_of(app)
    b = led.batch(bid)
    c = led.counts(bid)
    run = app.batches.get(bid)
    total = sum(c.values())
    limit = max(1, min(int(limit or 50), 500))
    offset = max(0, int(offset or 0))
    if detail == "page":
        rows = led.tasks(bid, offset=offset, limit=limit)
        nxt = offset + len(rows) if offset + len(rows) < total else None
    elif detail == "failed":
        rows = led.tasks(bid, states=("failed", "lost", "presumed_lost", "submit_unknown"), offset=offset, limit=limit)
        nxt = offset + len(rows) if len(rows) == limit else None
    else:
        rows, nxt = [], None
    state = str(b["state"])
    phase: Any
    if state in ("done", "cancelled", "needs_confirmation", "needs_sizing"):
        phase = state
    elif _held(c) == 0 and c.get("done", 0) + c.get("failed", 0) == 0 and run is not None and run.waiting:
        phase = "waiting"
    else:
        phase = "admitting"
    owner = None
    gone = None
    if run is None and state not in ("done", "cancelled"):
        beat = int(_now() - float(b["heartbeat"] or 0))
        owner = f"pid {b['owner_pid']} on {b['owner_host']} (heartbeat {beat} s ago)"
        holder = led.holder(bid).holder
        heartbeating = time.time() - float(b["heartbeat"] or 0) <= led.lease_stale_s and led.pid_alive(holder.pid)
        if not heartbeating and not led.holder_alive(holder):
            # its server is gone (that pid is dead here): nothing admits for it, whatever its last state said; this
            # server takes the lease over once the heartbeat is stale, and then asks again before sending more
            phase = "needs_confirmation"
            gone = (f"the hpc-bridge server that ran this batch is gone ({owner}); this server takes it over once "
                    f"its heartbeat is {int(led.lease_stale_s)} s old, collects what finished, and sends nothing more "
                    "before the user's yes")
    reason = gone or (b.get("pause_reason") if phase in ("needs_confirmation", "needs_sizing", "cancelled") else (
        run.waiting if run is not None and phase == "waiting" else None))
    parts = [f"{bid}: {c.get('done', 0)} done, {c.get('failed', 0)} failed, {_held(c)} out "
             f"({c.get('in_flight', 0)} in flight), {c.get('backlog', 0)} in the backlog of {total}"]
    for k in ("lost", "presumed_lost", "submit_unknown", "cancelled"):
        if c.get(k):
            parts.append(f"{c[k]} {k.replace('_', ' ')}")
    text = "; ".join(parts) + "."
    if (c.get("presumed_lost") and c.get("backlog") and state not in ("done", "cancelled")
            and facility_caps(app).facility_endpoint):
        # by design (Ledger.reserve's by_sender): a facility endpoint can still deliver it late, and then it runs
        text += (" On a facility endpoint a presumed-lost row keeps its slot (a late delivery can still run it): while "
                 f"such rows fill this batch's window nothing more is admitted — cancel('{bid}') or stop_endpoint ends "
                 "the wait.")
    rec = env_rec(b)
    if phase == "needs_confirmation" and rec is not None and rec.get("unbuildable") and not gone:
        # block environments: a yes cannot mend it — never ask for one that cannot work (review S1)
        text += (f" Paused: {reason}. A yes cannot mend this: the user must change the env — cancel('{bid}', 'abort'), "
                 "then run the batch again with a working env.")
    elif phase == "needs_confirmation":
        text += (f" Paused: {reason}. It resumes only with run_batch(batch_id='{bid}', confirm_spend=True) — ask the "
                 "user first.")
    elif phase == "needs_sizing" and b.get("needs_yes"):
        text += (f" Paused for its size: {reason}. Resume with run_batch(batch_id='{bid}', cores=…, memory_gb=…, "
                 "gpus=…, concurrency=…, confirm_spend=True) once the user has said both — the size and the yes.")
    elif phase == "needs_sizing":
        text += (f" Paused for its size: {reason}. Resume with run_batch(batch_id='{bid}', cores=…, memory_gb=…, "
                 "gpus=…, concurrency=…) once the user has said it; a size that fits this block needs no new yes.")
    text += _over_note(led, bid, b) + gpu_note(app, run, b)
    if phase == "done" and b.get("pilot") and (p := _proposal_of(b)) is not None:
        cores = f"{p.cores} CPU(s)" if p.cores is not None else "no CPU count (no row's CPU-seconds could be read)"
        text += (f" Its rows' use suggests {cores} and {p.memory_gb:g} GB per row (`proposal`; {p.concurrency} at once "
                 "on this block): a size for the next batch.")
    if owner:
        text += f" Another hpc-bridge server holds this batch ({owner}): this is a read of the ledger."
    if c.get("failed") and detail == "summary":
        text += f" status('{bid}', detail='failed') lists the failed rows with their exit codes."
    if run is not None and run.held_by and state == "admitting" and c.get("backlog", 0):
        text += run.held_by
    if run is not None and run.waiting and phase == "admitting" and c.get("backlog", 0) and not run.held_by:
        text += f" Not admitting now: {run.waiting}."
    text += _home_warning(b.get("results_dir"))
    return BatchStatus(
        batch_id=bid, phase=phase, tasks=total, chunk=int(b.get("chunk") or 1), capacity=int(b["capacity"] or 1),
        counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
        results=[task_result(t, b) for t in rows], offset=offset, next_offset=nxt,
        sizing=_sizing_of(app, run, b), proposal=_proposal_of(b),
        results_dir=row_engine.batch_dir(str(b["results_dir"]), bid) if b.get("results_dir") else None,
        blocks_seen=json.loads(b.get("blocks_seen") or "[]"), owner=owner, reason=reason, notice=text,
        env=env_mod.info_of_record(app, rec))


# ---- status() with no id: the ledger's listing -----------------------------------------------------------------------

LIST_MAX = 200                 # entries in one listing page
PREVIEW_CHARS = 60             # a command's preview
STALE_READING_S = 3600.0       # an active job or envelope whose meter reading is older than this is said to be stale
_ACTIVE_ENVELOPE = ("open", "exhausted", "draining")


def _ago(secs: float) -> str:
    s = max(0, int(secs))
    return (f"{s // 86400} d" if s >= 86400 else f"{s // 3600} h" if s >= 3600 else f"{s // 60} min" if s >= 60
            else f"{s} s")


def _preview(text: Any) -> str | None:
    line = " ".join(str(text or "").split())
    return (line if len(line) <= PREVIEW_CHARS else line[:PREVIEW_CHARS - 1] + "…") or None


def _batch_stale(app: AppCtx, led: Ledger, b: dict[str, Any], now: float) -> str | None:
    """Why an active batch looks abandoned, from the ledger alone: its server is gone (the lease's pid dead, its
    heartbeat stale), or its block's config was retired (a stop or a reap). Never acted on here."""
    if any(b["id"] in view.batches for view in app.views()):
        return None   # this server runs it
    why = []
    beat = float(b.get("heartbeat") or 0.0)
    holder = Owner(str(b.get("owner_host") or ""), int(b.get("owner_pid") or 0), b.get("owner_start"))
    if now - beat > led.lease_stale_s and not led.holder_alive(holder):
        why.append(f"its server ({holder}) is gone, last heard from {_ago(now - beat)} ago")
    if b.get("endpoint_id") and b.get("uec_hash") and (r := led.retired(str(b["endpoint_id"]), str(b["uec_hash"]))):
        why.append(f"the block it ran on is gone (its config was retired: {r})")
    return "; ".join(why) or None


def _reading_stale(read_at: Any, now: float) -> str | None:
    if read_at is None:
        return "never read by the meter"
    age = now - float(read_at)
    return f"the meter last read it {_ago(age)} ago" if age > STALE_READING_S else None


def listing(app: AppCtx, *, offset: int = 0, limit: int = 50, facility: str | None = None,
            active_only: bool = False, blocks: bool = True) -> BatchStatus:
    """status() with no id: every batch, Jobs-mode job, envelope, campaign and swarm (an open or closing one active,
    its nodes counted by state, its job and envelope named) in the ledger, active first, then newest first —
    one page of at most LIST_MAX. A READ of the ledger: nothing is ticked, admitted, collected or leased, so a listing
    never starts work, and a record that looks abandoned is said to be (`stale`), never changed. `blocks` False: without
    the compute blocks' reservations and the budgets their yeses opened (hpc_bridge.reach, which names the rest)."""
    try:
        led = ledger_of(app)
    except LedgerError as exc:
        return refused(str(exc))
    now = _now()
    out: list[tuple[float, LedgerEntry]] = []
    for b in led.batches():
        c = led.counts(b["id"])
        active = b["state"] not in ("done", "cancelled") or _held(c) > 0
        counts = {"done": c.get("done", 0), "failed": c.get("failed", 0), "cancelled": c.get("cancelled", 0),
                  "in_flight": _held(c)}
        if c.get("lost"):
            counts["lost"] = c["lost"]
        out.append((float(b["created_at"]), LedgerEntry(
            id=b["id"], kind="batch", facility=b.get("facility"), state=str(b["state"]), active=active,
            created_at=_iso(float(b["created_at"])) or "", tasks=sum(c.values()), counts=counts,
            command=_preview(b.get("command")), stale=_batch_stale(app, led, b, now) if active else None,
            env=env_mod.label(env_rec(b)))))
    from .governance import envelope_spend, is_block_budget  # (governance imports this module)

    envs = {e["id"]: e for e in led.envelopes()}
    for e in envs.values():
        if is_block_budget(e) and not blocks:
            continue
        active = e["state"] in _ACTIVE_ENVELOPE
        why = [w for w in (   # (a block budget is settled by its session's clock and the next stop or yes: never stale)
            f"its deadline passed {_ago(now - float(e['deadline']))} ago" if float(e["deadline"]) < now else None,
            _reading_stale(e.get("metered_at"), now)) if w] if active and not is_block_budget(e) else []
        # status(id)'s own figures, from its job rows — never the columns only an envelope tick writes (a swarm's
        # envelope is never ticked: its listing read "spent 0.0" after its job charged 2.6, the Aurora S3 run)
        spent, committed = envelope_spend(app, e)
        out.append((float(e["created_at"]), LedgerEntry(
            id=e["id"], kind="envelope", facility=e.get("facility"), state=str(e["state"]), active=active,
            created_at=_iso(float(e["created_at"])) or "", spent=spent, committed=committed, cap=float(e["cap"]),
            unit=e.get("unit"), stale="; ".join(why) or None,
            command=_preview("budget for a session's compute blocks only") if is_block_budget(e) else None)))
    for cp in led.campaigns():
        cc = led.campaign_counts(cp["id"])
        held_c = sum(cc.get(k, 0) for k in HOLDING)
        out.append((float(cp["created_at"]), LedgerEntry(
            id=cp["id"], kind="campaign", facility=cp.get("facility"), state=str(cp["state"]),
            active=cp["state"] != "closed", created_at=_iso(float(cp["created_at"])) or "", tasks=sum(cc.values()),
            counts={"done": cc.get("done", 0), "failed": cc.get("failed", 0), "cancelled": cc.get("cancelled", 0),
                    "in_flight": held_c},
            command=_preview(f"up to {cp['max_blocks']} block(s), envelope {cp.get('envelope_id')}"))))
    for sw in led.swarms():   # a swarm beside its job and envelope: its nodes by state, its job and envelope named
        nodes = led.swarm_nodes(sw["id"])
        try:
            terms = json.loads(sw.get("terms") or "{}")
        except (TypeError, ValueError):
            terms = {}
        job = sw.get("job_id") if sw.get("job_id") not in (None, "submitting") else None
        out.append((float(sw["created_at"]), LedgerEntry(
            id=sw["id"], kind="swarm", facility=sw.get("facility"), state=str(sw["state"]),
            active=sw["state"] in ("open", "closing"), created_at=_iso(float(sw["created_at"])) or "",
            tasks=len(nodes) or terms.get("nodes_per_job"),
            counts={s: sum(1 for n in nodes if n["state"] == s) for s in sorted({str(n["state"]) for n in nodes})},
            command=_preview(", ".join(w for w in (
                f"job {job}" if job else None,
                f"envelope {sw['envelope_id']}" if sw.get("envelope_id") else None,
                f"{terms.get('agents')} agent(s)" if terms.get("agents") else None,
                f"queue {terms['queue']}" if terms.get("queue") else None) if w)))))
    for j in led.jobs():
        block = j.get("source") == "pool_block"
        if j.get("source") == "campaign" or (block and not blocks):   # a campaign's reservation: listed as its campaign
            continue
        active = j["state"] in JOB_LIVE
        what = [str(j.get("source") or "submit_job")]   # the ledger keeps a job's script, not its command
        if j.get("array_spec"):
            what.append(f"array {j['array_spec']}")
        if j.get("partition"):
            what.append(f"partition {j['partition']}")
        out.append((float(j["created_at"]), LedgerEntry(
            id=j["id"], kind="job", facility=(envs.get(j["envelope_id"]) or {}).get("facility"),
            state=str(j.get("sched_state") or j["state"]), active=active, created_at=_iso(float(j["created_at"])) or "",
            tasks=int(j.get("tasks") or 1), counts=json.loads(j.get("array_counts") or "{}"),
            command=_preview(", ".join(what)),
            stale=_reading_stale(j.get("metered_at"), now) if active and not block else None,
            env=env_mod.label(env_rec(j)))))
    rows = [e for _at, e in sorted(out, key=lambda x: (not x[1].active, -x[0]))
            if (facility is None or e.facility == facility) and (e.active or not active_only)]
    limit = max(1, min(int(limit or 50), LIST_MAX))
    offset = max(0, int(offset or 0))
    page = rows[offset:offset + limit]
    nxt = offset + len(page) if offset + len(page) < len(rows) else None
    stale = [e for e in rows if e.stale]
    text = (f"The ledger holds {len(rows)} record(s)" + (f" on {facility}" if facility else "")
            + f", {sum(e.active for e in rows)} active (listed first, then newest first); this page shows "
            + (f"{offset + 1}–{offset + len(page)}" if page else "none") + "."
            + (f" More with status(offset={nxt})." if nxt is not None else ""))
    if stale:
        text += (" Active but stale (nothing was changed by listing them): "
                 + "; ".join(f"{e.id} — {e.stale}" for e in stale[:5]) + ("…" if len(stale) > 5 else "")
                 + ". status('<id>') reads one again (a batch whose server is gone is taken over: it collects what "
                   "finished and asks before sending anything more); cancel('<id>') ends it.")
    return BatchStatus(kind="list", phase="listed", entries=page, total=len(rows), offset=offset, next_offset=nxt,
                       notice=text)


# ---- poll_task by Globus task id -------------------------------------------------------------------------------------

def is_task_uuid(task_id: str) -> bool:
    return bool(_UUID.match(str(task_id or "")))


async def poll_uuid(app: AppCtx, task_id: str) -> ShellOutcome | None:
    """poll_task with a Globus task id: a batch row (this process's future, else the ledger), or an interactive task
    the ledger recorded at send — its result by REST. None when the ledger knows nothing of it."""
    try:
        led = ledger_of(app)
    except LedgerError:
        return None
    t = led.task_by_tid(task_id)
    if t is not None:
        run = app.batches.get(str(t["batch_id"]))
        if run is not None:
            _collect(app, run)
            await _rest_pull(app, run)
            t = led.task_by_tid(task_id) or t
        if t["state"] in TERMINAL:
            return ShellOutcome(phase="complete" if t["state"] in ("done", "failed") else "failed",
                                exit_code=t.get("rc"), stdout=t.get("tail") or "",
                                stderr_snippet=t.get("stderr_tail") or "", block_state="warm",
                                notice=f"row {t['idx']} of {t['batch_id']}: {t['state']}"
                                       + (f" ({t['settled_by']})" if t.get("settled_by") else "")
                                       + (f"; the whole stdout is at {t['stdout_path']}"
                                          if t.get("stdout_path") else ""))
        return ShellOutcome(phase="running", block_state="warm", task_id=task_id, globus_task_id=task_id,
                            notice=f"row {t['idx']} of {t['batch_id']} is {t['state'].replace('_', ' ')}; "
                                   f"status('{t['batch_id']}') follows the whole batch")
    it = led.itask(task_id)
    if it is None:
        return None
    client = lookup_client(app)
    got: row_engine.RestResult | None = None
    if client is not None:
        try:
            got = (await asyncio.to_thread(row_engine.collect_rest, client, [task_id])).get(task_id)
        except Exception as exc:  # noqa: BLE001 - the service unreachable: the session dir may still answer
            print(f"hpc-bridge: poll_task {task_id}: REST failed ({exc})", file=sys.stderr)
    if got is not None and got.state == "failed":
        return ShellOutcome(phase="failed", exit_code=1, stderr_snippet=got.error[-4000:], block_state="warm",
                            notice="the task failed (its result from the service)")
    if got is not None and got.state == "success":
        rc, out, err = row_engine.shell_fields(got.result)
        return dispatch.complete_outcome(SimpleNamespace(returncode=rc, stdout=out, stderr=err), "warm")
    # the service cannot answer (no client yet, unreachable, or it has no result: past its window, or not yet
    # delivered) — the session dir the command wrote its rc and tail to may (session_shell.wrap(result_key=…))
    kept = await _session_result(app, it)
    if kept is not None and kept.ended:
        return ShellOutcome(phase="complete", exit_code=kept.rc, stdout=kept.tail, block_state="warm",
                            notice="read from the session dir on the facility (the service had no result for it): the "
                                   "exit code and the output's last 4 kB")
    if kept is not None and kept.over:
        return ShellOutcome(phase="failed", exit_code=None, stdout=kept.tail, block_state="warm",
                            notice=("No exit status, and it cannot be running any more: the service has no result for "
                                    "it (past its window, or never delivered), and the session dir on the facility "
                                    "holds none — the command was killed at its ceiling (its shell with it, before it "
                                    "could write one), or its block ended under it. Its output's last 4 kB as it "
                                    "stood are above. Its cwd and env changes were not saved; before running it "
                                    "again, check what it already did."))
    if client is None:
        return ShellOutcome(phase="running", block_state="cold", task_id=task_id, globus_task_id=task_id,
                            notice="the ledger knows this task, but no Globus client is up yet to look it up: "
                                   "connect_facility first, then poll_task again")
    return ShellOutcome(phase="running", block_state="warm", task_id=task_id, globus_task_id=task_id,
                        notice="the service lists the task as still pending")


@dataclass
class _Kept:
    """What an interactive task left in its session dir: `ended` — its shell wrote its exit status (`rc`) —, `over` —
    it wrote none, and its `until` (a billed shape's: its ceiling plus the kill's margin, session_shell.wrap) has
    passed on the facility's clock, so it cannot be running any more —, and its output's last 4 kB."""

    rc: int | None
    tail: str
    ended: bool
    over: bool


async def _session_result(app: AppCtx, it: dict[str, Any]) -> _Kept | None:
    """An interactive task's rc and output tail from its session dir, read over the free login shape (an SSH
    endpoint's; a facility MEP has no free channel to read it): None when there is none, or no channel."""
    key, root, sid = it.get("result_key"), it.get("state_dir"), it.get("session_id") or "default"
    if not key or not root or not facility_caps(app).has_login_channel:
        return None
    try:
        d = f"{session_shell.Session(str(sid), str(root)).quoted_state_dir()}/results/{shlex.quote(str(key))}"
    except ValueError:
        return None
    cmd = (f'if [ -f {d}/rc ]; then echo "HPCB_RC $(cat {d}/rc)"; fi; '
           f'if [ -f {d}/until ]; then echo "HPCB_UNTIL $(cat {d}/until) $(date +%s)"; fi; '
           f'if [ -f {d}/tail ]; then echo "HPCB_TAIL $(base64 < {d}/tail 2>/dev/null | tr -d \'\\n\')"; fi')
    try:
        res = await app.login_channel.runner(app)(cmd)
    except Exception:  # noqa: BLE001 - no answer from the files either
        return None
    text = res.stdout or ""
    m = re.search(r"^HPCB_RC (\S*)", text, re.M)
    u = re.search(r"^HPCB_UNTIL (\d+) (\d+)", text, re.M)
    over = m is None and u is not None and int(u.group(2)) > int(u.group(1))
    if m is None and not over:
        return None
    t = re.search(r"^HPCB_TAIL (\S*)", text, re.M)
    rc = int(m.group(1)) if m is not None and m.group(1).lstrip("-").isdigit() else None
    return _Kept(rc=rc, tail=row_engine.decode_b64(t.group(1)) if t else "", ended=m is not None, over=over)


def record_interactive(app: AppCtx, task_id: str | None, *, shape: str, session_id: str, result_key: str | None,
                       handle: str | None) -> None:
    """An interactive task the agent may poll by its Globus id after a restart."""
    if not task_id:
        return
    try:
        ledger_of(app).record_itask(str(task_id), endpoint_id=app.state.endpoint_id, shape=shape,
                                    session_id=session_id, result_key=result_key, state_dir=app.scratch_root,
                                    handle=handle)
    except LedgerError:
        pass


_ = (UnknownBatch,)
