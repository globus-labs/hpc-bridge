"""The work queue: many rows fanned out and collected, instead of an agent looping run_shell (vault
`Modules/work_queue.md`). One engine for two records — a batch on the session's own compute block, and a campaign with
the batches on its own pool of blocks.

- **The queue owns the record, a backend the slice.** The rows, every attempt and its settlement, the lease, a
  campaign's states and every pause are the ledger's (hpc_bridge.ledger) and are written here. What may go out now, how
  a task is sent and read, what became of one with no answer: a backend's (`pool_backend`, given by `backends`), which
  answers and never settles or pauses. What a batch and a campaign do differently follows their record, never what they
  run on.
- **Settling.** A result wins whenever it arrives. `lost` needs evidence (a ManagerLost/WorkerLost result, or the
  scheduler saying the block's job ended); where nothing reads the scheduler, `presumed_lost` is a clock that starts at
  evidence a block started, keeps its window slot and is never retried. Retries only for idempotent batches, and only
  on evidence, so the window never overfills the interchange. Any submit error leaves a batch's row `submit_unknown`:
  reconciled against the batch's own task group before an idempotent row is sent again; a non-idempotent one never is.
- **A batch** rides the block the user confirmed (ensure_endpoint_up's floor, or run_batch(confirm_spend=True), the same
  floor), one row a task. A block that ends, a reap, a stop or a server restart pauses it at needs_confirmation; only
  run_batch(batch_id=…, confirm_spend=True) resumes it. A plain status never does.
- **A campaign** has a pool of its own: nothing of it starts before a row is admitted, its config is fixed when it
  opens, and its worst case to the deadline is reserved against the session's budget envelope for its whole life. Its
  window is `max_blocks × nodes × workers` tasks, one worker per block until a result reports how many it has.
- **Chunks** (a campaign's). One row per task until a few rows have been measured, then ⌈60 s ÷ the median row⌉ rows per
  task (at most CHUNK_MAX, at most the backlog's share of the window). A chunk's wrapper starts no row once it is
  CHUNK_SPAN_S old, so a task runs at most CHUNK_SPAN_S + task_walltime_s (+ the wrapper's tail): the pool's drain
  period is the walltime less that and a margin. The rows a chunk never started go back to the backlog unrun.
- **The stop is the campaign's.** An abort retires the pool's config first, drops the backlog, then has the pool's
  backend end it and read what is left. Other campaigns, Jobs-mode jobs and the session's own block are never touched.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
import hashlib
import json
import math
import re
import secrets
import sqlite3
import statistics
import sys
import time
from collections import Counter
from collections.abc import AsyncIterator, Collection
from typing import Any, Literal, cast

from . import (
    backends,
    block_terms,
    counterpart_driver,
    elsewhere,
    governance,
    ledger_session,
    live_work,
    meter,
    pool_terms,
    resources,
    row_engine,
    sched_channel,
    sched_jobs,
    session_shell,
    stewards,
    warmth,
)
from . import envs as env_mod  # block environments (`envs` is a local name below: the ledger's envelopes)
from . import sizing as sz
from .config import _parse_hhmmss
from .context import (
    AppCtx,
    _no_facility_bound,
    facility_caps,
    facility_key,
    fixed_workers,
    scheduler_of,
)
from .ledger import (
    ENVELOPE_ADMITTING,
    HOLDING,
    JOB_LIVE,
    TERMINAL,
    CampaignNotOpen,
    EnvelopeError,
    EnvelopeExhausted,
    Ledger,
    LedgerBusy,
    LedgerError,
    NotLeaseHolder,
    Owner,
    Reserved,
    RetiredConfig,
)
from .models import (
    NAME,
    NATIVE_ID,
    WALLTIME,
    BatchCounts,
    BatchSizing,
    BatchStatus,
    BatchTaskResult,
    BlockFacts,
    CampaignInfo,
    CampaignResult,
    CampaignTerms,
    CancelResult,
    Elsewhere,
    EndpointStatus,
    EnvelopeInfo,
    EnvelopeRequest,
    SizingProposal,
)
from .notices.phrases import _skipped_end
from .pool_backend import (
    Answer,
    Ended,
    Listing,
    OpenPool,
    Pause,
    PoolBackend,
    PoolBusy,
    PoolPlan,
    PoolRefusal,
    PoolSpec,
    Queue,
    Room,
    RowRef,
    Sent,
    SliceFacts,
    Verdict,
    Wait,
    uec_hash,
)
from .pool_terms import drain_period_s, named, terms_of, uec_of, window_of
from .sched_channel import detached_context, fig, iso_utc
from .terms import (
    cost_words,
    own_columns,
)

# ---- pure rules ------------------------------------------------------------------------------------------------------

BATCH_ID = re.compile(r"^batch-[0-9a-f]{12}$")
CAMP_ID = re.compile(r"^camp-[0-9a-f]{12}$")
PRESUME_GRACE_S = 600.0                # a MEP task presumed lost: block evidence + task_walltime_s + this
MAX_LOST_RETRIES = 3                   # how often a row is sent again after a try that gave no exit code
MAX_LOST_RETRIES_OUTLIVED = 2          # … where its block ran on after it: nothing but the row is left to blame
ERROR_BACKOFF_S = 30.0                 # how long a row waits after a try that failed without dying; doubled each time


def presumed_lost(*, admitted_at: float, block_seen_at: float | None, task_walltime_s: float, now: float,
                  grace_s: float = PRESUME_GRACE_S) -> bool:
    """MEP only: a task out with no result is presumed lost once task_walltime_s + the grace have passed since BOTH
    its admission and the first evidence a block started — never counted from the submit alone."""
    if block_seen_at is None:
        return False
    return now - max(admitted_at, block_seen_at) > task_walltime_s + grace_s

CAMPAIGN_STATES = ("open", "paused", "aborting", "closed")
_CAMPAIGN_PHASE = {"open": "open", "paused": "needs_confirmation", "aborting": "draining", "closed": "closed"}


class PoolStateError(ValueError):
    """A campaign event its state does not allow (nothing admits unless open; nothing brings back an aborting or closed
    campaign; only a stop with its evidence settles one)."""


def campaign_step(state: str, event: str, *, at_deadline: str = "drain", past_deadline: bool = False) -> str:
    """The campaign's state after `event` (see the module doc): open → paused (drain, restart, new_session, exhausted,
    deadline with at_deadline drain) → open again only on `resume`, never past the deadline; open or paused → aborting
    (abort, or a deadline with at_deadline abort) → closed on `settled` (the stop's evidence; a paused campaign only
    once its deadline passed); paused → closed on `drained` (its envelope admits nothing more and nothing of it is out
    or listed: review round 2). PoolStateError for what is never allowed."""
    if state not in CAMPAIGN_STATES:
        raise PoolStateError(f"unknown campaign state {state!r}")
    if state == "closed":
        if event in ("resume", "admit"):
            raise PoolStateError("a closed campaign is over: open a new one")
        return "closed"
    if event == "admit":
        if state != "open":
            raise PoolStateError(f"a {state} campaign admits nothing")
        return "open"
    if event == "resume":
        if state != "paused":
            raise PoolStateError(f"a {state} campaign cannot be resumed")
        if past_deadline:
            raise PoolStateError("the campaign's deadline has passed: it cannot be resumed")
        return "open"
    if event == "abort":
        return "aborting"
    if event == "deadline":
        if state == "aborting":
            return "aborting"
        return "aborting" if at_deadline == "abort" else "paused"
    if event in ("drain", "restart", "new_session", "exhausted", "stop"):
        return "aborting" if state == "aborting" else "paused"
    if event == "settled":
        if state == "aborting" or (state == "paused" and past_deadline):
            return "closed"
        raise PoolStateError(f"a {state} campaign is not ended by a read")
    if event == "drained":
        if state == "paused":
            return "closed"
        raise PoolStateError(f"a {state} campaign is not closed by a drain")
    raise PoolStateError(f"unknown campaign event {event!r}")

CHUNK_TARGET_S = 60.0          # a task runs about this long once rows are measured
CHUNK_MAX = 64                 # rows in one task, at most
CHUNK_PROBE = 4                # rows measured before chunks grow (at most this many; the window's, if smaller)


def next_chunk(row_walls: list[float], *, window: int, backlog: int) -> int:
    """Rows per task: 1 until enough rows were measured (the window's worth, at most CHUNK_PROBE, at least 2), then
    ⌈CHUNK_TARGET_S ÷ the median row⌉, at most CHUNK_MAX and at most the backlog's share of the window."""
    walls = [float(w) for w in row_walls if w is not None and float(w) >= 0]
    probe = min(max(int(window), 2), CHUNK_PROBE)
    if len(walls) < probe:
        return 1
    med = statistics.median(walls)
    k = CHUNK_MAX if med <= 0 else math.ceil(CHUNK_TARGET_S / med)
    share = math.ceil(max(0, int(backlog)) / max(1, int(window)))
    return max(1, min(k, CHUNK_MAX, max(1, share)))


# ---- this process's part of a queue ----------------------------------------------------------------------------------

def _now() -> float:
    return time.time()


def _led(app: AppCtx) -> Ledger:
    return ledger_session.ledger_of(app)


def _eid(app: AppCtx) -> str:
    return str(app.state.endpoint_id or "")


def _held(c: dict[str, int]) -> int:
    return sum(c.get(s, 0) for s in HOLDING)


def _out_now(c: dict[str, int]) -> int:
    """Tasks that may still be running: in flight or with a submit of unknown fate (a presumed one does not hold a
    stop, as today on a MEP)."""
    return c.get("in_flight", 0) + c.get("submit_unknown", 0)


def _kind(qid: str) -> str:
    """What a queue's record is, by its id: one batch, or a campaign and all its batches."""
    return "campaign" if qid.startswith("camp-") else "batch"


def _is_campaign(q: Queue) -> bool:
    return _kind(q.id) == "campaign"


def _queue(app: AppCtx, qid: str) -> Queue | None:
    """The queue this process holds, or None."""
    held: dict[str, Queue] = app.campaigns if _kind(qid) == "campaign" else app.batches
    return held.get(qid)


def _held_anywhere(app: AppCtx, qid: str) -> Queue | None:
    """The queue this process holds, whichever facility's view of the session has it: a campaign read while its own
    facility was not connected is held by the one that asked first (`_live`)."""
    return next((q for view in (app, *app.views()) if (q := _queue(view, qid)) is not None), None)


def _ours(app: AppCtx, q: Queue) -> bool:
    """The queue is still the one this process runs. While something waited, another server may have taken its batch
    over (and this one taken it back, as a queue of its own), or its campaign closed: nothing more is sent from it, and
    nothing is settled by what it does not know of."""
    return _held_anywhere(app, q.id) is q


def _record(app: AppCtx, q: Queue) -> dict[str, Any]:
    led = _led(app)
    if not _is_campaign(q):
        return led.batch(q.id)
    camp = led.campaign(q.id)
    if camp is None:
        raise LedgerError(f"no campaign {q.id} in the ledger")
    return camp


def _batches(led: Ledger, q: Queue) -> list[dict[str, Any]]:
    return led.campaign_batches(q.id) if _is_campaign(q) else [led.batch(q.id)]


def _holding(led: Ledger, q: Queue) -> list[dict[str, Any]]:
    """The queue's rows that hold a slot now (in flight, of unknown fate, presumed lost)."""
    return led.campaign_holding(q.id) if _is_campaign(q) else led.tasks(q.id, states=HOLDING)


def _row_key(index: int, attempt: int) -> str:
    """`Queue.sent`'s key for the task of one row's attempt."""
    return f"{index}.{attempt}"


def _key_of(t: dict[str, Any]) -> str:
    """`Queue.sent`'s key for the task a row of the ledger went out in: its chunk, else its own."""
    return str(t["chunk"]) if t.get("chunk") else _row_key(int(t["idx"]), int(t["attempt"]))


def _out(q: Queue) -> set[tuple[int, int]]:
    """The rows' attempts this process holds a handle for."""
    return {(r.idx, r.attempt) for sent in q.sent.values() for r in sent.rows}


def _owner_row(camp: dict[str, Any]) -> Owner:
    return Owner(str(camp.get("owner_host") or ""), int(camp.get("owner_pid") or 0), camp.get("owner_start"))


def _mine(app: AppCtx, camp: dict[str, Any]) -> bool:
    return camp.get("session") == app.session_token


def _elsewhere(app: AppCtx, camp: dict[str, Any]) -> str | None:
    """Why this server cannot run the campaign's pool here, or None. A pool that ends with its endpoint is run where
    that endpoint is bound (its rows, its blocks and its stop are that endpoint's alone); an untied one wherever its
    facility is, on any endpoint with a login channel."""
    eid, fac = camp.get("endpoint_id"), camp.get("facility")
    if camp.get("untied"):
        if facility_key(app) == fac and sched_jobs.reachable(app):
            return None
        return (f"{camp['id']} runs on blocks of its own at {fac}, and this server has no login channel there now: "
                f"connect_facility to {fac} first, with an endpoint hpc-bridge stands up (any one does). "
                "Nothing was sent")
    if app.state.endpoint_id != eid or (fac and facility_key(app) != fac):
        return (f"{camp['id']} runs on endpoint {eid} of {fac or 'its facility'}, and this server is bound to "
                f"{app.state.endpoint_id or 'no endpoint'}: connect_facility to {fac or 'that facility'} first. "
                "Nothing was sent")
    return None


def _live(app: AppCtx, camp: dict[str, Any]) -> Queue:
    """This process's live part of the campaign: one, whichever facility of the session asks. One that was only read on
    another facility, its own not connected then, moves here once this is its own."""
    cid = camp["id"]
    q: Queue | None = app.campaigns.get(cid)
    if q is not None:
        return q
    there = next((v for v in app.views() if cid in v.campaigns), None)
    if there is None:
        q = Queue(cid, backends.for_campaign(app, camp))
    else:
        held: Queue = there.campaigns[cid]
        if _elsewhere(app, camp) is not None:
            return held
        del there.campaigns[cid]
        if held.loop is not None:
            held.loop.cancel()
            held.loop = None
        q = held
    app.campaigns[cid] = q
    return q


def _at_hand(app: AppCtx, camp: dict[str, Any]) -> Queue:
    """The campaign's live part in this process, or, where it has none, an empty one that is not kept: what is only
    asked of its pool needs no more."""
    return _held_anywhere(app, camp["id"]) or Queue(camp["id"], backends.for_campaign(app, camp))


def _pool(app: AppCtx, camp: dict[str, Any]) -> PoolBackend:
    """The campaign's pool: the one its queue runs on, with what it knows here (its last listing, a block near its
    end)."""
    return cast(PoolBackend, _at_hand(app, camp).backend)   # a campaign's rows always run on a pool


def _done_with(q: Queue) -> None:
    """This process is done with the queue: its runners are closed, and a task not handed to the service yet is never
    sent. Best effort: a runner that will not close holds up nothing."""
    try:
        q.backend.close()
    except Exception as exc:  # noqa: BLE001
        print(f"hpc-bridge: {_kind(q.id)} {q.id}: closing its runner failed ({type(exc).__name__}: {exc})",
              file=sys.stderr)


def _adopt(app: AppCtx, bid: str) -> Queue | None:
    """A batch this process does not run: take its lease when the holder is gone (a stale heartbeat, a dead pid on
    this host) — to collect, never to admit: a batch that was admitting asks again (spend lived in that process). None:
    another server holds it, or it is another facility's to run (`live_work.runs_elsewhere`)."""
    if live_work.runs_elsewhere(app, bid) is not None:
        return None
    led = _led(app)
    lease = led.take_lease(bid, ledger_session.owner_of(app), now=_now())
    if not lease.ok:
        return None
    b = led.batch(bid)
    q = app.batches[bid] = Queue(bid, backends.for_batch(app, bid))
    if b["state"] in ("admitting", "needs_sizing"):
        # one waiting for its size owes the yes as well (`pause` keeps it at needs_sizing): a resize alone never
        # resumes it on whatever block this process has confirmed for other work (review R2-I)
        pause(app, bid, f"the hpc-bridge server that ran {bid} stopped (a restart): its spend confirmation lived in "
                        "that process, so admission resumes only on the user's yes")
    _start_loop(app, q)   # what the dead server sent is collected (or presumed) without a tool call
    return q


def _runs_in_another_server(app: AppCtx, b: dict[str, Any]) -> bool:
    """Whether the batch's lease is a live server's other than this one."""
    host, pid, started = str(b.get("owner_host") or ""), int(b.get("owner_pid") or 0), b.get("owner_start")
    return (not ledger_session.owner_of(app).same_as(host, pid, started)
            and _led(app).holder_alive(Owner(host, pid, started)))

WALLS_KEPT = 64


def _walls(camp: dict[str, Any]) -> list[float]:
    try:
        return [float(w) for w in json.loads(camp.get("walls") or "[]")]
    except (TypeError, ValueError):
        return []


def _backlog(led: Ledger, cid: str) -> int:
    """The campaign's rows that may go out now."""
    return sum(led.due(cid).values())


def _chunk_now(led: Any, camp: dict[str, Any]) -> int:
    return next_chunk(_walls(camp), window=window_of(camp), backlog=_backlog(led, camp["id"]))


def _names_of(led: Any, q: Queue, bid: str) -> set[str]:
    if bid not in q.names:
        names = {"index"}
        for row in led.tasks(bid):
            r = json.loads(row["row_json"])
            names |= set(r) if isinstance(r, dict) else {"row"}
        q.names[bid] = names
    return q.names[bid]


# ---- a batch's states: pausing ---------------------------------------------------------------------------------------

# The states a batch is in when a reap of its block pauses it at needs_confirmation, naming the reap
PAUSABLE_STATES = ("admitting", "needs_confirmation", "needs_sizing")


def _yes_too(reason: str) -> str:
    """What a batch waiting for its size says when the user's yes is owed as well (`needs_yes`)."""
    return f" — and it waits for the user's yes too: {reason}"


def pause(app: AppCtx, bid: str, reason: str) -> None:
    """Admission stops until the user's yes (needs_confirmation). A batch whose size is still owed (needs_sizing, or
    the ledger's `size_owed`) stays at needs_sizing — a reap, a wrong-block refusal, a drain or a restart never turns
    it into a plain yes, which would resume it at the size that was the problem (review R2-B) — and owes the yes too
    (`needs_yes`, with this reason): its resize then moves it to needs_confirmation, never straight to admitting."""
    led = _led(app)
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
            ledger_session.journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    elif b["state"] != "needs_confirmation" or b["pause_reason"] != reason:
        led.update_batch(bid, state="needs_confirmation", pause_reason=reason)
        led.event(bid, "batch.pause", {"reason": reason})
        ledger_session.journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    q = app.batches.get(bid)
    if q is not None:
        q.next_block = False   # any pause withdraws the user's yes for the next block: it is asked for again
        q.wake.set()


def pause_all(app: AppCtx, reason: str) -> list[str]:
    """Pause every batch this process admits for (stop_endpoint, before anything is released — callers hold
    app.lock). Returns their ids."""
    out = []
    for bid in list(app.batches):
        try:
            if _led(app).batch(bid)["state"] == "admitting":
                pause(app, bid, reason)
                out.append(bid)
        except LedgerBusy:
            raise   # never a skipped pause: nothing may be released while a batch still admits (RV4 F3)
        except LedgerError:
            continue
    return out


def pause_sizing(app: AppCtx, bid: str, reason: str, *, proposal: sz.Proposal | None = None) -> None:
    """Admission stops at needs_sizing: the rows' size is the user's to give (run_batch(batch_id=…, cores=…, …)); rows
    out run to their end. No spend is involved: the block stays the confirmed one — unless the batch already waited for
    the user's yes (paused, adopted after a restart): that is owed still (`needs_yes`). The size owed is the ledger's
    (`size_owed`), cleared only by a resize."""
    led = _led(app)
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
        ledger_session.journal({"event": "batch.pause", "batch_id": bid, "reason": reason})
    q = app.batches.get(bid)
    if q is not None:
        q.next_block = False
        q.wake.set()


# ---- a campaign's states: its deadline, its envelope -----------------------------------------------------------------

def _set_campaign_state(app: AppCtx, camp: dict[str, Any], event: str, *, reason: str | None = None,
                        recorded: list[str] | None = None) -> dict[str, Any]:
    """The campaign after `event`, on the record. `recorded` gets its new state once that is there: a later step may
    still fail."""
    past = _now() >= float(camp["deadline"])
    new = campaign_step(camp["state"], event, at_deadline=str(camp.get("at_deadline") or "drain"), past_deadline=past)
    fields: dict[str, Any] = {"state": new}
    by_blocks = new == "closed" and _pool(app, camp).meters_blocks
    if new == "paused":
        fields["pause_reason"] = reason or event
    elif new == "open":
        fields.update(pause_reason=None, blocks_before=len(_led(app).campaign_blocks(str(camp["id"]))))
    elif new == "closed":
        fields["closed_at"] = _now()
        fields["close_reason"] = reason or event
        if not by_blocks:   # before the campaign is `closed`: nothing comes back to it after
            _close_reservation(app, camp)
    _led(app).update_campaign(camp["id"], **fields)
    if recorded is not None:
        recorded.append(new)
    if new == "closed":   # what is this process's own, before another write that a busy ledger can cut off
        for view in app.views():   # whichever facility's view of the session holds it
            q = view.campaigns.pop(camp["id"], None)
            if q is not None:
                _drop_sent(app, q)
                _done_with(q)
    if by_blocks:   # after it is `closed`: no block is reserved under a reservation that let go (`_finish_close`)
        governance.close_by_blocks(_led(app), camp)
    _led(app).event(camp["id"], f"campaign.{event}", {"from": camp["state"], "to": new, "reason": reason})
    ledger_session.journal({"event": f"campaign.{event}", "campaign_id": camp["id"], "state": new, "reason": reason})
    return {**camp, **fields}


def _drop_sent(app: AppCtx, q: Queue) -> None:
    """Nothing the campaign sent is waited for any more."""
    for sent in q.sent.values():
        q.backend.dropped(app, sent)
    q.sent.clear()


def _close_reservation(app: AppCtx, camp: dict[str, Any]) -> None:
    """The campaign is over, and no record says what its blocks billed: its reservation ends, held at its worst case
    (as a confirmed block's is at a stop: never less than it could have billed)."""
    led = _led(app)
    j = led.job(camp.get("job_id") or "")
    if j is not None and j.get("state") in ("reserved", "queued", "running"):
        led.update_job(j["id"], state="done", charged=float(j.get("worst_case") or 0.0), committed=0.0,
                       meter_source=meter.RESERVATION, ended_at=_now())


def _finish_close(app: AppCtx, camp: dict[str, Any]) -> None:
    """A closed campaign's reservation lets go, where a busy ledger cut that off after the campaign was `closed`. Done
    again, it changes nothing."""
    if camp["state"] == "closed" and _pool(app, camp).meters_blocks:
        governance.close_by_blocks(_led(app), camp)


def blocks_up(app: AppCtx, camp: dict[str, Any]) -> list[dict[str, Any]]:
    """The campaign's blocks whose job can still bill, by their ledger rows, whatever state the campaign is in. Always
    empty for a pool whose blocks have no rows (`PoolBackend.meters_blocks`): what is left of that one only its backend
    can read."""
    return governance.can_bill(_led(app).campaign_blocks(camp["id"], states=JOB_LIVE), _now())


def _up_words(app: AppCtx, camp: dict[str, Any], up: list[dict[str, Any]]) -> str:
    """Which blocks of the campaign can still bill, until when, and what ends them from here. "" with none."""
    if not up:
        return ""
    own = sched_jobs.user_cancel(up)
    how = f"cancel('{camp['id']}', 'abort') ends them"
    if _elsewhere(app, camp) is not None or app.teardown_task is not None:   # its login channel is going, or gone
        how = (f"nothing here can end them now — connect_facility to {camp['facility']} with an endpoint hpc-bridge "
               f"stands up, then {how}")
    return f" {governance.bills_words(up)}: {how}, or the user's own {own}."


def _spent_words(app: AppCtx, camp: dict[str, Any]) -> str:
    """What a campaign whose blocks are metered has spent, by where the figure comes from. "" for another: its close
    charges the whole it reserved."""
    if not _pool(app, camp).meters_blocks:
        return ""
    led = _led(app)
    e, s = led.envelope(camp.get("envelope_id") or ""), governance.campaign_spend(led, camp)
    unit, more = (e or {}).get("unit") or governance.UNIT, s.held - s.spent
    parts = ([f"{fig(s.clock)} of it by its running blocks' own clocks"] if s.clock > 0 else []) + (
        [f"{fig(s.worst)} of it blocks charged their worst case, never read"] if s.worst > 0 else [])
    return (f" Its blocks spent {fig(s.spent)} {unit}" + (f" ({'; '.join(parts)})" if parts else "")
            + (f", and it holds {fig(more)} more" if more > 1e-9 else "") + ".")


def _refresh_campaign(app: AppCtx, camp: dict[str, Any]) -> dict[str, Any]:
    """The campaign as this server finds it: another session's whose server is gone is paused (its yes lived in that
    session); one past its deadline is drained or aborted, as its envelope says."""
    led = _led(app)
    _finish_close(app, camp)
    if camp["state"] in ("open",) and not _mine(app, camp) and not led.holder_alive(_owner_row(camp)):
        camp = _set_campaign_state(app, camp, "restart", reason="restart")
    e = led.envelope(camp.get("envelope_id") or "")
    if camp["state"] == "open" and e is not None and e["state"] not in ("open", "exhausted"):
        camp = _set_campaign_state(app, camp, "drain", reason="envelope")   # its envelope admits nothing more
    if camp["state"] in ("open", "paused") and _now() >= float(camp["deadline"]) and camp.get("pause_reason") != \
            "deadline":
        camp = _set_campaign_state(app, camp, "deadline", reason="deadline")
    if camp["state"] == "aborting" and not camp.get("abort_at"):   # just now, or its first steps were cut off
        _begin_abort(app, camp)
        camp = led.campaign(camp["id"]) or camp
    if (camp["state"] in ("paused", "aborting") and _now() >= float(camp["deadline"])
            and _pool(app, camp).over_by_clock(app, camp) and not led.campaign_holding(camp["id"])):
        camp = _set_campaign_state(app, camp, "settled", reason="deadline")   # its blocks unreadable: the clock
    return camp


# ---- run_batch: a batch's arguments, its env, its rows' size ---------------------------------------------------------

def refused(reason: str, *, bid: str | None = None, notice: str | None = None) -> BatchStatus:
    return BatchStatus(batch_id=bid, phase="refused", reason=reason,
                       notice=f"Nothing was recorded or started: {reason}" + (f" {notice}" if notice else ""))


def _recorded(app: AppCtx, bid: str, said: str, exc: Exception, *, rows: int = 0) -> BatchStatus:
    """The answer of a call whose record was made (`said`: what is on it) and a later step of which failed: the batch's
    own, never a refusal. Told that nothing was recorded, the caller sends the rows again and each runs twice."""
    try:
        out = _status_of(app, bid)
    except Exception:  # noqa: BLE001 - it cannot be read now either: what this call knows of it
        out = BatchStatus(batch_id=bid, phase="waiting", tasks=rows)
    out.notice = (f"{bid}: {said}. This call could not finish: {_cut_words(exc)}. Do not send its rows again: follow "
                  f"it with status('{bid}', wait_s=60). {out.notice or ''}").strip()
    return out


def _campaign_recorded(app: AppCtx, cid: str, said: str, exc: Exception,
                       terms: CampaignTerms | None) -> CampaignResult:
    """`_recorded` for a campaign, just opened or resumed: its worst case is held, so opened again it is held twice."""
    out = CampaignResult(phase="open", terms=terms)
    with contextlib.suppress(Exception):   # what cannot be read now either is left out
        camp = _led(app).campaign(cid)
        assert camp is not None
        _live(app, camp)
        out.campaign, out.envelope = campaign_info(app, camp), _envelope_of(app, camp)
    out.notice = (f"{cid}: {said}. This call could not finish: {_cut_words(exc)}. Do not open another for the same "
                  f"work: follow it with status('{cid}'), and send its rows with run_batch(command, rows, "
                  f"campaign_id='{cid}').")
    return out


def _cut_words(exc: Exception) -> str:
    """Why a call ended after its record was made. A busy ledger's own text is for one that wrote nothing: it says to
    make the call again."""
    if isinstance(exc, LedgerBusy):
        return "another hpc-bridge process was writing to the ledger"
    return f"{type(exc).__name__}: {str(exc)[:300]}"


def _tasks_out(q: Queue | None, bid: str) -> int:
    """How many tasks of the batch this process has out."""
    return 0 if q is None else sum(any(row.batch_id == bid for row in sent.rows) for sent in q.sent.values())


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
                       sizing=sz.model_of(sizing, missing=missing), notice=f"{lead}{reason}. {_HOW_TO_SIZE}")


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


async def run_batch(app: AppCtx, *, ensure_up: block_terms.EnsureUp, command: str | None = None,
                    rows: list[Any] | None = None, task_walltime_s: float | None = None,
                    results_dir: str | None = None, session_id: str = "default", shape: str = "compute",
                    idempotent: bool = False, confirm_spend: bool = False, batch_id: str | None = None,
                    cores: int | None = None, memory_gb: float | None = None, gpus: int | None = None,
                    concurrency: int | None = None, pin: bool | None = None,
                    pilot: int = 0, env: Any = None, campaign_id: str | None = None,
                    agent_id: str = "") -> BatchStatus:
    if shape != "compute":
        return refused(f"run_batch runs on the compute block (shape='compute'); shape {shape!r} is not served")
    try:
        session_shell.Session(session_id, app.scratch_root)
        row_engine.wrapper_code()   # the row wrapper's file: missing, refused here, before a record or a block
    except (ValueError, RuntimeError) as exc:
        return refused(str(exc))
    if (why := sz.args_why_not(cores, memory_gb, gpus, concurrency, True if pin is None else pin, pilot)) is not None:
        return refused(why)
    if campaign_id is not None:   # the rows go to the campaign's own pool
        if batch_id is not None:
            return refused("run_batch takes a new batch's rows with campaign_id=, never batch_id= with it",
                            bid=batch_id)
        sized_ = any(v is not None for v in (cores, memory_gb, gpus, concurrency, pin)) or bool(pilot)
        return await _run_in_campaign(app, campaign_id, command=command, rows=rows, task_walltime_s=task_walltime_s,
                                   results_dir=results_dir, session_id=session_id, idempotent=idempotent, env=env,
                                   sized=sized_, agent_id=agent_id, confirm_spend=confirm_spend)
    if batch_id is not None and env is not None:   # never silently ignored (review U7)
        return refused(f"a batch's env is fixed when it starts: run_batch(batch_id={batch_id!r}, env=…) cannot change "
                        "it — cancel this batch and run a new one with the env", bid=batch_id)
    if batch_id is not None:   # a resize names only what it changes (review F4): the rest of the stored size stands
        named = {k: v for k, v in (("cores", cores), ("memory_gb", memory_gb), ("gpus", gpus),
                                   ("concurrency", concurrency), ("pin", pin)) if v is not None}
        return await _resume_batch(app, batch_id, ensure_up=ensure_up, confirm_spend=confirm_spend,
                                   resize=named or None)
    pin = True if pin is None else pin
    asked = sz.asked_size(cores, memory_gb, gpus, concurrency, pin)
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
        shape_ = block_terms.partition_shape(app)
        fixed = fixed_workers(app)
        if asked is None:
            return _needs_sizing(rows=len(rows), missing=["cores", "memory_gb", "concurrency"],
                                 reason="no block is confirmed yet, and its size comes from the rows",
                                 facts=sz.facts_of(None, shape_, workers_fixed=fixed))
        if not asked.concurrency:
            return _needs_sizing(rows=len(rows), missing=["concurrency"], sizing=asked,
                                 reason="a block derived from the rows needs a concurrency: how many rows at once",
                                 facts=sz.facts_of(None, shape_, workers_fixed=fixed))
        try:
            derived = sz.derive_block(asked, shape=shape_, workers_fixed=fixed,
                                      whole_gb=facility_caps(app).whole_gb_memory)
        except sz.SizingRefusal as exc:
            return refused(str(exc))
    # a yes starts a block derived from the rows only when an answer of this process quoted exactly it (review round
    # 2: an agent's FIRST call, with the yes the user gave to the session's default terms, had started a derived block
    # no answer named — smaller there; 8 cores × 8 at once is 65 CPUs): otherwise this call quotes it, starting nothing.
    # Exactly it: on this facility, endpoint, partition and account too (`block_terms.quote_key`, review round 3)
    unseen = derived is not None and confirm_spend and block_terms.quote_key(app, derived) not in app.batch_quoted
    st = await ensure_up(app, confirm_spend and not unseen, size=derived)
    if (derived is not None and st.status in ("needs_confirmation", "needs_account")
            and not sz.is_derived(st.block, derived)):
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
                # these terms are now shown: the next yes starts them
                app.batch_quoted.add(block_terms.quote_key(app, derived))
            fixed = fixed_workers(app)
            out.sizing = sz.model_of(asked, derived=True)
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
    if block_wall and wall > block_wall - row_engine.MARGIN_S:
        fits = int(block_wall - row_engine.MARGIN_S)
        return refused(f"task_walltime_s {wall:g} s does not fit the block: its walltime is {int(block_wall)} s, and "
                        f"a task needs task_walltime_s + {row_engine.MARGIN_S:g} s of it left to be admitted, so this "
                        f"batch would never start a row. Ask the user for a longer block (ensure_endpoint_up's "
                        f"walltime=), or rows of at most {fits} s.")
    measure = block_terms.measure_of(app, rt)
    if (why := block_terms.multi_node(rt, measure)) is not None:
        return refused(why, notice=block_terms.MULTI_NODE_NOTE)
    # the rows' size on an approved block: what the call gave, checked against what the block MEASURED; none given
    # on a CPU-only block: 1 CPU each, pinned, the block's share of memory, as many as fit (said so); a GPU block asks
    defaulted: list[str] = []
    sized = asked
    if asked is None and not pilot:
        if measure is not None and measure.gpu_ids:
            return _needs_sizing(rows=len(rows), missing=["cores", "gpus", "memory_gb"],
                                 reason=f"this block has {len(measure.gpu_ids)} GPU(s): say how many each row takes "
                                        "(gpus=0 for none), and its cores and memory",
                                 facts=sz.facts_of(measure, workers_fixed=fixed_workers(app)))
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
            return refused(f.why_not, notice=sz.would_need(asked))
    if measure is not None and not pilot:
        f = sz.fit(measure, sized)
        if f.why_not:
            return refused(f.why_not, notice=sz.would_need(sized))
        memory_mb = f.memory_mb
        if sized.concurrency and f.slots < sized.concurrency:
            capped = (f" At most {f.slots} at once fit this block (bound by its {f.bound_by}), not the "
                      f"{sized.concurrency} asked: {sz.would_need(sized)}.")
    bid = new_id()
    rd = results_dir or f"{app.scratch_root.rstrip('/')}/batches"
    if not row_engine.RESULTS_DIR_RE.match(row_engine.batch_dir(rd, bid)):
        return refused(f"the default results directory {rd!r} cannot be used; pass results_dir=")
    led = _led(app)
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
    owner = ledger_session.owner_of(app)
    block = backends.for_batch(app, bid, rt, ensure_up)
    known = block.facts()
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall,
                  capacity=block_terms.capacity_for(known.workers), results_dir=rd, idempotent=idempotent,
                  endpoint_id=app.state.endpoint_id, uec_hash=uec_hash(rt), session_id=session_id, owner=owner,
                  facility=facility_key(app),   # (the envelopes' key)
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], now=_now(),
                  cores=sized.cores, memory_mb=memory_mb, gpus=sized.gpus, concurrency=sized.concurrency,
                  pin=sized.pin, pilot=pilot, sized=asked is not None or bool(pilot), sizing_defaulted=defaulted,
                  env=env_record, backend=backends.kind_of(block),
                  # what its first check saw (a restart's presumption counts from it)
                  blocks_seen=[known.job] if known.job else [])
    q = app.batches[bid] = Queue(bid, block)
    try:
        async with app.lock:
            admitted = _admit(app, q)
        out = _status_of(app, bid, detail="summary", offset=0, limit=50)
    except Exception as exc:  # noqa: BLE001 - its rows are on the record: said, whatever failed after
        out = _recorded(app, bid, f"its {len(rows)} row(s) are recorded, and go out by themselves", exc,
                        rows=len(rows))
        out.admitted, out.block = _tasks_out(q, bid), st.block
        return out
    finally:   # however this ends, a dropped call too: the rows are the loop's to send
        _start_loop(app, q)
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


async def _run_in_campaign(app: AppCtx, cid: str, *, command: Any, rows: Any, task_walltime_s: Any,
                           results_dir: str | None, session_id: str, idempotent: bool, env: Any, sized: bool,
                           agent_id: str = "", confirm_spend: bool = False) -> BatchStatus:
    """run_batch(…, campaign_id=…): the rows go to the campaign's own pool — never the session's block — with no spend
    question (the campaign's envelope is the approval) when that envelope's yes covers this call (`agent_id`, swarm
    phase 2: another conversation's rows need its own yes, confirm_spend=True); refused while the campaign admits
    nothing."""
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return refused(f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return refused(f"no campaign {cid} in the ledger: open one with open_campaign")
    if sized:
        return refused(f"a campaign's rows take its pool's size (each block's, one worker a row): cores=, "
                              f"memory_gb=, gpus=, concurrency=, pin= and pilot= do not apply to {cid}. Run the rows "
                              "without them, or open a campaign of another size.")
    try:
        command, rows, wall, _names = row_engine.validate(command, rows, task_walltime_s)
    except row_engine.BatchRefusal as exc:
        return refused(str(exc))
    if wall > float(camp["task_walltime_s"]) + 1e-9:
        return refused(f"task_walltime_s {wall:g} is over {cid}'s own task_walltime_s "
                              f"{float(camp['task_walltime_s']):g} (its pool's drain period leaves room for that "
                              "much): split the rows' work, or open a campaign with a longer task_walltime_s")
    if results_dir is not None and not row_engine.RESULTS_DIR_RE.match(results_dir):
        return refused(f"results_dir {results_dir!r} is not a plain absolute path (or one under $HOME / ~)")
    if (why := _elsewhere(app, camp)) is not None:
        return refused(why)
    await _call_pass(app, cid)
    camp = led.campaign(cid) or camp
    if camp["state"] in ("aborting", "closed"):
        return BatchStatus(phase="refused", reason=camp["state"], tasks=len(rows),
                           notice=f"{cid} is {camp['state']}: it admits nothing. Nothing was recorded.")
    if camp["state"] == "paused" or not _mine(app, camp):
        why = camp.get("pause_reason") or ("another session's" if not _mine(app, camp) else "paused")
        return BatchStatus(phase="needs_confirmation", reason=why, tasks=len(rows), notice=(
            f"{cid} admits nothing now ({why}): resume it only on the user's yes — "
            f"open_campaign(campaign_id='{cid}', confirm_spend=True) — then send the rows again. Nothing was "
            "recorded."))
    e = led.envelope(camp.get("envelope_id") or "")
    if e is not None and not governance.covers(e, agent_id):
        if not confirm_spend:
            return BatchStatus(phase="needs_confirmation", reason="envelope_other_agent", tasks=len(rows),
                               notice=governance.another_agents_envelope(e, "rows"))
        governance.add_agent(app, e, agent_id)
    env_rec, env_said, env_refusal = await batch_env(app, env)
    if env_refusal is not None:
        return env_refusal
    bid = new_id()
    rd = results_dir or f"{app.scratch_root.rstrip('/')}/batches"
    if not row_engine.RESULTS_DIR_RE.match(row_engine.batch_dir(rd, bid)):
        return refused(f"the default results directory {rd!r} cannot be used; pass results_dir=")
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall, capacity=window_of(camp), results_dir=rd,
                  idempotent=idempotent, endpoint_id=camp.get("endpoint_id"), uec_hash=camp["uec_hash"],
                  session_id=session_id, owner=ledger_session.owner_of(app), facility=facility_key(app),
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], sized=False, env=env_rec,
                  campaign_id=cid)
    try:
        async with app.lock:
            admitted = _admit_in(app, cid)
        out = _status_of(app, bid)
    except Exception as exc:  # noqa: BLE001 - its rows are on the record: said, whatever failed after
        out = _recorded(app, bid, f"its {len(rows)} row(s) are recorded in {cid}, and go out by themselves", exc,
                        rows=len(rows))
        out.admitted = _tasks_out(app.campaigns.get(cid), bid)
        return out
    finally:   # however this ends, a dropped call too: the rows are the loop's to send
        _start_loop(app, app.campaigns.get(cid))
    out.admitted = admitted
    out.notice = (f"{bid}: {len(rows)} row(s) accepted into {cid}; {admitted} task(s) sent now, at most {out.capacity} "
                  f"out at once ({out.chunk} row(s) a task; the window grows as its blocks report their workers). "
                  f"Results land in {row_engine.batch_dir(rd, bid)}. Follow it with status('{bid}', wait_s=60).") + (
                      f" {out.reason}" if out.phase == "waiting" and out.reason else "") + (
                      f" The batch's env: {env_said}" if env_said else "")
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


def _pilot_then(pilot: int, rows: int) -> str:
    """What a pilot's batch does once its pilot rows ran (review round 2's addendum: a pilot of every row had been said
    to stop for a size, and ran to `done` with no proposal)."""
    if pilot >= rows:
        return ("the batch runs to its end (the pilot is every row): its result reports each row's use (peak_rss_mb, "
                "cpu_s, wall_s) and the size that use suggests (`proposal`) — a size for the next batch")
    return "it stops at needs_sizing with a size proposed from what they used"


def _pilot_done_proposal(app: AppCtx, q: Queue, b: dict[str, Any]) -> None:
    """A pilot batch that ran to its end with its pilot never closed (the pilot was every row): the user's own size
    restored, and the size its rows' use suggests recorded as its `proposal` — the done answer carries it, as a pilot's
    pause does (sizing.pilot_proposal)."""
    led = _led(app)
    bid = q.id
    saved = json.loads(b.get("pilot_saved") or "null")
    if saved:
        led.update_batch(bid, **sz.restored(saved))
    measure = q.backend.measure(app)
    ran = [t for t in led.tasks(bid, states=TERMINAL) if int(t.get("attempt") or 0) > 0]
    if measure is None or not ran:
        return
    p = sz.pilot_proposal([sz.use_of(t) for t in ran], measure, gpus=int((saved or b).get("gpus") or 0))
    led.update_batch(bid, proposal=json.dumps({"cores": p.cores, "memory_gb": p.memory_gb, "gpus": p.gpus,
                                               "concurrency": p.concurrency, "evidence": p.evidence}, default=str))


async def _resume_batch(app: AppCtx, bid: str, *, ensure_up: block_terms.EnsureUp, confirm_spend: bool,
                        resize: dict[str, Any] | None = None) -> BatchStatus:
    """run_batch(batch_id=…): a paused batch resumed, or its rows given another size. What the call put on the record
    before a later step failed is what it answers; a call that recorded nothing raises."""
    recorded: list[str] = []
    try:
        return await _resume_steps(app, bid, ensure_up=ensure_up, confirm_spend=confirm_spend, resize=resize,
                                   recorded=recorded)
    except Exception as exc:
        if not recorded:
            raise
        said = f"{' and '.join(recorded)} {'is' if len(recorded) == 1 else 'are'} recorded"
        return _recorded(app, bid, said + (", and it goes on by itself" if "its resume" in recorded else ""), exc)


async def _resume_steps(app: AppCtx, bid: str, *, ensure_up: block_terms.EnsureUp, confirm_spend: bool,
                        resize: dict[str, Any] | None, recorded: list[str]) -> BatchStatus:
    """`_resume_batch`'s steps. `recorded`: what they have put on the record, in words."""
    if not BATCH_ID.match(bid):
        return refused(f"{bid!r} is not a batch id (batch-<12 hex>)", bid=bid)
    led = _led(app)
    if not led.has_batch(bid):
        return refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: a campaign's batch resumes with its campaign
        return await _resume_in_campaign(app, bid, confirm_spend=confirm_spend)
    owner = ledger_session.owner_of(app)
    if bid not in app.batches:
        if (why := live_work.runs_elsewhere(app, bid)) is not None:
            return refused(why, bid=bid)
        # a batch this process does not run: taken over as a restart's is (`_adopt`) — one that was admitting is paused
        # first, so only the user's yes (confirm_spend) resumes it (rule 4: its spend lived in the dead process)
        if _adopt(app, bid) is None:
            lease = led.holder(bid)
            return refused(f"{bid} is held by another hpc-bridge server ({lease.holder}, heartbeat "
                            f"{int(_now() - lease.heartbeat)} s ago): only that server admits for it. "
                            f"status('{bid}') reads it from here.", bid=bid)
    elif not led.take_lease(bid, owner, now=_now()).ok:
        live_work.let_go(app, bid)
        return refused(f"{bid} is held by another hpc-bridge server now: status('{bid}') reads it from here.", bid=bid)
    b = led.batch(bid)
    if b["state"] in ("done", "cancelled"):
        if resize:   # never ignored without a word (review round 3: a done pilot names "a size for the next batch")
            sizes = ", ".join(f"{k}={v}" for k, v in resize.items())
            return refused(f"{bid} is {b['state']}: it has no rows left to run, so a size changes nothing there — "
                            f"start a new batch with it: run_batch(command=…, rows=…, {sizes})", bid=bid)
        return _status_of(app, bid)
    if (rec := env_mod.record_of(b)) is not None:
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
        old = app.batches.get(bid)
        m = old.backend.measure(app, pre) if old is not None else block_terms.measure_of(app, pre)
        if m is not None and pre is not None:
            if (why := block_terms.multi_node(pre, m)) is not None:
                return refused(why, bid=bid, notice=block_terms.MULTI_NODE_NOTE)
            f = sz.fit(m, merged)
            if f.why_not:
                return refused(f.why_not, bid=bid, notice=sz.would_need(merged))
        led.update_batch(bid, cores=merged.cores, memory_mb=merged.memory_mb, gpus=merged.gpus,
                         concurrency=merged.concurrency, pin=int(merged.pin), sized=1, pilot=0, proposal=None,
                         pilot_saved=None, size_owed=0,
                         sizing_defaulted=json.dumps(["memory_gb"] if merged.memory_mb is None else []))
        recorded.append("its new size")
        led.fresh_tries(bid)   # what killed its rows may be the size they had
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
        size_call = sz.resize_call(bid, int(b.get("gpus") or 0))
        both = (f"its size first, {size_call} — the answer quotes the block it needs — then the user's yes for that "
                f"block: run_batch(batch_id='{bid}', confirm_spend=True)" if unconfirmed else size_call)
        out.notice = (f"{bid} waits for its rows' size ({b['pause_reason']}): {both}. " + (out.notice or "")).strip()
        return out
    if (q := app.batches.get(bid)) is not None and _only_reads_left(app, q, led.counts(bid)) is not None:
        out = _status_of(app, bid)   # nothing for a block to run: a yes starts none
        kept = " Its new size is recorded." if resize is not None else ""
        out.notice = f"Nothing was started for {bid}.{kept} " + (out.notice or "")
        return out
    # its block gone (no block confirmed in this session: a server restart, a stop), a batch whose rows the user sized
    # asks for the block derived from them again, as size first did — never the session's default (review G2)
    again = block_terms.rederive(app, b, pre)
    derived, sized_as = again if again is not None else (None, None)
    quoted = derived is not None and block_terms.quote_key(app, derived) in app.batch_quoted
    asked_yes = not confirm_spend and b["state"] == "needs_confirmation" and not resumes
    if derived is not None and sized_as is not None and (asked_yes or (confirm_spend and not quoted)):
        # the yes is asked for THAT block: its terms first, and a yes starts only a block an answer of this process
        # showed (review round 1: after a restart, a new size and the yes in one call had started a 65-CPU block
        # nobody saw) — a yes for another, or for none shown, is answered with the terms
        st0 = await ensure_up(app, False, size=derived)
        if st0.block is None or not sz.is_derived(st0.block, derived):
            return _no_derived_block(bid, st0, resized=resize is not None)
        app.batch_quoted.add(block_terms.quote_key(app, derived))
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
    if led.batch(bid)["state"] in ("done", "cancelled"):   # its last rows came back, or it was aborted, meanwhile
        out = _status_of(app, bid)
        out.block = st.block
        out.notice = (f"{bid} ended while its block was checked: it admits nothing more. {st.notice or ''} "
                      + (out.notice or "")).strip()
        return out
    if derived is not None and st.status in ("needs_confirmation", "needs_account") and not sz.is_derived(st.block,
                                                                                                       derived):
        return _no_derived_block(bid, st, resized=resize is not None)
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
                      f"{sz.resize_call(bid, int(b.get('gpus') or 0))}. " + (out.notice or "")).strip()
        return out
    h = uec_hash(rt)
    if confirm_spend:
        led.unretire(app.state.endpoint_id, h)   # the user's yes is consent to this block's config again
    q = app.batches.get(bid)
    block = backends.for_batch(app, bid, rt, ensure_up, q.backend if q is not None else None)
    if q is None:
        q = app.batches[bid] = Queue(bid, block)
    elif q.backend is not block:
        # the same queue on another block: what it has out settles through its own handles, one lock covers every pass,
        # and a pass under way goes on with the block the batch runs on now
        q.backend, q.next_block, q.busy_streak, q.waiting, q.held_by = block, False, 0, None, None
        if q.loop is not None:   # it may be deep in a check of the block before: the next one starts afresh
            q.loop.cancel()
            q.loop = None
    try:
        led.update_batch(bid, state="admitting", pause_reason=None, uec_hash=h, endpoint_id=app.state.endpoint_id,
                         cancel_requested=None, needs_yes=None, backend=backends.kind_of(block))
        recorded.append("its resume")
        led.event(bid, "batch.resume", {"by": str(owner)})
        ledger_session.journal({"event": "batch.resume", "batch_id": bid})
        wall = float(led.batch(bid)["task_walltime_s"])
        left = q.backend.facts().left_s
        if confirm_spend and left is not None and not row_engine.admit_ok(left, wall):
            q.next_block = True   # the block in front cannot take a row: the yes is for the next one
            receipt = await _maybe_switch(app, q)
            if receipt is not None:
                st = receipt
        async with app.lock:
            admitted = _admit(app, q)
    finally:   # however this ends, a dropped call too: the batch goes on by itself
        _start_loop(app, q)
    out = _status_of(app, bid)
    out.admitted, out.block = admitted, st.block
    out.notice = f"{bid} resumed: {admitted} admitted now. " + (out.notice or "")
    return out


def _no_derived_block(bid: str, st: EndpointStatus, *, resized: bool) -> BatchStatus:
    """A resume whose block, derived from the rows' size, cannot be asked for: a size the call gave is kept."""
    out = refused("the block derived from the batch's rows cannot be asked for here", bid=bid, notice=st.notice)
    if resized:
        out.notice = f"Its new size is recorded, and nothing was started: {out.reason} {st.notice or ''}".strip()
    return out


async def _resume_in_campaign(app: AppCtx, bid: str, *, confirm_spend: bool) -> BatchStatus:
    """run_batch(batch_id=…) of a campaign's batch: one drained alone (cancel('batch-…', 'drain')) admits again on the
    user's yes while its campaign is open; a batch whose CAMPAIGN is paused resumes with it —
    open_campaign(campaign_id=…, confirm_spend=True)."""
    led = _led(app)
    cid = str(led.batch(bid).get("campaign_id") or "")
    await _call_pass(app, cid)
    b, camp = led.batch(bid), led.campaign(cid)   # as the pass left them: it may have ended the batch
    if camp is None:
        return refused(f"{bid}'s campaign {cid} is not in the ledger", bid=bid)
    if camp["state"] != "open" or not _mine(app, camp):
        out = _status_of(app, bid)
        out.notice = (f"{bid} runs in {cid}, which is {camp['state']}"
                      + (f" ({camp.get('pause_reason')})" if camp.get("pause_reason") else "")
                      + (f": resume the campaign, on the user's yes — open_campaign(campaign_id='{cid}', "
                         "confirm_spend=True)." if camp["state"] == "paused" or not _mine(app, camp) else
                         ": it admits nothing more."))
        return out
    if b["state"] == "needs_confirmation":
        if not confirm_spend:
            out = _status_of(app, bid)
            out.notice = (f"{bid} was drained: it admits again only on the user's yes — run_batch(batch_id='{bid}', "
                          "confirm_spend=True).")
            return out
        led.update_batch(bid, state="admitting", pause_reason=None)
        try:
            async with app.lock:
                _admit_in(app, cid)
            return _status_of(app, bid)
        except Exception as exc:  # noqa: BLE001 - it is resumed on the record: said, whatever failed after
            return _recorded(app, bid, "its resume is recorded, and it goes on by itself", exc)
        finally:
            _start_loop(app, app.campaigns.get(cid))
    return _status_of(app, bid)


# ---- open_campaign: the pool asked for -------------------------------------------------------------------------------

MAX_BLOCKS = 64
MAX_WORKERS = 1024
MIN_IDLE_S = 30.0
MAX_IDLE_S = 86400.0
_POOL_KEYS = frozenset({"max_blocks", "walltime", "task_walltime_s", "partition", "account", "nodes", "cores",
                        "memory_gb", "gpus", "whole_node", "workers_per_node", "max_idletime"})


def _num(v: Any) -> float | None:
    """A number the pool takes: finite (an infinity had reached the drain period's int() and raised), else None."""
    if isinstance(v, bool) or not isinstance(v, int | float) or not math.isfinite(v):
        return None
    return float(v)


def parse_pool(raw: Any) -> PoolSpec:
    """open_campaign's `pool`, checked: every key one hpc-bridge knows, every value plain data — refused by name."""
    if not isinstance(raw, dict):
        raise PoolRefusal("pool is required: {max_blocks, walltime, task_walltime_s, …}")
    for k in raw:
        if k not in _POOL_KEYS:
            why = pool_terms.OWN_KEYS.get(str(k), "a key a campaign's pool does not take")
            raise PoolRefusal(f"pool key {k!r}: {why}. A pool takes {', '.join(sorted(_POOL_KEYS))}")
    mb = raw.get("max_blocks")
    if mb is None:
        raise PoolRefusal("max_blocks is required: the most blocks the pool holds at once")
    if isinstance(mb, bool) or not isinstance(mb, int) or not 1 <= mb <= MAX_BLOCKS:
        raise PoolRefusal(f"invalid max_blocks {mb!r}: a whole number from 1 to {MAX_BLOCKS}")
    wt = raw.get("walltime")
    if wt is None:
        raise PoolRefusal("walltime is required: each block's walltime, HH:MM:SS")
    if not isinstance(wt, str) or not WALLTIME.fullmatch(wt):
        raise PoolRefusal(f"invalid walltime {wt!r}: HH:MM:SS (or D-HH:MM:SS)")
    wall_s = float(_parse_hhmmss(wt))
    if wall_s <= 0:
        raise PoolRefusal(f"invalid walltime {wt!r}: HH:MM:SS, more than 0")
    tw = raw.get("task_walltime_s")
    if tw is None:
        raise PoolRefusal("task_walltime_s is required: the most seconds one row of the campaign may run (it fixes the "
                          "pool's drain_period)")
    tws = _num(tw)
    if tws is None or not 0 < tws <= row_engine.MAX_TASK_WALLTIME_S:
        raise PoolRefusal(f"invalid task_walltime_s {tw!r}: {row_engine.TASK_WALLTIME_WORDS}")
    nodes = raw.get("nodes", 1)
    if nodes is None:
        nodes = 1
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes < 1:
        raise PoolRefusal(f"invalid nodes {nodes!r}: 1")
    if nodes != 1:
        raise PoolRefusal(f"nodes {nodes}: a campaign's pool runs one-node blocks (several of them: max_blocks); "
                          "multi-node pools are not built")
    for k in ("partition", "account"):
        v = raw.get(k)
        if v is not None and (not isinstance(v, str) or not NAME.fullmatch(v)):
            raise PoolRefusal(f"invalid {k} {v!r}: a scheduler name (letters, digits, _ . : -)")
    _upd, bad = resources.requested(cores=raw.get("cores"), memory_gb=raw.get("memory_gb"), gpus=raw.get("gpus"),
                                    whole_node=raw.get("whole_node"))
    if bad is not None:
        raise PoolRefusal(bad)
    wpn = raw.get("workers_per_node")
    if wpn is not None and (isinstance(wpn, bool) or not isinstance(wpn, int) or not 1 <= wpn <= MAX_WORKERS):
        raise PoolRefusal(f"invalid workers_per_node {wpn!r}: a whole number from 1 to {MAX_WORKERS}")
    idle = raw.get("max_idletime")
    if idle is not None:
        iv = _num(idle)
        if iv is None or not MIN_IDLE_S <= iv <= MAX_IDLE_S:
            raise PoolRefusal(f"invalid max_idletime {idle!r}: seconds from {MIN_IDLE_S:g} to {MAX_IDLE_S:g}")
    try:
        drain = drain_period_s(wall_s, tws)
    except PoolRefusal as exc:
        raise PoolRefusal(f"walltime {wt} and task_walltime_s {tws:g}: {exc}") from None
    return PoolSpec(max_blocks=mb, walltime=wt, walltime_s=wall_s, task_walltime_s=tws, drain_period_s=drain,
                    partition=raw.get("partition"), account=raw.get("account"), nodes=1, cores=raw.get("cores"),
                    memory_gb=_num(raw.get("memory_gb")), gpus=raw.get("gpus"), whole_node=raw.get("whole_node"),
                    workers_per_node=wpn, max_idletime=_num(idle))


# ---- open_campaign: the terms, the yes, the record -------------------------------------------------------------------

def _refused_campaign(reason: str, notice: str, **kw: Any) -> CampaignResult:
    return CampaignResult(phase="refused", reason=reason, notice=notice, **kw)


def _plan_refused(exc: PoolRefusal) -> CampaignResult:
    if exc.reason == "needs_account":
        return CampaignResult(phase="needs_account", reason="needs_account", notice=f"Nothing was opened: {exc}.")
    return _refused_campaign(exc.reason, f"Refused, nothing was opened: {exc}")


def _config_shown(wire: dict[str, Any]) -> str:
    """The template keys a pool sends, as a user reads them (`queue=debug, max_blocks=2, …`)."""
    return "the template keys " + ", ".join(f"{k}={v}" for k, v in wire.items())


def _pool_key(app: AppCtx, spec: PoolSpec) -> tuple[Any, ...]:
    return (facility_key(app), json.dumps(spec.asked(), sort_keys=True, default=str))


def _narrowed(theirs: Any, call: Any) -> int | None:
    """An envelope's limit as a call may state it: the envelope's own (the user's consent) — lowered by the call,
    never raised. With no envelope yet the call's is the one the yes approves."""
    vals = [int(v) for v in (theirs, call) if v]
    return min(vals) if vals else None


def _limit_refusal(led: Any, e: dict[str, Any] | None, req: EnvelopeRequest, spec: PoolSpec) -> str | None:
    """The pool against the envelope's other dimensions. With no envelope yet (`e` None) the call's own limits are the
    ones its yes approves, so a larger max_concurrent_blocks is a real way out; inside an open envelope its limits are
    fixed (`_narrowed`), so the ways out are a smaller pool, or waiting for its other campaigns to end — unless the
    limit that binds is the one the call narrowed itself, whose ways out are the call's own (review round 2)."""
    mcb = _narrowed((e or {}).get("max_concurrent_blocks"), req.max_concurrent_blocks) if e else \
        req.max_concurrent_blocks
    if mcb:
        held = sum(int(c["max_blocks"]) for c in led.campaigns(envelope_id=e["id"], states=("open", "paused",
                                                                                          "aborting"))) if e else 0
        theirs = int((e or {}).get("max_concurrent_blocks") or 0)
        need = held + spec.max_blocks
        if e is not None and need > int(mcb) and req.max_concurrent_blocks and (not theirs or need <= theirs):
            return (f"this call's own max_concurrent_blocks {int(req.max_concurrent_blocks)} admits no more: the "
                    f"envelope's campaigns may hold up to {held} block(s) already, and this pool asks for "
                    f"{spec.max_blocks} more ("
                    + (f"the envelope's own limit is {theirs}" if theirs else "the envelope sets none")
                    + f") — call again without it, or with one of at least {need}")
        if need > int(mcb):
            out = (f"the envelope's max_concurrent_blocks is {int(mcb)}: its campaigns may hold up to {held} block(s) "
                   f"already, and this pool asks for {spec.max_blocks} more — ")
            if e is None:
                return out + "ask the user for a larger max_concurrent_blocks, or a smaller max_blocks"
            out += "an open envelope's limit is fixed (a yes cannot change it): "
            if int(mcb) - held >= 1:
                return out + f"ask the user for a smaller pool, a max_blocks of at most {int(mcb) - held}"
            return out + "ask the user to wait until the envelope's other campaigns end, or to end one of them"
    mnb = _narrowed((e or {}).get("max_nodes_per_block"), req.max_nodes_per_block) if e else req.max_nodes_per_block
    if mnb and spec.nodes > int(mnb):
        return f"{spec.nodes} nodes is over the envelope's max_nodes_per_block {int(mnb)}"
    allowed = json.loads((e or {}).get("partitions") or "[]") if e else []
    parts = ([x for x in allowed if not req.partitions or x in req.partitions] if allowed else
             list(req.partitions or []))
    if parts and spec.partition and spec.partition not in parts:
        return f"partition {spec.partition!r} is not one the envelope allows ({', '.join(parts)})"
    return None


def _changed_open(exc: sched_channel.EndpointChanged) -> CampaignResult:
    """An open_campaign one of whose sends was refused because the session's endpoint changed under it: nothing
    opened, recorded or reserved — `busy`, `endpoint_changed`, the same call again only on the same facility."""
    again = " Call open_campaign again with the same arguments." if exc.same_facility else ""
    return CampaignResult(phase="busy", reason="endpoint_changed", notice=f"Not opened, and not refused: {exc}.{again}")


# its envelope's first reading may go over an SSH connection already open: said (review r1, E)
@sched_channel.says_ssh_rides
@sched_channel.binds_call_endpoint(   # its sends: the endpoint it started on
    lambda exc, app, **_kw: _changed_open(exc), tool="open_campaign",
    waiting=lambda exc, app, **_kw: CampaignResult(phase="busy", reason=sched_channel.CALL_IN_FLIGHT,
                                                   notice=f"Not opened, and not refused: {exc}."))
async def open_campaign(app: AppCtx, *, pool: Any = None, envelope: Any = None, confirm_spend: bool = False,
                        campaign_id: str | None = None, agent_id: str = "", exclude_jobs: Any = None
                        ) -> CampaignResult:
    """open_campaign (see the tool). The first call states the terms and opens nothing; the user's yes
    (confirm_spend=True) opens the envelope with the campaign, or — inside this session's open envelope — the campaign
    alone; a campaign that fits that envelope opens on its first call (the envelope is the approval, as for a job) —
    when the envelope's yes covers this call (`agent_id`: its consent key, swarm phase 2; another conversation's
    needs its own yes).
    `exclude_jobs`: as submit_job's — the jobs the user says are not theirs to count, applied with their yes and kept
    on the envelope (review round 2: a campaign had no way past a job of another unit)."""
    if _no_facility_bound(app):
        return _refused_campaign("no_facility", "No facility is connected: connect_facility first. Nothing was opened.")
    if exclude_jobs is not None and (not isinstance(exclude_jobs, list)
                                     or not all(isinstance(x, str) and NATIVE_ID.fullmatch(x) for x in exclude_jobs)):
        return _refused_campaign("invalid",
                                 "Refused, nothing was opened: exclude_jobs is a list of scheduler job ids (the ones "
                                 "the notice names)")
    if (own := governance.own_block_refusal(app, exclude_jobs)) is not None:
        return _refused_campaign("invalid", f"Refused, nothing was opened: {own}")
    if campaign_id is not None:
        if exclude_jobs:
            return _refused_campaign("invalid",
                                     "Refused, nothing was resumed: exclude_jobs goes with a new campaign's open, "
                                     "not a resume (campaign_id), which counts nothing new")
        return await _resume_campaign(app, campaign_id, confirm_spend=confirm_spend, agent_id=agent_id)
    b = backends.for_opening(app)
    if app.state.endpoint_id is None:
        return _refused_campaign("no_facility", "No endpoint is up: connect_facility first. Nothing was opened.")
    try:
        spec = parse_pool(pool)
    except PoolRefusal as exc:
        return _refused_campaign(exc.reason, f"Refused, nothing was opened: {exc}")
    if (no := await b.takes_pools(app)) is not None:
        return _refused_campaign(no.reason, f"Refused, nothing was opened: {no}")
    try:
        req = EnvelopeRequest(**(envelope or {})) if not isinstance(envelope, EnvelopeRequest) else envelope
        governance.check_envelope(req)
        hours = governance._deadline_hours(req)
    except (TypeError, ValueError, sched_channel.JobRefusal) as exc:
        return _refused_campaign("invalid", f"Refused, nothing was opened: the envelope: {exc}")
    if req.at_deadline == "abort" and (why := b.why_no_abort(app)) is not None:
        return _refused_campaign("invalid", f"Refused, nothing was opened: {why}")
    led = _led(app)
    account = spec.account or warmth._seed_uec(app, "compute", session_size=False).get("account") or None
    mine, orphan = governance.find_envelope(app, account)
    if mine is None and orphan is not None:
        return await _offer_again(app, b, orphan, spec, req, confirm_spend=confirm_spend, agent_id=agent_id,
                                  exclude=exclude_jobs)
    if mine is not None and not governance.covers(mine, agent_id):
        if not confirm_spend:
            return CampaignResult(phase="needs_confirmation", reason="envelope_other_agent",
                                  envelope=governance.envelope_info(app, mine),
                                  notice=governance.another_agents_envelope(mine, "campaigns"))
        governance.add_agent(app, mine, agent_id)
    key = _pool_key(app, spec)
    deadline = (float(mine["deadline"]) if mine is not None else
                governance.proposal_deadline(app.campaign_proposals, key, spec.walltime_s, hours))
    try:   # off the event loop: a facility's template renders in a child process
        plan = await asyncio.to_thread(b.plan, app, spec, deadline, req.site_backstop)
    except PoolRefusal as exc:
        return _plan_refused(exc)
    if spec.walltime_s > deadline - _now():
        return _refused_campaign("invalid",
                                 f"Refused, nothing was opened: a block's walltime ({spec.walltime}) does not fit "
                                 "before the envelope's deadline — ask for a longer deadline or a shorter walltime")
    if (why := _limit_refusal(led, mine, req, spec)) is not None:
        return CampaignResult(phase="needs_confirmation", reason="envelope_limit", terms=plan.terms,
                              notice=f"{why}. Nothing was opened.")
    if mine is not None:
        if exclude_jobs and confirm_spend:
            if (why := governance.exclusion_refusal(app, mine, exclude_jobs)) is not None:
                return _refused_campaign("invalid", f"Refused, nothing was opened: {why}")
            mine = sched_jobs.exclude_on_yes(app, mine, exclude_jobs)
        return await _open_in(app, b, mine, plan, limit_blocks=req.max_concurrent_blocks)
    # no envelope of this session here: propose one (the campaign's terms), or open it on the yes (governance.propose)
    p = await governance.propose(app, req, proposals=app.campaign_proposals, key=key, account=account, unit=plan.unit,
                                 worst=plan.terms.worst_case, basis=plan.terms.basis, deadline=deadline,
                                 confirm_spend=confirm_spend, what="campaign", call="open_campaign",
                                 nothing="Nothing was opened.", binds=plan.binds, exclude=exclude_jobs,
                                 readable=b.proves_end)
    if p.answer == "refused":
        return _refused_campaign(p.reason, p.words)
    if p.answer == "ask":
        return CampaignResult(phase="needs_confirmation", reason=p.reason, terms=plan.terms, envelope=p.info,
                              notice=p.words)
    if p.answer == "propose":
        return CampaignResult(phase="needs_confirmation", reason=p.reason, terms=plan.terms, envelope=p.info,
                              user_endpoint_config=dict(plan.shown), notice=(
                                  p.words
                                  + f"This campaign needs the user's yes to a budget envelope first — nothing was "
                                  f"opened or started. The pool: {plan.terms.basis} = at most "
                                  f"{sched_channel.fig_up(plan.terms.worst_case)} {plan.unit}"
                                  f"{cost_words(plan.terms, plan.unit)}; {pool_terms.NO_BLOCK_YET}, up to "
                                  f"{spec.max_blocks} block(s) of {spec.walltime}; {plan.life}. It would send "
                                  f"{_config_shown(plan.shown)}, "
                                  f"and {plan.own} on the yes. The envelope: a cap of "
                                  f"{sched_channel.fig_up(p.cap)} {plan.unit}, deadline {p.info.deadline}, site "
                                  f"backstop {req.site_backstop or 'none'}.{p.note} "
                                  f"{plan.binds} Ask the user; on their yes call open_campaign again with the same "
                                  "arguments and confirm_spend=True."))
    e, refused = governance.open_envelope(app, req, p, account=account, unit=plan.unit, agent_id=agent_id,
                                          exclude=exclude_jobs)
    if e is None:
        return _refused_campaign("envelope_ceiling", (refused.notice if refused is not None else None) or "")
    return await _open_in(app, b, e, plan)


async def _offer_again(app: AppCtx, b: PoolBackend, e: dict[str, Any], spec: PoolSpec, req: EnvelopeRequest, *,
                       confirm_spend: bool, agent_id: str = "", exclude: list[str] | None = None) -> CampaignResult:
    """An envelope another session approved (its server is gone): offered again (`sched_jobs.offer_again`); the yes
    makes it this session's (`sched_jobs.take_offer`), and the campaign opens in it."""
    try:
        plan = await asyncio.to_thread(b.plan, app, spec, float(e["deadline"]), e.get("site_backstop"))
    except PoolRefusal as exc:
        return _plan_refused(exc)
    if not confirm_spend:
        e, info, words = await sched_jobs.offer_again(app, e, need=plan.terms.worst_case, basis=plan.terms.basis,
                                                      what="campaign", call="open_campaign",
                                                      nothing="Nothing was opened.")
        return CampaignResult(phase="needs_confirmation", reason="envelope_new_session", terms=plan.terms,
                              envelope=info, notice=words)
    if (refused := sched_jobs.take_offer(app, e, req.cap, agent_id, exclude,   # the ceiling, as for a job
                                         nothing="Nothing was opened.")) is not None:
        return _refused_campaign(refused.reason or "envelope_ceiling", refused.notice or "")
    return await _open_in(app, b, _led(app).envelope(e["id"]) or e, plan)


def _pool_busy(app: AppCtx, e: dict[str, Any], plan: PoolPlan, wait: tuple[str, str]) -> CampaignResult:
    return CampaignResult(phase="busy", reason=wait[0], terms=plan.terms, envelope=governance.envelope_info(app, e),
                          notice=wait[1])


async def _open_in(app: AppCtx, b: PoolBackend, e: dict[str, Any], plan: PoolPlan, *,
                   limit_blocks: int | None = None) -> CampaignResult:
    """Reserve the campaign's worst case in envelope `e` (BEGIN IMMEDIATE: it fits, or nothing is recorded) — where the
    pool's scheduler can be read, only once what else the user runs has been read into it (`governance.first_reading`),
    and once the backend has made the pool ready (`prepare`); either not done just now answers `busy`, the yes kept on
    the open envelope — then record the campaign with its own block request and build its pool's runner. No task is
    sent, so no block starts."""
    if b.proves_end:   # else nothing reads its scheduler (no channel): its envelope said so
        try:
            e, wait, _read = await governance.first_reading(app, e, call="open_campaign", done="opened")
        except sched_channel.LoginRefusal as exc:   # no Globus login works: refused as submit_job's, the yes kept
            return _refused_campaign("no_login",
                                     sched_channel.login_refusal_words(e, str(exc)[:1000], call="open_campaign",
                                                                       nothing="Refused, nothing was opened:"),
                                     terms=plan.terms, envelope=governance.envelope_info(app, e))
        if wait is not None:
            return _pool_busy(app, e, plan, wait)
    # a yes cannot fix it: refused
    if (why := governance.unit_refusal(e, plan.unit, call="open_campaign")) is not None:
        return _refused_campaign("envelope_unit",
                                 f"Refused: the campaign: {why}. Nothing was opened.{governance.close_words(e)}",
                                 terms=plan.terms, envelope=governance.envelope_info(app, e))
    cid = "camp-" + secrets.token_hex(6)
    try:
        ready = await b.prepare(app, plan, cid, pool_terms.taken(app))
    except PoolRefusal as exc:
        return _plan_refused(exc)
    except PoolBusy as exc:
        # our own login command in the way is over soon: nothing to tell the user
        tail = "" if exc.reason == "login_channel_busy" else (" If it keeps answering this, tell the user."
                                                              + governance.close_words(e))
        return _pool_busy(app, e, plan, (exc.reason, governance.wait_words(e, str(exc), call="open_campaign",
                                                                           done="opened", tail=tail)))
    try:
        # nothing reserved or recorded for an endpoint that went
        if (changed := sched_channel.call_changed(app)) is not None:
            return _changed_open(changed)
        return await _record_open(app, b, e, plan, cid, ready, limit_blocks=limit_blocks)
    finally:
        await stewards.discard(app, ready.steward)   # a campaign not recorded: its steward's mailbox goes


async def _record_open(app: AppCtx, b: PoolBackend, e: dict[str, Any], plan: PoolPlan, cid: str, ready: OpenPool, *,
                       limit_blocks: int | None) -> CampaignResult:
    """`_open_in`'s last step: the worst case reserved in envelope `e`, the campaign `cid` recorded with its own block
    request and its config as sent (`ready`), its steward's row written once it is, and its pool's runner built."""
    led = _led(app)
    eid = _eid(app)
    uh = uec_hash(ready.wire)
    job_id = sched_channel._new_id("job")
    try:
        led.reserve_job(e["id"], job_id, session=app.session_token, worst_case=plan.terms.worst_case,
                        nodes=1, account=plan.account, partition=plan.partition, source="campaign",
                        walltime_s=plan.spec.walltime_s, rate=plan.rate, min_charge_h=plan.min_h,
                        deadline=float(e["deadline"]), blocks=plan.spec.max_blocks, limit_blocks=limit_blocks,
                        **own_columns(app, plan.unit, plan.partition))
    except EnvelopeExhausted as exc:
        info = governance.envelope_info(app, led.envelope(e["id"]) or e)
        if not math.isfinite(exc.held):   # the ledger failed closed on a hold it cannot read: said, never a figure
            return CampaignResult(phase="needs_confirmation", reason="envelope_exhausted", terms=plan.terms,
                                  envelope=info, notice=f"{governance.unreadable_hold(e)} Nothing was opened.")
        smaller = "for a smaller pool (fewer max_blocks) or " if plan.spec.max_blocks > 1 else ""   # none below 1
        return CampaignResult(phase="needs_confirmation", reason="envelope_exhausted", terms=plan.terms, envelope=info,
                              notice=(f"This campaign does not fit envelope {e['id']}, which binds everything "
                                      f"hpc-bridge starts: its worst case is "
                                      f"{sched_channel.fig_up(plan.terms.worst_case)} {plan.unit} "
                                      f"({plan.terms.basis}) and {sched_channel.fig_down(info.remaining)} of "
                                      f"{fig(info.cap)} is left "
                                      f"({exc}). open_campaign cannot raise this envelope's cap. Ask the user "
                                      f"{smaller}to wait for the envelope's other work to end (or to end some of "
                                      "it) — do not split the work to fit. Nothing was opened."))
    except EnvelopeError as exc:
        return CampaignResult(phase="needs_confirmation", reason="envelope_limit", terms=plan.terms,
                              envelope=governance.envelope_info(app, led.envelope(e["id"]) or e),
                              notice=f"The envelope does not admit this campaign: {exc}. Nothing was opened.")
    terms = plan.terms.model_copy(update={"deadline": iso_utc(float(e["deadline"])) or plan.terms.deadline})
    led.add_campaign(cid, facility=facility_key(app), endpoint_id=eid, scheduler=scheduler_of(app),
                     session=app.session_token, owner=ledger_session.owner_of(app), uec=ready.wire, uec_hash=uh,
                     pool=plan.spec.asked(), terms=terms.model_dump(), task_walltime_s=plan.spec.task_walltime_s,
                     walltime_s=plan.spec.walltime_s, max_blocks=plan.spec.max_blocks, nodes=1,
                     workers_per_node=plan.workers, drain_period_s=plan.terms.drain_period_s,
                     max_idletime_s=plan.idle_s, deadline=float(e["deadline"]),
                     at_deadline=str(e.get("at_deadline") or "drain"), envelope_id=e["id"], job_id=job_id,
                     block_request=ready.token, backend=b.name, untied=not b.tied_to_endpoint)
    try:
        return _opened(app, b, e, plan, cid, ready, terms)
    except Exception as exc:  # noqa: BLE001 - it is on the record, its worst case held: said, whatever failed after
        return _campaign_recorded(app, cid, "it is open", exc, terms)
    finally:   # its deadline acts with no tool call (review round 1)
        _start_loop(app, app.campaigns.get(cid))


def _opened(app: AppCtx, b: PoolBackend, e: dict[str, Any], plan: PoolPlan, cid: str, ready: OpenPool,
            terms: CampaignTerms) -> CampaignResult:
    """The answer for a campaign just recorded: its steward's row, and its queue here."""
    led = _led(app)
    if ready.steward is not None:
        stewards.keep_box(app, "campaign", cid, ready.steward)   # its steward's row, now that its record exists
    camp = led.campaign(cid)
    assert camp is not None
    _live(app, camp)
    ledger_session.journal({"event": "campaign.open", "campaign_id": cid, "max_blocks": plan.spec.max_blocks,
                            "worst_case": terms.worst_case})
    info = governance.envelope_info(app, led.envelope(e["id"]) or e)
    starter = _pool(app, camp).starter
    ends = (f"end it with cancel('{cid}', 'drain')"
            + (f" — {plan.no_abort}" if plan.no_abort else f" or cancel('{cid}', 'abort')"))
    return CampaignResult(phase="open", campaign=campaign_info(app, camp), terms=terms, envelope=info,
                          user_endpoint_config=dict(ready.wire), notice=(
        f"{cid} is open in envelope {e['id']} with NO block started: its pool's first block starts with the first row "
        f"admitted. Its own {starter}, up to {plan.spec.max_blocks} block(s) of {plan.spec.walltime} "
        f"({terms.basis}: at most {sched_channel.fig_up(terms.worst_case)} {plan.unit}{cost_words(terms, plan.unit)}); "
        f"{plan.life}. "
        f"Send rows with run_batch(command, rows, "
        f"task_walltime_s ≤ {plan.spec.task_walltime_s:g}, campaign_id='{cid}'); follow it with status('{cid}'); "
        f"{ends}."))


async def _resume_campaign(app: AppCtx, cid: str, *, confirm_spend: bool, agent_id: str = "") -> CampaignResult:
    """open_campaign(campaign_id=…): a paused campaign — a drain, a restart, another session — resumes only on the
    user's yes; the same pool, the same config."""
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return _refused_campaign("invalid", f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return _refused_campaign("invalid", f"no campaign {cid} in the ledger")
    camp = _refresh_campaign(app, camp)
    terms = terms_of(camp)
    if camp["state"] in ("aborting", "closed"):
        return _refused_campaign("closed", f"{cid} is {camp['state']}: it cannot be resumed. Open a new campaign.",
                                 campaign=campaign_info(app, camp), terms=terms)
    if camp["state"] == "open" and _mine(app, camp):
        if (why := _elsewhere(app, camp)) is not None:   # before anything of it is made here
            return _refused_campaign("elsewhere", f"Refused: {why}.", campaign=campaign_info(app, camp), terms=terms)
        _live(app, camp)
        return CampaignResult(phase="open", campaign=campaign_info(app, camp), terms=terms,
                              envelope=_envelope_of(app, camp),
                              notice=f"{cid} is open: nothing to resume.")
    if camp["state"] == "open" and led.holder_alive(_owner_row(camp)):
        return _refused_campaign("invalid",
                                 f"{cid} is run by another hpc-bridge server ({_owner_row(camp)}): only that server "
                                 f"admits for it. status('{cid}') reads it from here.",
                                 campaign=campaign_info(app, camp))
    if _now() >= float(camp["deadline"]):
        return _refused_campaign("closed", f"{cid}'s deadline has passed: it cannot be resumed. Open a new campaign.",
                                 campaign=campaign_info(app, camp), terms=terms)
    if (why := _elsewhere(app, camp)) is not None:
        return _refused_campaign("elsewhere", f"Refused: {why}.", campaign=campaign_info(app, camp), terms=terms)
    e0 = led.envelope(camp.get("envelope_id") or "")
    if e0 is not None and e0.get("approved_by") != app.session_token and governance._owner_alive(app, e0):
        return _refused_campaign("invalid",
                                 f"{cid}'s envelope {e0['id']} is another hpc-bridge session's, whose server still "
                                 f"runs: only that session admits for it. status('{cid}') reads it from here.",
                                 campaign=campaign_info(app, camp), terms=terms)
    if e0 is None or e0["state"] not in ENVELOPE_ADMITTING:   # review round 2: the envelope governs a resume too
        what = f"envelope {e0['id']} is {e0['state']}" if e0 is not None else "envelope is gone from the ledger"
        return _refused_campaign("closed",
                                 f"Refused, nothing was sent: {cid}'s {what} — it admits nothing more, so the "
                                 "campaign cannot be resumed. Open a new campaign (it proposes a new envelope).",
                                 campaign=campaign_info(app, camp), terms=terms, envelope=_envelope_of(app, camp))
    reason = camp.get("pause_reason") or "restart"
    if not confirm_spend:
        return CampaignResult(phase="needs_confirmation", reason="restart" if reason in ("restart", "new_session")
                              else reason, campaign=campaign_info(app, camp), terms=terms,
                              envelope=_envelope_of(app, camp),
                              notice=(f"{cid} is paused ({reason}): it admits nothing until the user says yes again — "
                                      f"open_campaign(campaign_id='{cid}', confirm_spend=True). Its terms are "
                                      "unchanged (the same pool and config)."))
    e = led.envelope(camp.get("envelope_id") or "")
    if e is not None and e.get("approved_by") != app.session_token:
        sched_jobs.take_offer(app, e, None, agent_id)       # rebound at its own cap: the ceiling is not asked again
    elif e is not None:
        governance.add_agent(app, e, agent_id)              # this agent's own yes to the envelope it resumes under
    own = ledger_session.owner_of(app)
    led.update_campaign(cid, session=app.session_token, owner_host=own.host, owner_pid=own.pid,
                        owner_start=own.started, heartbeat=_now())
    recorded: list[str] = []
    try:
        return await _resume_now(app, {**camp, "session": app.session_token}, terms, recorded)
    except Exception as exc:
        if "open" not in recorded:
            raise
        return _campaign_recorded(app, cid, "its resume is recorded", exc, terms)
    finally:   # however this ends: while the campaign is not closed, its rows and its deadline are the loop's
        _start_loop(app, app.campaigns.get(cid))


async def _resume_now(app: AppCtx, camp: dict[str, Any], terms: CampaignTerms | None,
                      recorded: list[str]) -> CampaignResult:
    """`_resume_campaign`'s last step: the campaign, its own by now, open again (`recorded`), and its rows admitted."""
    led, cid = _led(app), str(camp["id"])
    camp = _set_campaign_state(app, camp, "resume", reason=None, recorded=recorded)
    q = _live(app, camp)   # the queue the pause left here, if one did: what it has out, its runner, what its pool said
    q.last_recover = q.last_unsent = 0.0   # the service is asked now
    try:
        async with _one_pass(q, LOCK_WAIT_S):
            await _pull(app, q)
            await _reconcile(app, q)
            _finish(app, q)
    except PassBusy:   # the loop's own pass is asking
        pass
    async with app.lock:
        admitted = _admit_in(app, cid)
    camp = led.campaign(cid) or camp
    if camp["state"] in ("aborting", "closed"):   # by another call, while this one asked the service
        return _refused_campaign("closed", f"{cid} is {camp['state']}: another call ended it while it was being "
                                           "resumed. This call sent nothing. Open a new campaign.",
                                 campaign=campaign_info(app, camp), terms=terms, envelope=_envelope_of(app, camp))
    if camp["state"] == "paused":
        why = str(camp.get("pause_reason") or "drain")
        return CampaignResult(phase="needs_confirmation", reason=why, campaign=campaign_info(app, camp), terms=terms,
                              envelope=_envelope_of(app, camp),
                              notice=(f"{cid} was paused again ({why}) while it was being resumed. This call sent "
                                      f"nothing. To go on, on the user's yes: open_campaign(campaign_id='{cid}', "
                                      "confirm_spend=True)."))
    return CampaignResult(phase="open", campaign=campaign_info(app, camp), terms=terms,
                          envelope=_envelope_of(app, camp),
                          notice=f"{cid} resumed on the user's yes: {admitted} task(s) admitted now.")


# ---- the loop, and one pass ------------------------------------------------------------------------------------------

TICK_S = 2.0
IDLE_TICK_S = 10.0
REST_EVERY_S = 10.0                    # after a restart: how often in-flight rows are pulled by REST
PRESUMED_WATCH_S = 24 * 3600.0         # SSH: how long past its walltime a presumed-lost row alone keeps the loop going
CALL_BUDGET_S = 100.0                  # one status / cancel call's passes, past its wait_s (under every client timeout)
LOCK_WAIT_S = 10.0   # the most a tool call waits for the loop's pass to finish before answering from the ledger


class PassBusy(Exception):
    """A tool call's pass could not start within its budget: another pass holds the queue, the background loop's as a
    rule (a block being confirmed, a slow lookup). The call answers from the ledger instead."""

_BUSY_NOTE = (" A pass of its background loop is still running (a block being confirmed, or a slow lookup), so this "
              "answer is the ledger's view as of now.")


@contextlib.asynccontextmanager
async def _one_pass(q: Queue, wait_s: float | None) -> AsyncIterator[None]:
    """`q.passing`, waited for at most `wait_s` (None: as long as it takes). Raises PassBusy."""
    try:
        await asyncio.wait_for(q.passing.acquire(), timeout=wait_s)
    except TimeoutError:
        raise PassBusy(q.id) from None
    try:
        yield
    finally:
        q.passing.release()


def _start_loop(app: AppCtx, q: Queue | None) -> None:
    if q is None or not app.batch_autoloop or (q.loop is not None and not q.loop.done()):
        return
    # never the starting call's ride list: what the loop reads later is said by no answer
    # (sched_channel.SSH_RIDES, r2 S4)
    q.loop = app.reconciler.start_or_none(_kind(q.id), _loop(app, q.id), key=q.id, context=detached_context())


async def _loop(app: AppCtx, qid: str) -> None:
    """The queue's background pass: collect, admit, and act on what falls due (a campaign's deadline, an abort at it
    included) with no tool call, until nothing more can happen without one (`_rest_s`). It alone waits on `q.wake`, so
    a queue has one loop."""
    while True:
        try:
            await tick(app, qid, lock_wait_s=None)
            rest = _rest_s(app, qid)
        except Exception as exc:  # noqa: BLE001 - a pass that fails is logged; the next one tries again
            print(f"hpc-bridge: {_kind(qid)} {qid} pass failed ({type(exc).__name__}: {exc})", file=sys.stderr)
            q = _queue(app, qid)
            rest = None if q is None else _pace(q)
        q = _queue(app, qid)
        if rest is None or q is None or (q.loop is not None and q.loop is not asyncio.current_task()):
            return
        q.wake.clear()
        try:
            await asyncio.wait_for(q.wake.wait(), timeout=rest)
        except TimeoutError:
            pass


def _pace(q: Queue, *, due: bool = False) -> float:
    """The rest between two passes: short while a task is out here or something is due."""
    return TICK_S if q.sent or due else IDLE_TICK_S


def _rest_s(app: AppCtx, qid: str) -> float | None:
    """How long the loop rests after a pass that went well, or None where it ends. A campaign's goes on until it is
    closed or another session's (its deadline is the loop's to act on). A batch's ends once it admits nothing and
    nothing of it can still settle; one that is over needs its runner no more."""
    q = _queue(app, qid)
    if q is None:
        return None
    led = _led(app)
    if _is_campaign(q):
        camp = led.campaign(qid)
        if camp is None or camp["state"] == "closed" or not _mine(app, camp):
            return None
        return _pace(q, due=camp["state"] == "aborting" or (camp["state"] == "open" and _backlog(led, qid) > 0))
    state = led.batch(qid)["state"]
    if q.sent or state == "admitting" or _still_settling(app, q):
        return _pace(q)
    if state in ("done", "cancelled"):
        _done_with(q)
    return None


def _still_settling(app: AppCtx, q: Queue) -> bool:
    """Something of the batch may still settle without this process's futures — a row in flight it did not send (a
    restart), a submit of unknown fate, on SSH a row presumed lost, whose block's end the scheduler tells — or its slice
    still watches a block that went: the loop keeps going. A row presumed lost keeps it going for PRESUMED_WATCH_S at
    most: the scheduler may never say what became of its block."""
    if q.backend.facts().watching:
        return True
    try:
        led = _led(app)
        c = led.counts(q.id)
        holding = bool(facility_caps(app).personal_route and led.unknown_holding(q.id))
        presumed = led.tasks(q.id, states=("presumed_lost",)) if facility_caps(app).can_meter_scheduler else []
        since = _now() - PRESUMED_WATCH_S - float(led.batch(q.id)["task_walltime_s"])
    except LedgerError:
        return False
    return (bool(c.get("in_flight", 0) + c.get("submit_unknown", 0)) or holding
            or any(float(t["admitted_at"] or 0) > since for t in presumed))


async def tick(app: AppCtx, qid: str, *, deadline: float | None = None,
               lock_wait_s: float | None = LOCK_WAIT_S) -> None:
    """One pass over a queue this process holds: settle what came back, find again what a restart left out, then admit
    what the window has room for. A campaign whose server is gone is held from here on, to be read; another live
    server's is only refreshed. It waits at most `lock_wait_s` for a running pass to end, then raises PassBusy (None:
    the background loop's, which waits its turn). `deadline` (monotonic): a TOOL CALL's pass (`_call_pass`) — it waits
    no longer than that either, never starts a next-block switch or brings a slice up (the loop's, which has no budget
    to keep), and skips the lookups that could outlast it."""
    q = _queue(app, qid)
    if q is None:
        camp = _led(app).campaign(qid) if _kind(qid) == "campaign" else None
        if camp is None:
            return
        if not _reads(app, camp):
            _refresh_campaign(app, camp)
            return
        q = _live(app, camp)
    if deadline is not None:
        left = max(0.0, deadline - time.monotonic())
        lock_wait_s = left if lock_wait_s is None else min(lock_wait_s, left)
    async with _one_pass(q, lock_wait_s):
        await _pass(app, q, deadline)


async def _call_pass(app: AppCtx, qid: str, deadline: float | None = None) -> bool:
    """A tool call's pass, by `deadline` (None: a call's whole budget from now). Returns whether another pass was still
    running: the call's answer is then the record as it stands (`_BUSY_NOTE`)."""
    try:
        await tick(app, qid, deadline=time.monotonic() + CALL_BUDGET_S if deadline is None else deadline,
                   lock_wait_s=LOCK_WAIT_S)
    except PassBusy:
        return True
    return False


def _has_time(deadline: float | None, need_s: float) -> bool:
    return deadline is None or deadline - time.monotonic() >= need_s


async def _no_login(app: AppCtx) -> bool:
    """No Globus login is stored (`login_flow.login_required`, a local read; no flow: no gating)."""
    return app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required)


async def _pass(app: AppCtx, q: Queue, deadline: float | None) -> None:
    """The steps of one pass, in order. Each may wait on something, and calls of the user's run meanwhile: the rest is
    left once the queue is no longer the one here (`_ours`)."""
    campaign = _is_campaign(q)
    if not campaign and _ours(app, q):
        await _keep_batch(app, q, deadline)
    if not _ours(app, q):
        return
    _collect(app, q)
    _finish(app, q)   # what is here already is on the record before anything asks a service
    if campaign:
        await _keep_campaign(app, q)
        if not _ours(app, q):   # it closed
            return
    if _has_time(deadline, 20) and (not campaign or _reads(app, _record(app, q))):
        await _pull(app, q)
        await _reconcile(app, q)
        if not _ours(app, q):
            return
    if not campaign:
        _presume(app, q)
    if _has_time(deadline, 40):
        await _look(app, q)
        if not campaign and _ours(app, q):
            _collect(app, q)   # what came back while the scheduler was asked, whose rows its word left alone
    if deadline is None:
        await _make_ready(app, q)
    if _may_admit(app, q, _record(app, q)):
        async with app.lock:
            if _ours(app, q):
                _admit(app, q)
    if not _ours(app, q):
        return
    _finish(app, q)
    q.backend.passed(app, q)
    if deadline is not None:   # the steps a tool call's pass leaves are the loop's next
        q.wake.set()


async def _keep_batch(app: AppCtx, q: Queue, deadline: float | None) -> None:
    """A batch's lease renewed, and a cancel another server asked for applied. Where another process took the lease,
    this one lets go of the batch: it reads, never admits."""
    led = _led(app)
    if not led.heartbeat(q.id, ledger_session.owner_of(app)):
        live_work.let_go(app, q.id)
    elif (mode := led.batch(q.id).get("cancel_requested")):
        await _apply_cancel(app, q, str(mode), deadline=deadline)


async def _keep_campaign(app: AppCtx, q: Queue) -> None:
    """What this server finds of a campaign (a restart, its envelope, its deadline), and an abort's next step: one at
    the deadline acts with no tool call."""
    camp = _refresh_campaign(app, _record(app, q))
    if camp["state"] == "aborting" and _mine(app, camp) and _now() - q.last_end >= REST_EVERY_S:
        q.last_end = _now()
        await _abort_step(app, camp)


async def _make_ready(app: AppCtx, q: Queue) -> None:
    """The background loop's alone, since it may take minutes: the slice brought to where the next rows can run
    (`RowBackend.ready`), and for a batch the next block that the user's yes covers first."""
    if not _is_campaign(q):
        if await _no_login(app):
            # no Globus login stored (it left while the batch ran): the next block and the block check would reach
            # Globus, and a login armed from here would open a browser with nobody asking — the batch pauses instead,
            # saying how to go on (what is out is still collected)
            if _led(app).batch(q.id)["state"] == "admitting":
                pause(app, q.id, "no Globus login is stored on this machine (it left while the batch ran): call "
                                 "authenticate() and give the user its link, then resume the batch")
            return
        await _maybe_switch(app, q)
    rec, asked = _record(app, q), q.backend
    if not _ours(app, q) or not _may_admit(app, q, rec):
        return
    if _is_campaign(q) and not _backlog(_led(app), q.id):
        return   # a pool starts nothing, and bills nothing, before a row waits for it
    why = await asked.ready(app, q, rec)
    if why is None or q.backend is not asked or not _may_admit(app, q, rec := _record(app, q)):
        return   # (what it says of a block the batch has left is nothing to the one it runs on now)
    if _is_campaign(q):
        _set_campaign_state(app, rec, "drain", reason=why.why)
    else:
        pause(app, q.id, why.why)


def _reads(app: AppCtx, camp: dict[str, Any]) -> bool:
    """Whether this server reconciles the campaign's chunks: not closed, and its own — or its server is gone (a paused
    or aborting campaign a restart left: its finished chunks are collected, so a drain or an abort can end). Never a
    live server's: its own sends may still be on their way."""
    if camp["state"] == "closed":
        return False
    return _mine(app, camp) or not _led(app).holder_alive(_owner_row(camp))


# ---- admission -------------------------------------------------------------------------------------------------------

# A row in flight reaches its worker this long after its admission at most: the submit, the service, the interchange
# (the window admits a row only into a free slot) — independent of the configurable admission margin
# (row_engine.MARGIN_S).
DELIVERY_S = 60.0
# How long past its admission a gone server's row in flight can hold a worker of the block: task_walltime_s + this
# (ledger `_on_block`; ledger.HOLD_MARGIN_S is the same value, a test ties them)
HOLD_MARGIN_S = row_engine.WRAPPER_TAIL_S + DELIVERY_S


def _may_admit(app: AppCtx, q: Queue, rec: dict[str, Any]) -> bool:
    """The record lets rows out: a batch that is admitting; a campaign that is open, this session's, and on the
    endpoint this server is bound to."""
    if _is_campaign(q):
        return rec["state"] == "open" and _mine(app, rec) and _elsewhere(app, rec) is None
    return bool(rec["state"] == "admitting")


def _admit(app: AppCtx, q: Queue) -> int:
    """Admit what may go now (callers hold app.lock: a stop, a switch, a teardown cannot interleave): what the record
    allows, then what the slice has room for, then the rows. Returns how many tasks went out."""
    rec = _record(app, q)
    if _is_campaign(q):   # its deadline or its envelope's end may have come since the pass, or while a call had none
        rec = _refresh_campaign(app, rec)
    if not _may_admit(app, q, rec):
        return 0
    room = q.backend.room(app, q, rec)
    # why nothing goes out now, as this pass finds it: what an earlier one said may hold no more
    q.waiting, q.held_by = room.why if isinstance(room, Wait) else None, None
    if not _is_campaign(q):
        rec = _note_room(app, q, rec, room)
    elif isinstance(room, Pause):
        _set_campaign_state(app, rec, "drain", reason=room.why)
    if not isinstance(room, Room):
        return 0
    row_engine.wrapper_code()   # read before a row is reserved: a missing file raises with nothing changed
    return (_fill_campaign if _is_campaign(q) else _fill_batch)(app, q, rec, room)


def _admit_in(app: AppCtx, cid: str) -> int:
    """`_admit` for a call of the user's on campaign `cid`, which waited since it read the campaign: as the record has
    it now. One that ended meanwhile gets no queue anew."""
    camp = _led(app).campaign(cid)
    return 0 if camp is None or camp["state"] == "closed" else _admit(app, _live(app, camp))


def _note_room(app: AppCtx, q: Queue, b: dict[str, Any], room: Room | Wait | Pause) -> dict[str, Any]:
    """The backend's answer on a batch's record: what it worked out (a size, an environment), a pause, or the window.
    Returns the batch as it stands now: the rows sent next carry it, its env's arch included (SS3)."""
    led = _led(app)
    if room.record:
        led.update_batch(q.id, **room.record)
    if isinstance(room, Pause):
        if room.sizing:
            pause_sizing(app, q.id, room.why, proposal=room.proposal)
        else:
            pause(app, q.id, room.why)
    elif isinstance(room, Room) and room.window != int(b["capacity"] or 0):
        led.update_batch(q.id, capacity=room.window)
    return led.batch(q.id)


def _fill_batch(app: AppCtx, q: Queue, b: dict[str, Any], room: Room) -> int:
    """A batch's window: each free slot takes the next row, a task of its own."""
    led = _led(app)
    bid = q.id
    facts = q.backend.facts()
    try:
        # on a facility endpoint a gone server's row can still be delivered late and run: it holds its slot there
        rows = led.reserve(bid, ledger_session.owner_of(app), room.window, uec_hash=q.backend.config_hash(),
                           now=_now(), block_job=facts.job, margin_s=HOLD_MARGIN_S,
                           by_sender=facility_caps(app).personal_route)
    except RetiredConfig as exc:
        pause(app, bid, f"the block's config was retired ({exc}): a new block needs the user's yes")
        return 0
    except NotLeaseHolder:
        live_work.let_go(app, bid)
        return 0
    q.unsent.update(RowRef(bid, t.index, t.attempt) for t in rows)
    # refused slots its own window had room for: name the batches holding the block's, and the remedy
    q.held_by = _held_by_note(led, bid, rows, q.backend.frees_unknown(app))
    names = _names_of(led, q, bid)
    session = session_shell.Session(str(b["session_id"] or "default"), app.scratch_root)
    return sum(_send(app, q, b, t.index, t.attempt, t.row, names, session, facts, slot=room.slot) for t in rows)


GOES_BY_ITSELF = (" Its next row lost its earlier tries. Its last one is by itself: it goes out once no other is in "
                  "flight.")


def _last_try_note(row: tuple[str, int] | None, bid: str | None = None) -> str:
    """Why nothing goes out beside `row` (batch id, index), which is on its last try, and how to stop waiting for it,
    as batch `bid` is told it. Only the abort is named: a drain lets other rows go beside it, but not another last try,
    and none at all where the window is one task."""
    if row is None:
        return ""
    batch, idx = row
    if batch == bid:
        return (f" The other rows wait for row {idx} of this batch: it lost its earlier tries and is on its last one, "
                f"by itself. They can go out when it has ended; cancel('{batch}', 'abort') ends it, and the batch.")
    return (f" Rows here wait for row {idx} of {batch}: it lost its earlier tries and is on its last one, by itself. "
            f"They can go out when it has ended; cancel('{batch}', 'abort') ends it, and the rest of its batch.")


def _slots_note(led: Ledger, holders: dict[str, int], whose: str, frees: str = "") -> str:
    """Which other batches hold the slots of a shared window (`holders`: batch id -> its rows out), and what frees
    them. A row in flight frees its slot as it settles, and cancel(abort) ends it; a row of unknown fate holds until
    evidence, which no cancel gives: `frees`, what the slice says does."""
    if not holders:
        return ""
    unknown = {h: sum(1 for r in led.unknown_holding(h) if r.get("state") == "submit_unknown") for h in holders}
    named = ", ".join(f"{h} ({n} row(s) out" + (f", {unknown[h]} of them of unknown fate" if unknown[h] else "")
                      + f", {led.batch(h)['state']})" for h, n in list(holders.items())[:5])
    text = f" {whose} window is shared, and other batches hold its slots: {named}."
    if any(n > unknown[h] for h, n in holders.items()):
        text += (" Rows in flight free their slots as they settle, and rows here are admitted then. status('<id>') "
                 "shows such a batch; cancel('<id>', 'abort') ends its rows in flight if the user no longer wants it.")
    if any(unknown.values()):
        text += (" A row of unknown fate (its submit failed; the service may still have queued it) holds its slot "
                 "until there is evidence it cannot run, and cancelling its batch does not free it"
                 + (f": {frees}" if frees else "."))
    return text


def _held_by_note(led: Ledger, bid: str, rows: Reserved, frees: str) -> str | None:
    """Why batch `bid` was refused slots (`reserve`'s answer): a last try that is out; or which other batches hold the
    block's shared window (`reserve`'s own count, `Reserved.holders`), and what frees them — never silently."""
    if rows.last_try is not None:
        return _last_try_note(rows.last_try, bid)
    return (GOES_BY_ITSELF if rows.by_itself else "") + _slots_note(led, rows.holders, "The block's", frees) or None


def _why_it_waits(app: AppCtx, camp: dict[str, Any], bid: str, out: int) -> str:
    """Why rows of batch `bid` of an open campaign wait, `out` of its rows being out: for a last try, or, on theirs,
    for the rows in flight; for what the pool or this server says; else for the other batches, which hold the campaign's
    window."""
    led = _led(app)
    cid = camp["id"]
    if note := _last_try_note(led.last_try_out(cid), bid):
        return note
    holding = led.campaign_holding(cid)
    flying = {str(t["batch_id"]) for t in holding if t["state"] == "in_flight"}
    others = Counter(str(t["batch_id"]) for t in holding if t["batch_id"] != bid)
    if flying and led.only_last_tries(bid):
        return GOES_BY_ITSELF + _slots_note(led, {b: n for b, n in others.items() if b in flying}, "The campaign's")
    if out:
        return ""   # its own rows hold what it has of the window
    q = _held_anywhere(app, cid)
    if _mine(app, camp) and (why := _elsewhere(app, camp) or (q.waiting if q is not None else None)):
        return f" Its rows wait: {why.rstrip('.')}."
    if bid not in led.due(cid):   # none may go out yet: each waits out the time after a failed try
        for row in led.tasks(bid, states=("backlog",), limit=1):
            if (left := float(row["not_before"] or 0) - _now()) > 0:
                return (f" Its rows go out again in {math.ceil(left)} s: their last try failed "
                        f"({str(row['evidence']).rstrip('.')}).")
    return _slots_note(led, others, "The campaign's")


def _send(app: AppCtx, q: Queue, b: dict[str, Any], index: int, attempt: int, row: Any, names: set[str],
          session: session_shell.Session, facts: SliceFacts, *, slot: row_engine.Slot | None = None) -> bool:
    led = _led(app)
    bid = q.id
    env_sh = None
    nonce = None
    if (rec := env_mod.record_of(b)) is not None:   # block environments: the batch's own env, activated in the row
        nonce = _env_nonce(bid, rec, index, attempt)
        env_sh = env_mod.activation_sh(env_mod.activation_of(rec), nonce)
    wall = float(b["task_walltime_s"])
    script = row_engine.task_script(row_engine.substitute(str(b["command"]), row, index, names),
                                    results_dir=row_engine.batch_dir(str(b["results_dir"]), bid), index=index,
                                    attempt=attempt, task_walltime_s=wall, session=session,
                                    fields=row_engine.row_values(row, index, names), slot=slot,
                                    env_sh=env_sh, env_nonce=nonce)
    ref = RowRef(bid, index, attempt)
    try:
        sent = q.backend.send(app, q, (ref,), script, _row_key(index, attempt))
    except Exception as exc:  # noqa: BLE001 - it was never sent (`RowBackend.send`)
        led.settle(bid, index, attempt, "backlog", only_from=("in_flight",))
        q.unsent.discard(ref)
        print(f"hpc-bridge: batch {bid} row {index} was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
        return False
    q.sent[sent.key] = sent
    q.unsent.discard(ref)
    try:   # before the ledger, which may be busy: its answer wakes the loop all the same
        loop, wake = asyncio.get_running_loop(), q.wake
        sent.handle.add_done_callback(lambda _f: loop.call_soon_threadsafe(wake.set))
    except RuntimeError:
        pass
    tid = getattr(sent.handle, "task_id", None)
    known: dict[str, Any] = {"task_id": str(tid)} if tid else {}
    led.settle(bid, index, attempt, "in_flight", only_from=("in_flight",), sent_job=facts.job,
               sent_uec=q.backend.config_hash(), **known)
    c = led.counts(bid)
    left, need = facts.left_s, wall + row_engine.MARGIN_S
    ledger_session.journal({"event": "batch.admit", "batch_id": bid, "index": index, "attempt": attempt, "task_id": tid,
                            "in_flight": _held(c), "capacity": int(led.batch(bid)["capacity"] or 1),
                            "remaining_s": None if left is None else round(left, 1), "need_s": round(need, 1),
                            "job_id": facts.job,
                            # batch row sizing: what the row holds of the block's pool (None: an unsized row, a worker)
                            "cores": slot.cores if slot else None, "memory_mb": slot.memory_mb if slot else None,
                            "gpus": slot.gpus if slot else None})
    return True


def _env_nonce(bid: str, rec: dict[str, Any], index: int, attempt: int) -> str:
    """The activation nonce of one attempt's row (block environments: envs.nonce_for, from the batch record's own
    secret), so this server — or one restarted on the same ledger — believes a refusal only from that attempt's
    activation (review N12), and keeps no table of them (review U9)."""
    return env_mod.nonce_for(rec, bid, int(index), int(attempt))


async def _maybe_switch(app: AppCtx, q: Queue) -> EndpointStatus | None:
    """The next block the user's yes covers (`RowBackend.next_block`), and what asking for it means for the batch.
    Returns the confirming answer (its receipt), or None when nothing was asked for."""
    led = _led(app)
    nxt = await q.backend.next_block(app, q, led.batch(q.id))
    if nxt is None:
        return None
    if nxt.pause is not None:
        pause(app, q.id, nxt.pause.why)
        return nxt.receipt
    if nxt.record:
        led.update_batch(q.id, **nxt.record)
    led.event(q.id, "batch.next_block", {"after": nxt.after})
    ledger_session.journal({"event": "batch.resume", "batch_id": q.id,
                            "reason": f"the next block, after job {nxt.after}"})
    return nxt.receipt

# What one admission pass of a campaign sends at most, in scripts (#354): the SDK sends the tasks of one pass as one
# submission, and Globus Compute refuses a submission over 10 MB (TASK_PAYLOAD_TOO_LARGE; serialized, ~4/3 of the
# scripts). 2 MiB leaves room for two passes that meet. A chunk over what is left gives its last rows back to the
# backlog until it fits; a pass's first chunk always goes (one row, at least), and the next pass sends the rest.
PASS_MAX_BYTES = 2 * 1024 * 1024


def _fill_campaign(app: AppCtx, q: Queue, camp: dict[str, Any], room: Room) -> int:
    """A campaign's window: each free task takes the next chunk of the batch with the fewest tasks out (round robin),
    reserved in the ledger (BEGIN IMMEDIATE: open, this session's, not retired, a free slot) and sent to the pool — at
    most PASS_MAX_BYTES of scripts a pass."""
    led = _led(app)
    cid = camp["id"]
    win = room.window
    sent = 0
    left = PASS_MAX_BYTES
    for _ in range(win):
        due = led.due(cid)
        cands = []
        for b in led.campaign_batches(cid):
            if b["id"] in due:
                out = len({t["chunk"] for t in led.tasks(b["id"], states=HOLDING) if t.get("chunk")})
                cands.append((out, float(b["created_at"]), b))
        if not cands:
            break
        _o, _t, b = min(cands, key=lambda x: (x[0], x[1]))
        k = next_chunk(_walls(camp), window=win, backlog=sum(due.values()))
        chunk = "c" + secrets.token_hex(8)
        try:
            rows = led.reserve_chunk(cid, b["id"], ledger_session.owner_of(app), k, window=win, chunk=chunk,
                                     uec_hash=q.backend.config_hash(), endpoint_id=str(camp.get("endpoint_id") or ""),
                                     session=app.session_token)
        except (CampaignNotOpen, RetiredConfig):
            break
        if not rows:
            break
        refs = [RowRef(b["id"], t.index, t.attempt) for t in rows]
        q.unsent.update(refs)
        session = session_shell.Session(str(b.get("session_id") or "default"), app.scratch_root)
        need = float(b["task_walltime_s"]) + row_engine.WRAPPER_TAIL_S + row_engine.MARGIN_S if room.check_left else 0.0
        build = functools.partial(row_engine.chunk_script, str(b["command"]), results_dir=str(b["results_dir"]),
                                  batch_id=b["id"], task_walltime_s=float(b["task_walltime_s"]), session=session,
                                  names=_names_of(led, q, b["id"]), env_rec=env_mod.record_of(b), chunk=chunk,
                                  need_left_s=need)
        script = build([(t.index, t.attempt, t.row) for t in rows])
        while len(script) > left and len(rows) > 1:   # over what this pass may still send: its last rows go back
            keep = max(1, min(len(rows) - 1, len(rows) * max(0, left) // len(script)))
            _give_back(app, q, refs[keep:])
            rows, refs = rows[:keep], refs[:keep]
            script = build([(t.index, t.attempt, t.row) for t in rows])
        if len(script) > left and sent:   # not one row fits what is left: the next pass sends it
            _give_back(app, q, refs)
            break
        left -= len(script)
        try:
            task = q.backend.send(app, q, tuple(refs), script, chunk)
        except Exception as exc:  # noqa: BLE001 - never sent: the rows go back as they were
            _give_back(app, q, refs)
            print(f"hpc-bridge: campaign {cid} chunk was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
            break
        q.sent[chunk] = task
        q.unsent.difference_update(refs)
        led.update_campaign(cid, last_send_at=_now())
        tid = getattr(task.handle, "task_id", None)
        if tid:
            led.set_task_ids(refs, str(tid))
            task.noted = True
        for t in rows:
            ledger_session.journal({"event": "batch.admit", "batch_id": b["id"], "campaign_id": cid, "index": t.index,
                                    "attempt": t.attempt, "task_id": tid, "chunk": chunk, "rows": len(rows),
                                    "in_flight": led.chunks_out(cid), "capacity": win})
        sent += 1
    if sent:
        led.update_campaign(cid, heartbeat=_now())
        _note_sends(app, q)
    return sent


def _give_back(app: AppCtx, q: Queue, rows: Collection[RowRef]) -> None:
    """Rows reserved and never handed to the backend, back as they were: to the backlog, or as their batch ended."""
    led = _led(app)
    for row in rows:
        led.unsend(*row, state=_ended_state(led.batch(row.batch_id)))
        q.unsent.discard(row)


# ---- what came back --------------------------------------------------------------------------------------------------

def _drop(app: AppCtx, q: Queue, sent: Sent) -> None:
    q.sent.pop(sent.key, None)
    q.backend.dropped(app, sent)


def _id_of(sent: Sent) -> str | None:
    """The service's id for a send, once it gave one (the SDK's submitter thread sends, and the service answers, after
    the submit returned)."""
    tid = getattr(sent.handle, "task_id", None)
    return str(tid) if tid else None


def _note_sends(app: AppCtx, q: Queue) -> None:
    """What the service has said of this process's sends, on the record as soon as it exists: each task's id on its
    rows, and every task group they went out in — a server that restarts finds its tasks by them. A campaign's
    `last_send_at` is the moment of the actual send, which the abort's grace counts from."""
    led = _led(app)
    for sent in q.sent.values():
        tid = _id_of(sent)
        if tid is None or sent.noted:
            continue
        led.set_task_ids([row for row in sent.rows if (t := led.task(row.batch_id, row.idx)) is not None
                          and int(t["attempt"] or 0) == row.attempt and not t.get("task_id")], tid)
        sent.noted = True
        if _is_campaign(q):
            led.update_campaign(q.id, last_send_at=_now())
    for tg in q.backend.facts().groups:
        if tg not in q.groups:
            led.add_task_group(q.id, tg)
            q.groups.add(tg)


def _collect(app: AppCtx, q: Queue) -> None:
    """Every send of this process's that came back, into the ledger, and what a pass before this one never sent."""
    _give_back(app, q, sorted(q.unsent))
    back = [sent for sent in q.sent.values() if sent.handle.done()]
    _note_sends(app, q)
    for sent in back:
        answer = _came_back(app, q, sent)
        if answer is not None:
            _settle(app, q, sent.key, answer, sent)
        _drop(app, q, sent)   # only once its rows are on the record: a busy ledger raises, and the next pass reads it


def _came_back(app: AppCtx, q: Queue, sent: Sent) -> Answer | None:
    """What a send that came back says of its rows. None: nothing more now — the channel failed, not the task, so its
    slot is kept and `_pull` finds its result; or a batch's row whose submit never got an id, settled here."""
    if sent.handle.cancelled():   # asked first: a handle of asyncio's raises no Exception for it
        if _id_of(sent) is None:   # the service never had it (its runner was closed first), so it ran nothing
            return Answer(unstarted=[row.idx for row in sent.rows])
        q.last_recover = 0.0   # it had: the task may run
        return None
    try:
        got = sent.handle.result()
    except Exception as exc:  # noqa: BLE001 - what it means for the rows is the backend's to say
        said = f"{type(exc).__name__}: {exc}"
        if _id_of(sent) is None:   # its submit failed: there is no id to find its result by
            if _is_campaign(q):
                return Answer(error=said)
            # its POST may still have reached the service (S4)
            _fate_unknown(app, *sent.rows[0], f"the submit failed: {said[:300]}")
            return None
        answer = q.backend.failure(exc)
        if answer is None:
            q.last_recover = 0.0   # now
        return answer
    try:
        return q.backend.read(app, q, sent, got)
    except Exception as exc:  # noqa: BLE001 - it never can be read, and unsettled it would stop every pass here
        return Answer(error=f"its result could not be read ({type(exc).__name__}: {exc})")


def _fate_unknown(app: AppCtx, bid: str, index: int, attempt: int, evidence: str) -> None:
    """A row of a batch whose task may be at the service with no id of ours for it: it holds its slot, and a stop."""
    _led(app).settle(bid, index, attempt, "submit_unknown", only_from=("in_flight",), evidence=evidence,
                     unknown_since=_now(), unheld=None)
    ledger_session.event(bid, "batch.settle", index, attempt, "submit_unknown")


def _settle(app: AppCtx, q: Queue, key: str, answer: Answer, sent: Sent | None = None) -> None:
    """One task's answer into the ledger: a campaign's task is a chunk of rows, a batch's one row. `sent`: the task as
    this process sent it (None: pulled by REST, or after a restart — which block it ran on is not known here, so it
    vouches for none)."""
    if _is_campaign(q):
        _settle_chunk(app, q, key, answer, sent)
    else:
        index, attempt = map(int, key.split("."))
        _settle_row(app, q, index, attempt, answer, sent)


def _outcome(rep: row_engine.TaskReport) -> tuple[str, str]:
    """How a row that ran ended, and what says so (`settled_by`)."""
    if rep.cancelled:
        return "cancelled", f"evidence: the {row_engine.CANCEL_MARKER} marker (cancel abort)"
    if rep.no_space:
        return "failed", "result: too little free space in the results directory"
    if rep.error:
        return "failed", f"result: {rep.error}"
    if rep.why == "memory":
        return "failed", f"result: killed at its memory (rc {row_engine.MEMORY_RC})"
    if rep.timed_out:
        return "failed", "result: the wrapper's own timeout (rc 124)"
    return "done" if rep.rc == 0 else "failed", "result"


def _report_fields(rep: row_engine.TaskReport) -> dict[str, Any]:
    """A row's own result as the ledger keeps it, its use measured inside its block among it."""
    return {"rc": rep.rc, "tail": rep.tail[-row_engine.TAIL_BYTES:],
            "stderr_tail": rep.stderr_tail[-row_engine.STDERR_TAIL_BYTES:],
            "stdout_path": rep.stdout_path, "stdout_bytes": rep.stdout_bytes, "truncated": int(bool(rep.truncated)),
            "job_id": rep.job, "host": rep.host, "workers": rep.workers, "remaining_s": rep.remaining_s,
            "started_at": rep.started, "wall_s": rep.wall_s, "cpu_s": rep.cpu_s, "peak_rss_kb": rep.peak_rss_kb,
            "why": rep.why, "nproc": rep.nproc, "cpus": rep.cpus, "gpu_ids": rep.gpu_ids}


def _no_answer(app: AppCtx, bid: str, index: int, attempt: int, why: str, /, *, retry: str | None,
               evidence: str | None = None, event: str = "lost", died: bool = False, outlived: bool = False,
               **about: Any) -> None:
    """A row whose result will never come: sent again, on the evidence `retry`, where that is given (its batch is
    idempotent), else lost, saying `why`; and lost too after MAX_LOST_RETRIES more tries.
    `died`: a worker had it, and what ran it went away. The row may be what ends its worker or its block each time, so
    the last of its tries (MAX_LOST_RETRIES_OUTLIVED once its block `outlived` it) goes out by itself (`Ledger.reserve`,
    `Ledger.due`), and a row that only stood beside such a one is not lost with it.
    Else its task failed as a whole, which is no one row's doing: each try waits longer than the one before
    (ERROR_BACKOFF_S), so that a short outage does not use them up, and the last goes out with the others."""
    led, tries = _led(app), dict[str, float]()
    if retry is not None:
        row = led.task(bid, index) or {}
        n = int(row.get("lost_tries") or 0) + 1
        tries = {"lost_tries": n,
                 "last_try": int(died and n >= (MAX_LOST_RETRIES_OUTLIVED if outlived else MAX_LOST_RETRIES))}
        if row.get("last_try") or (n > MAX_LOST_RETRIES and not died):
            files = f"{row_engine.batch_dir(str(led.batch(bid)['results_dir']), bid)}/tasks/{index}/"
            retry, event = None, "lost"
            why = evidence = (
                f"it was sent to a worker {n} times and no try left an exit code, so it is not sent again. Run it by "
                f"itself, with more memory, and look at its files in {files}. The last try: {why}" if died else
                f"it was sent {n} times and no try gave a result, so it is not sent again. The last one failed as a "
                f"whole, which no size of the row changes: fix what its error names, then send the row again. The "
                f"error: {why}")
        elif not died:
            tries["not_before"] = _now() + ERROR_BACKOFF_S * 2 ** (n - 1)
    if retry is not None:
        led.settle(bid, index, attempt, "backlog", only_from=HOLDING, evidence=retry, **tries)
    else:
        led.settle(bid, index, attempt, "lost", only_from=HOLDING, settled_by=f"evidence: {why}",
                   evidence=why if evidence is None else evidence, **tries)
    ledger_session.event(bid, "batch.settle", index, attempt, event, **about)


def _ended_state(b: dict[str, Any]) -> str:
    return "cancelled" if b.get("cancel_requested") == "abort" or b["state"] == "cancelled" else "backlog"


def _settle_chunk(app: AppCtx, q: Queue, chunk: str, answer: Answer, sent: Sent | None = None) -> None:
    """A chunk's answer: its rows settled from their own results, the rows it never started back to the backlog
    (cancelled once their batch is), a duplicate attempt holding its slot as submit_unknown (its first copy's result is
    still to come), the block's workers and job learnt, the rows' walls kept for the next chunk's size. A row its chunk
    said nothing of is lost, on that evidence."""
    led = _led(app)
    camp = led.campaign(q.id) or {}
    walls = _walls(camp)
    rows = [r for r in led.chunk_rows(chunk) if r["state"] in HOLDING]
    if rows:
        bid = rows[0]["batch_id"]
        b = led.batch(bid)
        by = {(r["idx"], int(r["attempt"])): r for r in rows}
        _note_chunk_blocks(led, camp, bid, answer, by)
        done: set[tuple[int, int]] = set()
        for rep in answer.reports:
            key = (rep.index, rep.attempt)
            if key not in by:
                continue
            done.add(key)
            if rep.duplicate:
                led.settle(bid, rep.index, rep.attempt, "submit_unknown", only_from=HOLDING, unknown_since=_now(),
                           evidence="a duplicate attempt (a retried send ran it twice): its first copy's result is "
                                    "still to come")
                continue
            state, why = _outcome(rep)
            led.settle(bid, rep.index, rep.attempt, state, only_from=HOLDING, settled_by=why, **_report_fields(rep))
            ledger_session.event(bid, "batch.settle", rep.index, rep.attempt, state, campaign_id=q.id,
                                 job_id=rep.job, rc=rep.rc)
            if rep.wall_s is not None:
                walls.append(float(rep.wall_s))
        for i in answer.unstarted:
            r = next((x for x in rows if x["idx"] == i), None)
            if r is not None and (i, int(r["attempt"])) not in done:
                led.unsend(bid, i, int(r["attempt"]), state=_ended_state(b))
                done.add((i, int(r["attempt"])))
        q.backend.learn(app, q, sent, answer)
        why = answer.error or "its task ended with no result for it"
        again = bool(b.get("idempotent")) and _ended_state(b) == "backlog"
        died = answer.error is None or answer.lost   # any other error is the whole chunk's
        for idx, attempt in by:
            if (idx, attempt) not in done:
                _no_answer(app, bid, idx, attempt, why[:390], retry=why if again else None, evidence=why[:400],
                           died=died, outlived=answer.outlived, campaign_id=q.id, why=why[:200])
        led.update_campaign(q.id, walls=json.dumps(walls[-WALLS_KEPT:]))


def _note_chunk_blocks(led: Ledger, camp: dict[str, Any], bid: str, answer: Answer,
                       by: Collection[tuple[int, int]]) -> None:
    """The blocks the chunk's rows (`by`) ran on, and their workers, on the record BEFORE any of them is settled: an
    answer read again after a busy ledger finds none of them out, and a block nothing names may still bill."""
    ran = [rep for rep in answer.reports if (rep.index, rep.attempt) in by and not rep.duplicate]
    near = answer.near_end.job if answer.near_end is not None else None   # it took the chunk, though it ran nothing
    seen = json.loads(camp.get("blocks_seen") or "[]")
    new = [job for job in dict.fromkeys([*(rep.job for rep in ran), near]) if job and job not in seen]
    for job in new:
        led.add_block_seen(bid, job)
    upd: dict[str, Any] = {"blocks_seen": json.dumps([*seen, *new])} if new else {}
    workers = next((int(rep.workers) for rep in reversed(ran) if rep.workers), None)
    if workers and workers != camp.get("workers_seen"):
        upd["workers_seen"] = workers
    if upd:
        led.update_campaign(camp["id"], **upd)


def _settle_failure(app: AppCtx, q: Queue, index: int, attempt: int, text: str, *, lost: bool,
                    outlived: bool) -> None:
    """The service said the row's task failed. `lost`: its word names a worker or a manager that died."""
    led = _led(app)
    if lost:
        b = led.batch(q.id)
        again = bool(b["idempotent"]) and _ended_state(b) == "backlog"
        _no_answer(app, q.id, index, attempt, text[:200], evidence=text[:1000], died=True, outlived=outlived,
                   retry=f"retry on evidence: {text[:300]}" if again else None, event="retry" if again else "lost")
        return
    led.settle(q.id, index, attempt, "failed", only_from=HOLDING, settled_by="result", tail=text[-4000:],
               evidence=text[:1000])
    ledger_session.event(q.id, "batch.settle", index, attempt, "failed")


def _settle_row(app: AppCtx, q: Queue, index: int, attempt: int, answer: Answer, sent: Sent | None = None) -> None:
    """The answer of the task that is one row of a batch."""
    led = _led(app)
    bid = q.id
    if answer.unstarted:   # it was never sent
        led.unsend(bid, index, attempt, state=_ended_state(led.batch(bid)))
        return
    if answer.error is not None:
        _settle_failure(app, q, index, attempt, answer.error, lost=answer.lost, outlived=answer.outlived)
        return
    if answer.refused is not None:   # it reached ANOTHER block than the one it went out on and ran nothing
        state = _ended_state(led.batch(bid))
        led.settle(bid, index, attempt, state, only_from=HOLDING, evidence=answer.refused)
        q.backend.learn(app, q, sent, answer)
        if answer.pause is not None:
            pause(app, bid, answer.pause.why)
        else:
            ledger_session.event(bid, "batch.settle", index, attempt, state,
                                 reason="refused on a block it was not sent to")
        return
    rc, out, err = answer.shell or (None, "", "")
    if not answer.reports:
        led.settle(bid, index, attempt, "failed", only_from=HOLDING, rc=rc, settled_by="result",
                   tail=(out or "")[-row_engine.TAIL_BYTES:], stderr_tail=(err or "")[-row_engine.STDERR_TAIL_BYTES:],
                   evidence="the task's wrapper printed no result line")
        ledger_session.event(bid, "batch.settle", index, attempt, "failed")
        return
    rep = answer.reports[0]
    q.backend.learn(app, q, sent, answer)
    if rep.rc == env_mod.ENV_RC and (rec := env_mod.record_of(led.batch(bid))) is not None:
        nonce = _env_nonce(bid, rec, index, attempt)
        ref = env_mod.refusal(rep.rc, rep.stderr_tail or err, nonce) or env_mod.refusal_mark(rep.env_refused, nonce)
        if ref is not None:   # its env refused it on its node, before its command: it ran nothing
            _env_refused(app, q, index, attempt, rec, ref)
            return
    if rep.duplicate:   # this task was a second copy of an attempt that already ran: its own result is elsewhere
        led.settle(bid, index, attempt, "submit_unknown", only_from=("in_flight",),
                   evidence="a duplicate of this attempt answered; the one that ran is reconciled from the task group",
                   unknown_since=_now(), unheld=None)
        return
    if rep.slot_busy:
        _slot_busy(app, q, index, attempt)
        return
    if rep.why in ("lock_dir", "tmpdir") and rep.ran is not True:
        _lock_dir_refused(app, q, index, attempt, rep)
        return
    q.busy_streak = 0
    fields = {**_report_fields(rep),
              "threads": rep.threads, "oom_kills": rep.oom_kills,   # batch row sizing
              "pinned": None if rep.pinned is None else int(rep.pinned), "r_samples": rep.r_samples,
              "r_over": rep.r_over, "srun": None if rep.srun is None else int(rep.srun)}
    state, by = _outcome(rep)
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
    led.settle(bid, index, attempt, state, only_from=HOLDING, settled_by=by, **fields)
    ledger_session.event(bid, "batch.settle", index, attempt, state, rc=rep.rc, job_id=rep.job,
                         remaining_s=rep.remaining_s)
    if pilot_kill:
        _pilot_killed(app, q, index, b, rep)
    elif default_kill and "memory_gb" in json.loads(b.get("sizing_defaulted") or "[]"):
        _default_memory_killed(app, q, index, b, rep)   # the batch's memory is still a default: ask for a size

SLOT_BUSY_BACKOFF_S = 15.0             # a row a busy slot sent back waits this long × the block's busy streak
SLOT_BUSY_PAUSE = 3                    # consecutive busy rows on the block: the batch pauses, naming why


def _slot_busy(app: AppCtx, q: Queue, index: int, attempt: int) -> None:
    """The row found no free slot on its node and ran nothing: back to the backlog, after a backoff that grows with the
    block's busy streak (never a spin); the third in a row pauses the batch, saying why — a slot the server does not
    know of is held (a row an earlier server left, a process left running)."""
    led = _led(app)
    bid = q.id
    streak = q.busy_streak + 1
    if led.settle(bid, index, attempt, "backlog", only_from=HOLDING,
                  evidence="no free slot on its node within the claim wait: it ran nothing",
                  not_before=_now() + SLOT_BUSY_BACKOFF_S * streak):
        q.busy_streak = streak   # once settled, and once a row: the answer is read again where the ledger was busy
    ledger_session.event(bid, "batch.settle", index, attempt, "slot_busy")
    if q.busy_streak >= SLOT_BUSY_PAUSE:
        on_job = q.backend.facts().job
        job = f" (job {on_job})" if on_job else ""
        pause(app, bid, f"{q.busy_streak} rows in a row found no free slot on the block's node{job}, though the "
                        "ledger has room: something hpc-bridge does not know of holds its CPUs or GPUs — a row an "
                        "earlier server sent, or a process a row left running. Find it (run_shell: ps -eo "
                        "pid,pgid,etime,args), end it, then resume with "
                        f"run_batch(batch_id='{bid}', confirm_spend=True)")
        q.busy_streak = 0


def _env_refused(app: AppCtx, q: Queue, index: int, attempt: int, rec: dict[str, Any],
                 ref: env_mod.Refused) -> None:
    """The row's env refused it on its node (block environments): it ran nothing, so it goes back to the backlog, never
    failed. A built env gone from its root (a scratch purge) is rebuilt on the login node (free) and admission waits
    for it; one whose build failed there is rebuilt on the user's yes, once (review S1). What no rebuild and no yes can
    mend — built only for another architecture than the node's, the user's line failing there, a directory not the
    user's alone, a record whose text this server does not hold — pauses the batch for good, saying the env must change
    (`_env_unusable`)."""
    led = _led(app)
    bid = q.id
    led.settle(bid, index, attempt, "backlog", only_from=HOLDING,
               evidence=f"its env {ref.key} refused it on its node ({ref.why}): it ran nothing")
    ledger_session.event(bid, "batch.settle", index, attempt, "env_refused")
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
    record, words = env_mod.unusable(rec, why)
    _led(app).update_batch(bid, **record)
    pause(app, bid, words)


def _lock_dir_refused(app: AppCtx, q: Queue, index: int, attempt: int, rep: row_engine.TaskReport) -> None:
    """The row's node refused its slot lock directory (`why: lock_dir`: it could not be made — a full or read-only
    /tmp — or it is not this user's private one): it ran nothing, so it goes back to the backlog, never failed; and the
    batch pauses naming the directory and the cause, as a busy slot's pause does — every row sent to that node would be
    refused the same way until someone fixes it (review R2-C). The same for a node whose TMPDIR cannot hold the row's
    output pipes (`why: tmpdir`: a `mktemp -d` or `mkfifo` that failed — review round 2)."""
    led = _led(app)
    bid = q.id
    what = "its output pipes in the node's TMPDIR" if rep.why == "tmpdir" else "its node's slot lock directory"
    led.settle(bid, index, attempt, "backlog", only_from=HOLDING,
               evidence=f"refused by {what}, it ran nothing: {rep.error or 'no reason given'}")
    ledger_session.event(bid, "batch.settle", index, attempt, rep.why or "lock_dir")
    on = f" on {rep.host}" if rep.host else ""
    on_job = rep.job or q.backend.facts().job
    job = f" (job {on_job})" if on_job else ""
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


def _pilot_killed(app: AppCtx, q: Queue, index: int, b: dict[str, Any], rep: row_engine.TaskReport) -> None:
    """A pilot row killed at its memory — the WHOLE block's: the pilot is over, as a pilot ends (`SessionBlock.room`):
    the user's own size restored (a resize merges over it), the batch at needs_sizing with a proposal from that row
    (review R2-A2)."""
    led = _led(app)
    bid = q.id
    saved = json.loads(b.get("pilot_saved") or "null") or {}
    led.update_batch(bid, **sz.restored(saved))
    gpus = int(saved.get("gpus") or 0)
    whole = f"{int(b['memory_mb']) / 1024:.2f} GB" if b.get("memory_mb") else "all of it"
    again = ("it runs again at the size the user picks" if b.get("idempotent") else
             "it is not run again (not idempotent: run it again yourself if it is safe to)")
    measure = q.backend.measure(app)
    if measure is None:
        pause_sizing(app, bid, f"pilot row {index} was killed at its memory, the block's whole ({whole}); {again}. "
                               f"Size the rows with the user: {sz.resize_call(bid, gpus)}")
        return
    p = sz.pilot_proposal([_use_of_report(index, rep)], measure, gpus=gpus)
    cores = f"{p.cores} CPU(s)" if p.cores is not None else _NO_CPU
    fits = (f"{p.concurrency} at once on this block" if p.concurrency else
            "none of which fits this block: a bigger block, or rows that need less")
    pause_sizing(app, bid, f"pilot row {index} was killed at its memory, the block's whole ({whole}); {again}. Its use "
                           f"suggests {cores} and {p.memory_gb:g} GB per row, {fits} — confirm or change it with the "
                           f"user, then {sz.resize_call(bid, gpus)}", proposal=p)


def _default_memory_killed(app: AppCtx, q: Queue, index: int, b: dict[str, Any],
                           rep: row_engine.TaskReport) -> None:
    """A row killed at a DEFAULT memory (the block's share, which the user did not choose): the batch stops at
    needs_sizing with a size measured from that row — never killing row after row on a default."""
    measure = q.backend.measure(app)
    if measure is None:
        return
    gpus = int(b.get("gpus") or 0)
    p = sz.pilot_proposal([_use_of_report(index, rep)], measure, gpus=gpus)
    limit = f"{int(b['memory_mb']) / 1024:.2f} GB" if b.get("memory_mb") else "its default"
    again = ("it runs again at the size the user picks" if b.get("idempotent") else
             "it is not run again (not idempotent: run it again yourself if it is safe to)")
    cores = f"{p.cores} CPU(s)" if p.cores is not None else _NO_CPU
    pause_sizing(app, q.id, f"row {index} was killed at the default memory ({limit}, the block's share — not "
                                    f"a size the user chose); {again}. Its own use suggests {cores} and "
                                    f"{p.memory_gb:g} GB per row, {p.concurrency} at once on this block — confirm or "
                                    f"change it with the user, then {sz.resize_call(q.id, gpus)}",
                 proposal=p)


def _finish(app: AppCtx, q: Queue) -> None:
    """A batch with nothing waiting and nothing out is over."""
    led = _led(app)
    for b in _batches(led, q):
        c = led.counts(b["id"])
        if b["state"] in ("done", "cancelled") or c.get("backlog", 0) or _held(c):
            continue
        if _is_campaign(q):
            led.update_batch(b["id"], state="cancelled" if b.get("cancel_requested") == "abort" else "done")
        elif not q.sent:
            if b.get("pilot") and not b.get("proposal"):   # a pilot of every row: its size, on the done answer
                _pilot_done_proposal(app, q, b)
            led.update_batch(b["id"], state="done", pause_reason=None)
            led.event(b["id"], "batch.done", c)


# ---- rows out that this process holds no task for --------------------------------------------------------------------

def _due(stamp: float) -> bool:
    return not stamp or _now() - stamp >= REST_EVERY_S


async def _pull(app: AppCtx, q: Queue) -> None:
    """Tasks out that this process holds no handle for (a restart, a result channel that failed): asked for by the
    service's ids on the record, and settled from their answers. One still pending may still run: it keeps its slot."""
    known = {str(t["task_id"]): _key_of(t) for t in _holding(_led(app), q)
             if t.get("task_id") and _key_of(t) not in q.sent}
    if not known or not _due(q.last_recover):
        return
    before, q.last_recover = q.last_recover, _now()
    found = await q.backend.recover(app, q, known, (), frozenset)   # no group, so nothing recorded to tell apart
    if found is None:   # nothing to ask with yet: the next pass tries again
        q.last_recover = before
        return
    for key, answer in found.answers.items():
        _settle(app, q, key, answer)


async def collect_now(app: AppCtx, bid: str) -> None:
    """What came back of a batch this process runs, into the ledger (`task_polls.Collect`: poll_task by a row's id). The
    service is asked in the call's turn, never beside a pass that asks it."""
    q = app.batches.get(bid)
    if q is None:
        return
    _collect(app, q)   # what is here already waits for no pass
    try:
        async with _one_pass(q, LOCK_WAIT_S):
            await _pull(app, q)
    except PassBusy:
        pass


def _unnamed(app: AppCtx, q: Queue) -> list[dict[str, Any]]:
    """The rows out whose task the record does not name, and this process holds no handle for (its own sends' ids come
    with the service's answer): those whose submit failed (its POST may still have reached the service), those whose
    first copy is still to answer, and after a restart those a dead server queued and died before it recorded the
    service's id."""
    return [t for t in _holding(_led(app), q) if _key_of(t) not in q.sent
            and (t["state"] == "submit_unknown" or not t.get("task_id"))]


async def _reconcile(app: AppCtx, q: Queue) -> None:
    """Rows whose task the record does not name (`_unnamed`), looked for where the backend can list tasks (the queue's
    task groups, where it has any): a task the ledger does not know settles, once it answers, the rows its own output
    names (`_place`). While one is still pending nothing is decided. With every task accounted for, what is still
    without one never answers (`_never_answered`). Where the backend has nowhere to look (no group on the record: the
    server died before the service's first answer), nothing can be reconciled — a batch's rows are presumed in time
    instead (`_presume`)."""
    led = _led(app)
    rows = _unnamed(app, q)
    # a batch's failed submit is looked for on every pass
    now = _due(q.last_unsent) or (not _is_campaign(q) and any(t["state"] == "submit_unknown" for t in rows))
    if not rows or not now:
        return
    before, q.last_unsent = q.last_unsent, _now()

    def recorded() -> frozenset[str]:
        told = {str(t["task_id"]) for b in _batches(led, q) for t in led.tasks(b["id"]) if t.get("task_id")}
        # …and this process's own, which get their id meanwhile and are written at the next pass
        return frozenset(told | {tid for sent in q.sent.values() if (tid := _id_of(sent)) is not None})

    found = await q.backend.recover(app, q, {}, led.task_groups(q.id), recorded)
    if found is None:
        q.last_unsent = before
        return
    if not _ours(app, q):   # what it has out is not known here: absence says nothing
        return
    for unsent, answer in found.answers.items():
        _settle(app, q, unsent, answer)
    for tid, answer in found.strays:
        key = _place(app, q, tid, answer)
        if key is not None:
            _settle(app, q, key, answer)
    if not found.complete:
        return
    if _is_campaign(q) and found.failed:
        _fail_unplaced(app, q, found.failed[0])
        return
    for t in _unnamed(app, q):
        _never_answered(app, q, t)


def _place(app: AppCtx, q: Queue, tid: str, answer: Answer) -> str | None:
    """The key of the task that answered, by what its own output says — a campaign's names its chunk (`HPCB_CHUNK`), a
    batch's its row — with the service's id for it now on its rows. None: it is no row's still out."""
    led = _led(app)
    if _is_campaign(q):
        led.set_task_ids([(t["batch_id"], int(t["idx"]), int(t["attempt"])) for t in led.chunk_rows(str(answer.key))
                          if t["state"] in HOLDING and not t.get("task_id")], tid)
        return str(answer.key)
    rep = answer.reports[0]
    row = led.task(q.id, rep.index)
    if rep.duplicate or row is None or int(row["attempt"]) != rep.attempt:
        return None
    if row["state"] == "submit_unknown":
        led.settle(q.id, rep.index, rep.attempt, "submit_unknown", task_id=tid,
                   unheld="its copy's result came back (the batch's task group)")
    elif row["state"] in ("in_flight", "presumed_lost"):
        led.set_task_id(q.id, rep.index, rep.attempt, tid)
    else:
        return None
    return _row_key(rep.index, rep.attempt)


def _fail_unplaced(app: AppCtx, q: Queue, said: str) -> None:
    """A task of the campaign's groups failed: it was sent, and its answer names no chunk. No row is then called never
    sent: each chunk still unplaced is settled from that failure, as a batch settles a failed task (review round 2)."""
    why = (f"a task of the campaign's task group failed at the service ({said[:200]}), and the record cannot tell "
           "which of its unplaced chunks it was: each is settled from that failure, never sent again on a presumption")
    for chunk in sorted({str(t["chunk"]) for t in _unnamed(app, q) if t.get("chunk") and not t.get("task_id")}):
        _settle(app, q, chunk, Answer(error=why))


def _never_answered(app: AppCtx, q: Queue, t: dict[str, Any]) -> None:
    """A row out that no task of the queue's recorded groups answers for. Of an idempotent batch: sent again. Of any
    other it never is on absence alone: its task may be in a group no record names (a failed POST may have queued it in
    a group of its own; a runner rebuilt before the server died mints one at its first submit, recorded only at its
    next pass). A batch's submit that failed then keeps its slot until the user cancels. One a dead server left is
    settled lost, saying so: its fate cannot be learnt, and kept in flight it was presumed lost, held its slot, and the
    batch never finished (code review, round 2)."""
    led = _led(app)
    bid, index, attempt = str(t["batch_id"]), int(t["idx"]), int(t["attempt"])
    b = led.batch(bid)
    if _is_campaign(q):
        if t.get("task_id"):   # its first copy answers for it
            return
        ended = _ended_state(b)
        if b["idempotent"] or ended == "cancelled":   # back to the backlog — or cancelled, once its batch is (an abort)
            led.unsend(bid, index, attempt, state=ended)
            ledger_session.event(bid, "batch.settle", index, attempt, "never_sent", campaign_id=q.id)
            return
        why = ("its server died before recording its task, and the recorded task groups list nothing for it: it may "
               "have run in a group no record names. Not sent again: the batch is not idempotent")
        _no_answer(app, bid, index, attempt, why, retry=None, campaign_id=q.id, why="unknown fate, not idempotent")
        return
    if t["state"] == "submit_unknown":
        if b["idempotent"]:
            # its first copy may still be queued in a group we never learnt, so the row keeps holding the stop
            # (`unknown_since`) until evidence clears it
            led.settle(bid, index, attempt, "backlog", only_from=("submit_unknown",),
                       evidence="reconciled: no task of ours in the batch's known task groups answers for it; sent "
                                "again (idempotent)")
        return
    if t["state"] != "in_flight":
        return
    if ledger_session.owner_of(app).same_as(str(t["sent_host"] or ""), int(t["sent_pid"] or 0), t["sent_start"]):
        # this server's own: what became of its submit could not be written (the ledger was busy), so it is written now
        _fate_unknown(app, bid, index, attempt, "this server could not record what became of its submit")
        return
    why = ("its fate is unknown: the server that sent it died before recording its task, and the recorded task "
           "groups list nothing for it — it may have run in a group no record names. Not sent again: the batch is "
           "not idempotent")
    again = ("never sent, as far as the record can tell: the server that queued it died first, and its recorded task "
             "groups list nothing for it; sent again (idempotent)")
    _no_answer(app, bid, index, attempt, why, retry=again if b["idempotent"] else None,
               event="never_sent" if b["idempotent"] else "lost")


def _presume(app: AppCtx, q: Queue) -> None:
    """A task out past its clock (block evidence + task_walltime_s + the grace) is presumed lost — never retried on
    that, it only unblocks a stop or a cancel; a later result still wins, and the scheduler's word that its block
    ended still settles it (`_look`). On a MEP every row out (no evidence channel exists there); on SSH only a row this
    process holds no future for (a dead server sent it: its evidence may never come). Never a submit of unknown fate:
    its task may be queued where no clock of ours can see it (`Verdict.unheld`). The block evidence is this process's,
    else the ledger's (a block seen before the restart: any admission needed one).

    Its slot (Ledger.reserve): on SSH it follows the server that SENT it — held while that sender runs and the row was
    sent to the block in front; a gone sender's row, past task_walltime_s + HOLD_MARGIN_S since its admission, holds
    nothing (its wrapper has ended), whoever holds the lease now. On a facility endpoint it holds its slot for the
    batch's own window whoever sent it, as before the sender was recorded: a late delivery there can still run."""
    led = _led(app)
    wall = float(led.batch(q.id)["task_walltime_s"])
    seen = q.backend.facts().seen_at
    held = _out(q)
    ssh = facility_caps(app).can_meter_scheduler
    any_seen = bool(json.loads(led.batch(q.id).get("blocks_seen") or "[]"))
    for t in led.tasks(q.id, states=("in_flight",)):
        key = (int(t["idx"]), int(t["attempt"]))
        if ssh and key in held:
            continue
        if not t.get("admitted_at"):
            continue
        evidence = seen if seen is not None else (float(t["admitted_at"]) if any_seen else None)
        if presumed_lost(admitted_at=float(t["admitted_at"]), block_seen_at=evidence, task_walltime_s=wall,
                         now=_now()):
            led.settle(q.id, int(t["idx"]), int(t["attempt"]), "presumed_lost", only_from=("in_flight",),
                       settled_by="presumption", evidence="no result past task_walltime_s + the grace since a block "
                                                          "was seen; it keeps its slot and is not retried on that")
            ledger_session.event(q.id, "batch.settle", int(t["idx"]), int(t["attempt"]), "presumed_lost")


async def _look(app: AppCtx, q: Queue) -> None:
    """What the slice's own evidence says of the rows out, each verdict settled as it comes. What it means for admission
    is of the block that was asked: nothing to a batch that a resume has put on another meanwhile."""
    asked = q.backend
    async for v in asked.look(app, q, _record(app, q)):
        _settle_verdict(app, q, v if q.backend is asked and _ours(app, q) else dataclasses.replace(v, pause=None))


def _settle_verdict(app: AppCtx, q: Queue, v: Verdict) -> None:
    """Rows with no result that never will have one: sent again where the batch is idempotent and not aborted, else
    lost. Rows of unknown fate whose block ended keep their state and hold a stop no longer (`v.unheld`)."""
    led = _led(app)
    b = led.batch(q.id)
    again = bool(b["idempotent"]) and _ended_state(b) == "backlog"
    for row in v.rows:
        if v.unheld:
            state = str((led.task(q.id, row.idx) or {}).get("state") or "submit_unknown")
            led.settle(q.id, row.idx, row.attempt, state, unheld=v.why)
            ledger_session.event(q.id, "batch.unheld", row.idx, row.attempt, state, reason=v.why)
            continue
        _no_answer(app, q.id, row.idx, row.attempt, v.why, retry=f"retry on evidence: {v.why}" if again else None,
                   died=True, reason=v.why)
        for sent in [x for x in q.sent.values() if row in x.rows]:
            _drop(app, q, sent)
    if v.pause is not None and led.batch(q.id)["state"] in PAUSABLE_STATES:
        pause(app, q.id, v.pause.why)


# ---- status ----------------------------------------------------------------------------------------------------------

MAX_WAIT_S = 60.0


async def status(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50,
                 wait_s: float = 0.0) -> BatchStatus:
    if not isinstance(bid, str) or not BATCH_ID.match(bid):
        kind = bid.split("-", 1)[0] if isinstance(bid, str) and "-" in bid else ""
        return refused(f"{bid!r} is no batch id (batch-<12 hex>)" + (f"; {kind}- ids come with a later phase"
                                                                       if kind == "job" else ""), bid=None)
    if detail not in ("summary", "failed", "page"):
        return refused(f"detail must be summary, failed or page, not {detail!r}", bid=bid)
    try:
        led = _led(app)
    except LedgerError as exc:
        return refused(str(exc), bid=bid)
    if not led.has_batch(bid):
        return refused(f"no batch {bid} in the ledger", bid=bid)
    b = led.batch(bid)
    qid = str(b.get("campaign_id") or bid)   # the queue that runs it
    if qid == bid and app.batches.get(bid) is None and _adopt(app, bid) is None:
        out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
        if b["state"] in live_work.ACTIVE_STATES and (why := live_work.runs_elsewhere(app, bid)) is not None:
            out.notice = f"{out.notice or ''} This is its record; nothing was collected: {why}.".strip()
        return out
    wait = max(0.0, min(float(wait_s or 0.0), MAX_WAIT_S))
    deadline = time.monotonic() + wait + CALL_BUDGET_S
    # the baseline is the batch as the call found it: a change the call's own first pass makes (its last rows
    # collected, the batch done) ends the wait too (review round 1)
    before = change_key(led, bid)
    busy = await _call_pass(app, qid, deadline)
    _start_loop(app, _queue(app, qid))   # the steps a tool call leaves (a switch, a block check) are the loop's
    if wait > 0 and not busy:
        busy = await _wait_for_change(app, qid, bid, wait, deadline, before)
    out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
    if busy:
        out.notice = (out.notice or "") + _BUSY_NOTE
    return out


def change_key(led: Ledger, bid: str) -> tuple[Any, ...]:
    """What status(wait_s) waits to see change: the phase (a pause, a drain, the batch's end), and the rows that need
    the agent — failed, lost (or presumed so), of unknown fate. A row that completes, or one admitted, does not end
    the wait: the demo of 2026-11-03 spent one status call, and one agent turn, per row of a 20-row batch."""
    c = led.counts(bid)
    return (led.batch(bid)["state"], *(c.get(k, 0) for k in ("failed", "lost", "presumed_lost", "submit_unknown")))


def _settled(app: AppCtx, qid: str, bid: str) -> bool:
    """Nothing more can happen to the batch without the user: nothing of it is out, and nothing of it is admitted — it
    is done, cancelled, paused or drained, or its campaign is (review round 1: a drained or aborted batch's last rows
    settle `done` / `cancelled`, which `change_key` does not watch, so its wait slept to the end)."""
    led = _led(app)
    q = _queue(app, qid)
    if _out_now(led.counts(bid)) or (q is not None and any(r.batch_id == bid for x in q.sent.values() for r in x.rows)):
        return False
    if led.batch(bid)["state"] != "admitting":
        return True
    return qid != bid and (led.campaign(qid) or {}).get("state") != "open"


async def _wait_for_change(app: AppCtx, qid: str, bid: str, wait: float, deadline: float,
                           before: tuple[Any, ...]) -> bool:
    """Until the batch's phase changes or a row of it needs the agent (`change_key`, against `before`: the batch as the
    call found it), or nothing more can happen (`_settled`), or `wait` is up — rows that complete cleanly are reported,
    never waited on. The loop of the queue that runs it does the passes when it runs; otherwise this call does, as the
    loop would. It rests by the clock, never on `q.wake`, which is the loop's: two calls waiting at once would wake each
    other. Returns whether a pass was found busy (the answer says so)."""
    led = _led(app)
    end = time.monotonic() + wait
    while change_key(led, bid) == before and not _settled(app, qid, bid):
        q = _queue(app, qid)
        left = end - time.monotonic()
        if left <= 0 or (q is None and qid == bid):   # (a batch another server took over: the answer is its record)
            return False
        looping = q is not None and q.loop is not None and not q.loop.done()
        await asyncio.sleep(min(left, 0.5 if looping else TICK_S))
        if not looping and await _call_pass(app, qid, deadline):
            return True
    return False


def _status_of(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50) -> BatchStatus:
    """The answer about one batch, from the ledger: its counts, its rows and where they ran are read alike; its phase,
    its reason and what to do next are its own (`_said_alone`) or its campaign's (`_said_in_campaign`)."""
    led = _led(app)
    b = led.batch(bid)
    c = led.counts(bid)
    total = sum(c.values())
    limit = max(1, min(int(limit or 50), 500))
    offset = max(0, int(offset or 0))
    rows: list[dict[str, Any]] = []
    nxt = None
    if detail == "page":
        rows = led.tasks(bid, offset=offset, limit=limit)
        nxt = offset + len(rows) if offset + len(rows) < total else None
    elif detail == "failed":
        rows = led.tasks(bid, states=("failed", "lost", "presumed_lost", "submit_unknown"), offset=offset, limit=limit)
        nxt = offset + len(rows) if len(rows) == limit else None
    said = (_said_in_campaign if b.get("campaign_id") else _said_alone)(app, b, c, detail)
    return BatchStatus(
        batch_id=bid, tasks=total, counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
        results=[task_result(t, b) for t in rows], offset=offset, next_offset=nxt,
        results_dir=row_engine.batch_dir(str(b["results_dir"]), bid) if b.get("results_dir") else None,
        blocks_seen=json.loads(b.get("blocks_seen") or "[]"), **said)


def _only_reads_left(app: AppCtx, q: Queue | None, c: dict[str, int]) -> str | None:
    """Why a batch needs no new block now, and no yes for one: no row of it is left to send, and its last ones all wait
    for a read of their results, their block ended (`SliceFacts.unread`). None for any other."""
    if q is None or c.get("backlog", 0) or not _held(c) or not (unread := q.backend.facts().unread):
        return None
    if any((q.id, int(t["idx"]), int(t["attempt"])) not in unread for t in _holding(_led(app), q)):
        return None
    return ("no row is left to send, so it needs no new block now: the block its last rows ran on ended, and their "
            f"results are being looked for at the service (status('{q.id}', wait_s=60) waits for them)")


def _failed_words(bid: str, c: dict[str, int], detail: str) -> str:
    return (f" status('{bid}', detail='failed') lists the failed rows with their exit codes."
            if c.get("failed") and detail == "summary" else "")


def _said_alone(app: AppCtx, b: dict[str, Any], c: dict[str, int], detail: str) -> dict[str, Any]:
    """What `_status_of` says of a batch on the session's block: `BatchStatus` fields."""
    led = _led(app)
    bid = b["id"]
    q = app.batches.get(bid)
    total = sum(c.values())
    state = str(b["state"])
    phase: Any
    if state in ("done", "cancelled", "needs_confirmation", "needs_sizing"):
        phase = state
    elif _held(c) == 0 and c.get("done", 0) + c.get("failed", 0) == 0 and q is not None and (q.waiting or q.held_by):
        phase = "waiting"
    else:
        phase = "admitting"
    owner = None
    gone = None
    if q is None and state not in ("done", "cancelled"):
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
    reads = _only_reads_left(app, q, c) if phase in ("admitting", "needs_confirmation") else None
    paused = b.get("pause_reason") if phase in ("needs_confirmation", "needs_sizing", "cancelled") else None
    waits = (q.waiting or q.held_by or "").strip() if q is not None and phase == "waiting" else ""
    reason = gone or reads or paused or waits or None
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
    rec = env_mod.record_of(b)
    if reads:
        text += f" Not paused for a block: {reads}."
    elif phase == "needs_confirmation" and rec is not None and rec.get("unbuildable") and not gone:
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
    text += _over_note(led, bid, b) + gpu_note(app, q, b)
    if phase == "done" and b.get("pilot") and (p := _proposal_of(b)) is not None:
        cores = f"{p.cores} CPU(s)" if p.cores is not None else "no CPU count (no row's CPU-seconds could be read)"
        text += (f" Its rows' use suggests {cores} and {p.memory_gb:g} GB per row (`proposal`; {p.concurrency} at once "
                 "on this block): a size for the next batch.")
    if owner:
        text += f" Another hpc-bridge server holds this batch ({owner}): this is a read of the ledger."
    text += _failed_words(bid, c, detail)
    if q is not None and q.held_by and state == "admitting" and c.get("backlog", 0):
        text += q.held_by
    if q is not None and q.waiting and phase == "admitting" and c.get("backlog", 0):
        text += f" Not admitting now: {q.waiting}."
    text += _home_warning(b.get("results_dir")) + counterpart_driver.leaving_note(app)
    return {"phase": phase, "reason": reason, "notice": text, "chunk": int(b.get("chunk") or 1),
            "capacity": int(b["capacity"] or 1), "sizing": _sizing_of(app, q, b), "proposal": _proposal_of(b),
            "owner": owner, "env": env_mod.info_of_record(app, rec)}


def _said_in_campaign(app: AppCtx, b: dict[str, Any], c: dict[str, int], detail: str) -> dict[str, Any]:
    """What `_status_of` says of a campaign's batch: `BatchStatus` fields. Its window, its pause and its resume are the
    campaign's."""
    led = _led(app)
    bid = b["id"]
    camp = led.campaign(b["campaign_id"]) or {}
    held = _held(c)
    reason = None
    phase: Any
    if b["state"] in ("done", "cancelled"):
        phase = b["state"]
    elif b["state"] == "needs_confirmation":
        phase, reason = "needs_confirmation", b.get("pause_reason")
    elif camp and camp["state"] == "paused":
        phase, reason = "needs_confirmation", camp.get("pause_reason")
    elif camp and camp["state"] in ("aborting", "closed"):
        phase, reason = "cancelled", f"its campaign is {camp['state']}"
    else:
        phase = "admitting" if held or c.get("done") or c.get("failed") else "waiting"
    cid = camp.get("id")
    text = (f"{bid} (campaign {cid}): {c.get('done', 0)} done, {c.get('failed', 0)} failed, {held} out, "
            f"{c.get('backlog', 0)} in the backlog of {sum(c.values())}")
    for k in ("lost", "cancelled"):
        if c.get(k):
            text += f", {c[k]} {k}"
    text += "."
    if phase == "needs_confirmation":
        text += (f" Paused ({reason}): it resumes when its campaign does — open_campaign(campaign_id='{cid}', "
                 "confirm_spend=True), on the user's yes.")
    elif phase in ("waiting", "admitting") and cid and c.get("backlog"):
        waits = _why_it_waits(app, camp, bid, held)
        text += waits
        reason = waits.strip() or None if phase == "waiting" else None
    text += _failed_words(bid, c, detail)
    if not camp:
        return {"phase": phase, "reason": reason, "notice": text, "capacity": int(b["capacity"] or 1)}
    return {"phase": phase, "reason": reason, "notice": text + _short_words(app, camp, bid),
            "chunk": _chunk_now(led, camp), "capacity": window_of(camp), "campaign": campaign_info(app, camp)}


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


def _measure(app: AppCtx, q: Queue | None) -> sz.BlockMeasure | None:
    """The block as measured, for an answer: the batch's own, else (another server runs it) the session's."""
    return q.backend.measure(app) if q is not None else block_terms.measure_of(app, app.shapes.get("compute"))


def gpu_note(app: AppCtx, q: Queue | None, b: dict[str, Any]) -> str:
    """A batch of 0-GPU rows on a GPU block whose kind documents no value that hides every device (all but CUDA's
    empty CUDA_VISIBLE_DEVICES): its rows are NOT kept off the GPUs, and the answer says so (review W7)."""
    if b.get("cores") is None or int(b.get("gpus") or 0) > 0:
        return ""
    m = _measure(app, q)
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


def _sizing_of(app: AppCtx, q: Queue | None, b: dict[str, Any]) -> BatchSizing | None:
    """A sized batch's rows and what the block (as measured) gives them."""
    if b.get("cores") is None:
        return None
    s = sz.Sizing(cores=int(b["cores"]), memory_mb=b.get("memory_mb"), gpus=int(b.get("gpus") or 0),
                  concurrency=b.get("concurrency"), pin=bool(b.get("pin", 1)))
    m = _measure(app, q)
    f = sz.fit(m, s) if m is not None else None
    return sz.model_of(s, f=f if f is not None and not f.why_not else None,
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
                 f"{sz.resize_call(bid, int(b.get('gpus') or 0))} sizes the rows still in the backlog.")
    return text


def campaign_info(app: AppCtx, camp: dict[str, Any]) -> CampaignInfo:
    led = _led(app)
    bids = [b["id"] for b in led.campaign_batches(camp["id"])]
    counts = {k: v for k, v in led.campaign_counts(camp["id"]).items() if v}
    return CampaignInfo(
        campaign_id=camp["id"], state=camp["state"], reason=camp.get("pause_reason"),
        user_endpoint_config=uec_of(camp), token=int(camp["token"]), uep_id_seen=camp.get("uep_id"),
        window=window_of(camp), workers_per_block=camp.get("workers_seen"), chunk=_chunk_now(led, camp),
        batch_ids=bids, blocks_seen=json.loads(camp.get("blocks_seen") or "[]"), counts=counts,
        deadline=iso_utc(float(camp["deadline"])), drain_period_s=int(float(camp.get("drain_period_s") or 0)),
        max_idletime_s=float(camp.get("max_idletime_s") or 0.0), envelope_id=camp.get("envelope_id"))


def _envelope_of(app: AppCtx, camp: dict[str, Any]) -> EnvelopeInfo | None:
    e = _led(app).envelope(camp.get("envelope_id") or "")
    return governance.envelope_info(app, e) if e is not None else None


async def _pool_listing(app: AppCtx, b: PoolBackend, camp: dict[str, Any]) -> Listing:
    """What is left of the campaign's pool, as its backend `b` reads it; not read where nothing here can."""
    why = b.why_no_end(app, camp)
    return await b.listing(app, camp) if why is None else Listing(False, said=why)


async def status_campaign(app: AppCtx, cid: str) -> BatchStatus:
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return refused(f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return refused(f"no campaign {cid} in the ledger")
    busy = await _call_pass(app, cid)
    camp = led.campaign(cid) or camp
    lst: Listing | None = None
    if busy:   # the pass that runs takes these steps itself
        pass
    elif camp["state"] == "aborting":
        camp, lst, _ended = await _abort_step(app, camp)
    elif camp["state"] == "paused" and _now() >= float(camp["deadline"]) and not led.campaign_holding(cid):
        # past its deadline, drained: over once nothing of its pool is listed
        lst = await _pool_listing(app, _pool(app, camp), camp)
        if lst.ok and not lst.jobs and not blocks_up(app, camp):
            camp = _set_campaign_state(app, camp, "settled", reason="deadline")
    elif camp["state"] == "closed":
        _finish_close(app, camp)
        if blocks_up(app, camp):   # over, but not its blocks: whether they still run is read now
            lst = await _pool_listing(app, _pool(app, camp), camp)
    _start_loop(app, app.campaigns.get(cid))
    out = _campaign_status(app, camp, lst)
    if busy:
        out.notice = (out.notice or "") + _BUSY_NOTE
    return out


def _short_words(app: AppCtx, camp: dict[str, Any], bid: str | None = None) -> str:
    """What a block gave the campaign's rows below what its terms said, from what the rows reported — the rows of
    batch `bid`, else of every batch of the campaign: the workers a block runs (PARSL_WORKER_COUNT), and the CPUs a row
    saw at its start (`nproc`) against its share of the terms' CPUs, ⌊CPUs ÷ its block's workers⌋ — a template that
    pins each worker to its own CPUs (Polaris's cpu_affinity) gives a row only its share, which is no shortfall. Read
    as one aggregate per call (`Ledger.nproc_by_block`), never the rows. A block is named only while it may still run —
    a row of it started less than the pool's walltime ago; one with no start on record is named — so a block that has
    ended stops being named (review round 2). Not named: workers sharing a step bound below its --cpus-per-task (a
    launcher override), each of which sees more than its share. The Anvil field report of 2026-12-09: terms of 128
    workers and 128 cores, a block of 1 worker on 1 CPU, nothing said while two blocks billed."""
    t = terms_of(camp)
    if t is None:
        return ""
    out = ""
    seen = camp.get("workers_seen")
    if seen and t.workers_per_node and int(seen) < int(t.workers_per_node):
        out += (f" Its blocks report {int(seen)} worker{'' if int(seen) == 1 else 's'} (PARSL_WORKER_COUNT), not the "
                f"{t.workers_per_node} its terms said: fewer rows run at once than the terms counted.")
    want = t.usable_cpus or t.cores_per_node
    if not want:
        return out
    wall = float(camp.get("walltime_s") or 0.0)
    low: dict[str, tuple[int, int]] = {}   # block (its job) -> (the fewest CPUs a row saw, its share)
    for job, workers, nproc, started in _led(app).nproc_by_block(campaign_id=camp["id"], batch_id=bid):
        share = int(want) // max(1, int(workers or seen or 1))
        ended = isinstance(started, int | float) and wall > 0 and float(started) + wall <= _now()
        if nproc < share and not ended:
            low.setdefault(str(job or "unknown"), (nproc, share))
    if low:
        n, share = min(low.values())
        out += (f" Rows on block(s) {', '.join(sorted(low))} can use fewer CPUs than their terms said: a row saw {n} "
                f"CPU{'' if n == 1 else 's'} at its start (nproc), where its share of the {want} the terms said is "
                f"{share}. The block bills what its terms said. Tell the user; cancel('" + camp["id"] + "', 'drain') "
                "admits nothing more.")
    return out


def _campaign_status(app: AppCtx, camp: dict[str, Any], lst: Listing | None) -> BatchStatus:
    led = _led(app)
    info = campaign_info(app, camp)
    c = led.campaign_counts(camp["id"])
    held = sum(c.get(s, 0) for s in HOLDING)
    cid = camp["id"]
    text = (f"{cid} is {camp['state']}" + (f" ({camp.get('pause_reason')})" if camp.get("pause_reason") else "")
            + f": {len(info.batch_ids)} batch(es), {c.get('done', 0)} row(s) done, {c.get('failed', 0)} failed, "
              f"{held} out, {c.get('backlog', 0)} in the backlog; window {info.window} task(s) of {info.chunk} row(s); "
              f"blocks seen {info.blocks_seen or 'none'}.")
    if not _mine(app, camp) and camp["state"] == "open":
        text += f" Another hpc-bridge server runs it ({_owner_row(camp)}): this is a read of the ledger."
    if camp["state"] == "paused":
        text += (f" It admits nothing until the user says yes again: open_campaign(campaign_id='{cid}', "
                 "confirm_spend=True).")
    if camp["state"] == "open" and c.get("backlog"):
        itself = c.get("in_flight") and led.only_last_tries(cid)
        text += _last_try_note(led.last_try_out(cid)) or (GOES_BY_ITSELF if itself else "")
    text += _pool(app, camp).status_words(app, camp, lst.jobs if lst is not None else ()) + _short_words(app, camp)
    text += _spent_words(app, camp) + _up_words(app, camp, blocks_up(app, camp))
    return BatchStatus(kind="campaign", phase=_CAMPAIGN_PHASE[camp["state"]], tasks=sum(c.values()),  # type: ignore[arg-type]
                       chunk=info.chunk, capacity=info.window,
                       counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
                       blocks_seen=info.blocks_seen, reason=camp.get("pause_reason"), notice=text, campaign=info,
                       envelope=_envelope_of(app, camp))


# ---- cancel ----------------------------------------------------------------------------------------------------------

async def cancel(app: AppCtx, bid: str, *, mode: str = "drain") -> CancelResult:
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(bid), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    if not isinstance(bid, str) or not BATCH_ID.match(bid):
        return CancelResult(id=str(bid), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{bid!r} is no batch id (batch-<12 hex>)")
    led = _led(app)
    if not led.has_batch(bid):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"no batch {bid} in the ledger")
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: that batch alone, in its campaign
        return await _cancel_in_campaign(app, bid, mode)
    q = app.batches.get(bid) or _adopt(app, bid)
    b = led.batch(bid)
    if q is None and (why := live_work.runs_elsewhere(app, bid)) is not None and not _runs_in_another_server(app, b):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"Refused, nothing was changed: {why}.")
    if q is None:   # another live server holds it: ask it (any process may — a cancel only lowers spend)
        led.update_batch(bid, cancel_requested=mode)
        c = led.counts(bid)
        return CancelResult(id=bid, status="draining" if _out_now(c) else "down", mode=mode,  # type: ignore[arg-type]
                            in_flight=_out_now(c),
                            notice=f"{bid} is held by another hpc-bridge server ({b['owner_host']} pid "
                                   f"{b['owner_pid']}); the {mode} was recorded in the ledger and that server applies "
                                   "it at its next pass.")
    deadline = time.monotonic() + CALL_BUDGET_S
    dropped, marker = await _apply_cancel(app, q, mode, deadline=deadline)
    busy = await _call_pass(app, bid, deadline)
    _start_loop(app, _queue(app, bid))
    c = led.counts(bid)
    out = _out_now(c)
    left = q.backend.blocks_left(app, q, led.batch(bid))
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


async def _apply_cancel(app: AppCtx, q: Queue, mode: str, *, deadline: float | None = None) -> tuple[int, str | None]:
    """Apply a drain or an abort. Returns (backlog rows dropped, why the CANCELLED marker was not written — None when
    it was, or when nothing was out to need it)."""
    led = _led(app)
    bid = q.id
    b = led.batch(bid)
    led.update_batch(bid, cancel_requested=None)
    q.next_block = False   # a cancel never asks for another block
    if mode == "drain":
        if b["state"] not in ("done", "cancelled"):
            pause(app, bid, f"drained by cancel('{bid}', 'drain'): the backlog is kept")
        return 0, None
    dropped = led.cancel_backlog(bid, now=_now())
    led.update_batch(bid, state="cancelled", pause_reason="aborted by cancel")
    led.event(bid, "batch.abort", {"backlog_dropped": dropped})
    ledger_session.journal({"event": "batch.pause", "batch_id": bid, "reason": "abort"})
    if _out_now(led.counts(bid)) or q.sent:
        return dropped, await q.backend.stop_rows(app, q, row_engine.batch_dir(str(b["results_dir"]), bid), deadline)
    return dropped, None


async def _cancel_in_campaign(app: AppCtx, bid: str, mode: str = "drain") -> CancelResult:
    """cancel("batch-…") of a batch in a campaign: that batch alone — drain stops admitting its rows, abort also drops
    its backlog and has the pool tell its rows out to stop (its CANCELLED marker); the campaign runs on."""
    led = _led(app)
    b = led.batch(bid)
    dropped = 0
    async with app.lock:
        if mode == "abort":
            dropped = led.cancel_backlog(bid)
            led.update_batch(bid, state="cancelled", cancel_requested="abort")
        elif b["state"] == "admitting":
            led.update_batch(bid, state="needs_confirmation", pause_reason="drained")
    cid = str(b.get("campaign_id") or "")
    camp = led.campaign(cid)
    # its marker goes to its campaign's own facility, never to the login node of another one
    here = camp is not None and _elsewhere(app, camp) is None
    if mode == "abort" and b.get("results_dir") and camp is not None and here:
        q = _at_hand(app, camp)
        await q.backend.stop_rows(app, q, row_engine.batch_dir(str(b["results_dir"]), bid), None)
    if (live := _held_anywhere(app, cid)) is not None:
        _collect(app, live)
        _finish(app, live)
    c = led.counts(bid)
    out = sum(c.get(s, 0) for s in HOLDING)
    return CancelResult(id=bid, status="draining" if out else "down", mode=mode,  # type: ignore[arg-type]
                        backlog_dropped=dropped, in_flight=out,
                        notice=f"{bid} ({'aborted' if mode == 'abort' else 'drained'}) in campaign {cid}: {out} row(s) "
                               "still out" + ("" if mode != "abort" or not out else
                                              ", each ends within a few seconds (its CANCELLED marker)" if here else
                                              ", each to its own end (its facility is not connected: nothing told "
                                              "them to stop)") + ". The campaign runs on.")


def _begin_abort(app: AppCtx, camp: dict[str, Any]) -> int:
    """The abort's first, local steps: retire the pool's config (no admission path can revive the pool), drop the
    backlog of every batch of the campaign (cancelled), mark the batches cancelled. `abort_at` is written last: without
    it a busy ledger cut this off, and `_abort_step` does it again (every step can be done twice)."""
    led = _led(app)
    led.retire(str(camp.get("endpoint_id") or ""), str(camp["uec_hash"]), why=f"{camp['id']} aborted")
    q = _held_anywhere(app, camp["id"])
    if q is not None:
        _note_sends(app, q)
        _done_with(q)   # what is not handed to the service yet is never sent; the grace covers a send in flight
    dropped = 0
    for b in led.campaign_batches(camp["id"]):
        if b["state"] not in ("done", "cancelled"):   # first: with no backlog and nothing out it would read as `done`
            led.update_batch(b["id"], state="cancelled", cancel_requested="abort")
        dropped += led.cancel_backlog(b["id"])
    led.update_campaign(camp["id"], abort_at=_now())
    return dropped


async def _abort_step(app: AppCtx, camp: dict[str, Any],
                      pool: PoolBackend | None = None) -> tuple[dict[str, Any], Listing, Ended]:
    """The abort's facility steps, through the campaign's `pool` (None: `_pool`): end it, then read what is left.
    Nothing of it listed and the pool quiet: the rows still out are settled on that evidence, and the campaign is
    closed once none is."""
    led = _led(app)
    pool = pool or _pool(app, camp)
    if camp["state"] == "aborting" and not camp.get("abort_at"):   # its first steps were cut off
        _begin_abort(app, camp)
        camp = led.campaign(camp["id"]) or camp
    if (no := pool.why_no_end(app, camp)) is not None:
        return camp, Listing(False, said=no), Ended("")
    ended = await pool.end(app, camp)
    if ended.record:
        led.update_campaign(camp["id"], **ended.record)
    lst = await pool.listing(app, camp)
    q = _at_hand(app, camp)
    for key, answer in lst.answers.items():   # first: what is still out below is settled with no word of its own
        _settle(app, q, key, answer)
    camp = led.campaign(camp["id"]) or camp
    seen = json.loads(camp.get("blocks_seen") or "[]")
    if new := [j for j in lst.jobs if j not in seen]:   # its own, though no row ever ran there: never taken for the
        led.update_campaign(camp["id"], blocks_seen=json.dumps([*seen, *new]))   # REPL's block (governance.unclaimed)
    # `down` needs the backend's word that the pool is quiet (nothing of it can start a block again) AND the last send
    # and the abort past the pool's own grace: a send still in flight would start the pool again, whatever the listing
    # found (`PoolBackend.SEND_GRACE_S`; review round 1)
    last = max(float(camp.get("abort_at") or 0.0), float(camp.get("last_send_at") or 0.0))
    young = _now() - last < pool.SEND_GRACE_S
    if lst.ok and young:
        lst.said = (f"the last send or the abort was {max(0.0, _now() - last):.0f} s ago; a send still in flight can "
                    f"start its {pool.starter} again, so nothing is settled before {pool.SEND_GRACE_S:g} s")
    elif lst.ok and lst.unproven and not lst.jobs:
        lst.said = lst.unproven
    if lst.ok and not lst.jobs and lst.quiet and not young and not blocks_up(app, camp):
        why = f"the campaign's abort ended its {pool.starter}, and the scheduler lists none of its blocks"
        for t in led.campaign_holding(camp["id"]):
            led.settle(t["batch_id"], int(t["idx"]), int(t["attempt"]), "cancelled" if t["state"] == "in_flight"
                       else "lost", only_from=HOLDING, settled_by=f"evidence: {why}", evidence=why)
        _drop_sent(app, q)
        _finish(app, q)
        camp = led.campaign(camp["id"]) or camp
        if camp["state"] == "aborting" and not led.campaign_holding(camp["id"]):
            camp = _set_campaign_state(app, camp, "settled", reason="abort")
    return camp, lst, ended


def _moved_campaign(app: AppCtx, cid: str, mode: str, went: str, dropped: int, holding: int) -> CancelResult:
    """A campaign cancel the session moved during: THE answer (sched_jobs.moved_words), its end in its three states —
    never a "call again" of its own beside it (review round 6: one could send a second abort)."""
    words = sched_jobs.moved_words(app, [(f"{cid}'s {mode}", went)], again=f"Call cancel('{cid}', '{mode}') again",
                                   look=f"check status('{cid}')")
    out = CancelResult(id=str(cid), status="draining", mode="abort" if mode == "abort" else "drain",
                       backlog_dropped=dropped, in_flight=holding, notice=f"{cid}: {words}")
    out._went = went
    return out


@sched_channel.binds_call_endpoint(
    lambda exc, app, cid, mode="drain", **_kw: _moved_campaign(app, cid, mode, "none", 0, 0), tool="cancel",
    waiting=lambda exc, app, cid, mode="drain", **_kw: sched_channel.in_flight_cancel(cid, mode, exc))
async def cancel_campaign(app: AppCtx, cid: str, mode: str = "drain") -> CancelResult:
    """cancel("camp-…"): drain — admit nothing more, let what is out finish (`down` once nothing is out and nothing of
    the pool is listed); abort — retire the config, drop the backlog, end the pool, ITS blocks only (`down` once
    nothing of it is listed or running and nothing is out). Never another campaign's, a Jobs-mode job or the session's
    block."""
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(cid), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return CancelResult(id=str(cid), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return CancelResult(id=cid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"no campaign {cid} in the ledger")
    pool = _pool(app, camp)
    can = pool.why_no_end(app, camp) is None   # something here can end it, and read what is left of it
    if mode == "abort" and camp["state"] in ("open", "paused") and not can:
        if sched_channel.call_changed(app) is not None:   # no channel because the session moved: THE answer (round 6)
            return _moved_campaign(app, cid, mode, "none", 0, 0)
        return pool.cancel_answer(app, camp, mode, 0, 0, None) or _abort_refused(app, camp)
    dropped = 0
    async with app.lock:   # admission stops FIRST, under the lock, before anything is released (§5)
        camp = led.campaign(cid) or camp
        if mode == "abort" and camp["state"] in ("open", "paused"):
            camp = _set_campaign_state(app, camp, "abort", reason="abort")
            dropped = _begin_abort(app, camp)
        elif mode == "drain" and camp["state"] == "open":
            camp = _set_campaign_state(app, camp, "drain", reason="drain")
    if _reads(app, camp):   # what came back, and what a dead server left out (review round 2): read, never sent
        q = _live(app, camp)
        _collect(app, q)
        try:
            async with _one_pass(q, LOCK_WAIT_S):
                await _pull(app, q)
                await _reconcile(app, q)
        except PassBusy:   # the pass that runs reads them itself: an abort goes on to end the pool
            pass
        _finish(app, q)
        camp = led.campaign(cid) or camp
        if _ours(app, q):   # (it was only read until now: from here on, by the pool it is kept with)
            pool = _pool(app, camp)
    if camp["state"] == "aborting":
        camp, lst, ended = await _abort_step(app, camp, pool)
    elif mode == "abort" and camp["state"] == "closed" and can and (not pool.proves_end or blocks_up(app, camp)):
        # its last row's return closed it past its deadline, and a block of it may still be up, idle until it is
        # released (the Anvil live check, 2026-12-14), or a block's row says its job still runs: the pool ends it as an
        # open campaign's abort would, under the same rule (its backend's `end`); the campaign stays closed
        ended = await pool.end(app, camp)
        lst = await pool.listing(app, camp)
    else:
        lst, ended = await _pool_listing(app, pool, camp), Ended("")
    _finish_close(app, camp)
    holding = len(led.campaign_holding(cid))
    if (own := pool.cancel_answer(app, camp, mode, holding, dropped, ended if can else None)) is not None:
        return own
    up = blocks_up(app, camp)   # a closed campaign's too: closed says nothing more goes out, not that nothing bills
    was_closed = camp["state"] == "closed"
    down = not up and (was_closed or (lst.ok and not lst.jobs and holding == 0 and mode == "drain"))
    over = False
    if down and mode == "drain" and camp["state"] == "paused":
        e = led.envelope(camp.get("envelope_id") or "")
        if e is None or e["state"] not in ENVELOPE_ADMITTING:   # nothing can resume it: closed, so its envelope can
            camp = _set_campaign_state(app, camp, "drained", reason="drained")
            over = True
    # the session moved during it: THE answer, its end in its three states
    if sched_channel.call_changed(app) is not None:
        return _moved_campaign(app, cid, mode, "none" if ended.changed is not None else ended.went, dropped, holding)
    if up and was_closed:
        word = "is closed: it admits nothing more" + (f"; {pool.ended_words(ended)}" if ended.went else "")
    elif mode == "abort":
        word = (f"aborted: its config retired, {dropped} backlog row(s) cancelled, {pool.ended_words(ended)}")
    elif over:
        word = ("drained and closed: nothing of it is out or listed, and its envelope admits nothing more, so it "
                "cannot be resumed")
    else:
        word = (f"drained: it admits nothing more; {holding} row(s) out finish on their own, and its blocks "
                f"idle-release after {float(camp.get('max_idletime_s') or 0):g} s"
                f"{_skipped_end(app, their=True) if pool.tied_to_endpoint else ''}"
                f" (resume with open_campaign(campaign_id='{cid}', confirm_spend=True))")
    if down:
        tail = " Nothing of its pool is out or listed now."
    else:
        bits = []
        if holding:
            bits.append(f"{holding} row(s) still out")
        if lst.jobs:
            bits.append(f"its job(s) {' '.join(lst.jobs)} still listed")
        if lst.busy and camp["state"] == "aborting":
            bits.append(lst.busy)
        if not lst.ok:
            bits.append(f"what is left of it could not be read ({lst.said})")
        elif lst.said:
            bits.append(lst.said)
        tail = f" Not down yet: {'; '.join(bits) or 'its end is not confirmed'} — call cancel('{cid}', '{mode}') again."
        tail += _up_words(app, camp, up)
    tail += _spent_words(app, camp)
    out = CancelResult(id=cid, status="down" if down else "draining", mode=mode,  # type: ignore[arg-type]
                       backlog_dropped=dropped, in_flight=holding,
                       blocks_left=pool.blocks_left(app, _at_hand(app, camp), camp),
                       notice=f"{cid} {word}.{tail}")
    out._went = ended.went   # sent only on its end marker or a steward's acceptance: never inferred from silence
    return out


def _abort_refused(app: AppCtx, camp: dict[str, Any]) -> CancelResult:
    """An abort of an open campaign whose pool nothing here can end: nothing was changed. An untied one is not
    drain-only: its facility's login channel ends it, on any endpoint."""
    if (why := _elsewhere(app, camp)) is None or not camp.get("untied"):
        return pool_terms.abort_refused(camp["id"])
    return CancelResult(id=camp["id"], status="refused", mode="abort",
                        notice=(f"Refused, nothing was changed: {why}. cancel('{camp['id']}', 'drain') admits nothing "
                                f"more meanwhile.{_up_words(app, camp, blocks_up(app, camp))}"))


async def cancel_in_envelope(app: AppCtx, camp: dict[str, Any], mode: str) -> tuple[CancelResult, bool]:
    """A campaign of an envelope that is cancelled (`sched_jobs.cancel`'s `cancel_campaign`): its answer, and whether
    `draining` is that answer's last word — a pool whose end nothing here proves. One of those that nothing here can
    end is drained, whatever the envelope's cancel is."""
    pool = _pool(app, camp)
    if not pool.proves_end and pool.why_no_end(app, camp) is not None:
        mode = "drain"
    return await cancel_campaign(app, camp["id"], mode), not pool.proves_end


# ---- the stop (stop_endpoint / teardown_endpoint) --------------------------------------------------------------------

def live_campaigns(app: AppCtx) -> list[dict[str, Any]]:
    """The campaigns a stop here has to ask about (`campaigns_here`), by a read of the ledger now. Raises LedgerError
    where the ledger is there and cannot be read."""
    return campaigns_here(app, live_work.read(app))


def campaigns_here(app: AppCtx, work: live_work.LiveWork) -> list[dict[str, Any]]:
    """Those of `work`'s campaigns that can still bill and that this server can end: the bound endpoint's, and its
    facility's untied ones where that endpoint has a login channel."""
    return work.campaigns_on(app.state.endpoint_id) + (
        work.untied_at(facility_key(app)) if sched_jobs.reachable(app) else [])


def split_ends(app: AppCtx, camps: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """`camps` in two: those a stop can end, and asks about, and those it can only drain, with no question — nothing
    here can prove their pool's end (`proves_end`)."""
    ends = [c for c in camps if _pool(app, c).proves_end]
    return ends, [c for c in camps if c not in ends]


def outlive_endpoint(camps: list[dict[str, Any]]) -> bool:
    """Whether a teardown can keep these campaigns: there are some, and none is tied to the endpoint
    (`PoolBackend.tied_to_endpoint`), whose pool ends with it whatever the answer."""
    return bool(camps) and all(c.get("untied") for c in camps)


def stop_question(app: AppCtx, camps: list[dict[str, Any]], *, op: str = "stop") -> EndpointStatus:
    """A stop or teardown with a campaign here that can still bill: ask first, change nothing. A teardown ends a tied
    campaign's pool with the endpoint, so with one its words never offer "keep"; the blocks of an untied one are jobs of
    their own, and with only those it takes either answer (`outlive_endpoint`)."""
    if op == "teardown" and outlive_endpoint(camps):
        return _outlive_question(app, camps)
    starter = next((_pool(app, c) for c in camps if not c.get("untied")), _pool(app, camps[0])).starter
    call = "stop_endpoint(campaigns=…)" if op == "stop" else "teardown_endpoint(campaigns=\"cancel\")"
    what = (f"stop_endpoint(campaigns=\"cancel\") aborts each campaign (its pool's {starter} and blocks end) and "
            "releases the session's block; stop_endpoint(campaigns=\"keep\") releases only the session's block and "
            "leaves each campaign's pool running what it has out (it admits nothing more; draining, naming them)."
            if op == "stop" else
            f"A teardown stops every {starter} of this endpoint — each campaign's pool too: "
            "teardown_endpoint(campaigns=\"cancel\") aborts them first. To keep a campaign, do not tear down: "
            "stop_endpoint(campaigns=\"keep\")."
            + (f" (The blocks of {', '.join(own)} are jobs of their own: a teardown can keep them, once the others are "
               "ended.)" if (own := [c["id"] for c in camps if c.get("untied")]) else ""))
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                        notice=(f"Nothing was done: campaign(s) of this endpoint can still bill — {named(camps)}. "
                                f"{what} Ask the user, then call {call}."))
    st._asks = ("campaigns",)
    return st


def _outlive_question(app: AppCtx, camps: list[dict[str, Any]]) -> EndpointStatus:
    """A teardown's question about campaigns that can outlive its endpoint."""
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id, notice=(
        f"Nothing was done: campaign(s) can still bill — {named(camps)}. Their blocks are scheduler jobs of their own, "
        "which a teardown does not end by itself: teardown_endpoint(campaigns=\"cancel\") ends them over this "
        "endpoint's login channel, before it goes; teardown_endpoint(campaigns=\"keep\") admits nothing more, lets "
        "what is out finish and tears down — the blocks bill until they release themselves, and ending one sooner then "
        "needs connect_facility first. Ask the user, then call teardown_endpoint(campaigns=…)."))
    st._asks = ("campaigns",)
    return st


def _time_left(deadline: float | None) -> float | None:
    """What is left of a stop's `deadline` for its next campaign step, or None (no deadline); 0 when nothing is."""
    if deadline is None:
        return None
    room = deadline - time.monotonic()
    return room if room > 0.5 else 0.0


def keep_scope(app: AppCtx, camps: list[dict[str, Any]]) -> tuple[tuple[str, ...], tuple[int, ...]] | None:
    """What a stop that keeps the campaigns must spare: what starts each one's blocks, by its block request (and by its
    id, once an abort recorded one). None where all are tied to no endpoint: the release finds an endpoint's blocks by
    that endpoint, so never their jobs, and there is nothing to tell apart. Nothing is read here: the release finds
    them in the very command that cancels (scheduler_ops._scope_sh), and one that never started any has no block there
    and spares nothing — so the session's own block is released all the same (review round 1). The branch's review
    round 4: a read here, of whether each had started one, shared the swarms' and aborts' time, and one not read in
    time made the release refuse while the session's block billed on."""
    if not (tied := [c for c in camps if not c.get("untied")]):
        return None
    own = [_pool(app, c).spared(c) for c in tied]
    return tuple(i for i, _token in own if i is not None), tuple(t for _id, t in own if t is not None)


async def stop_cancel(app: AppCtx, camps: list[dict[str, Any]], *,
                      deadline: float | None = None) -> list[CancelResult]:
    """A stop's campaigns="cancel": each campaign aborted in turn (`cancel_campaign`), within the stop's `deadline` for
    them (the branch's review round 3: the aborts had no bound, and took the time of the steps after them). One the
    deadline cut short or did not reach has no result here (`after_stop` names it as not ended): it is paused, so it
    admits nothing more, and cancel('camp-…', 'abort') ends it."""
    out: list[CancelResult] = []
    for c in camps:
        try:
            if (room := _time_left(deadline)) == 0.0:
                raise TimeoutError
            out.append(await asyncio.wait_for(cancel_campaign(app, c["id"], "abort"), room))
        except TimeoutError:
            stop_keep(app, [_led(app).campaign(c["id"]) or c])
    return out


def stop_keep(app: AppCtx, camps: list[dict[str, Any]]) -> None:
    """A stop that keeps the campaigns: nothing more is admitted after a stop; what each has out runs on."""
    for c in camps:
        if c["state"] == "open":
            _set_campaign_state(app, c, "stop", reason="stop_endpoint")


async def keep_untied(app: AppCtx, camp: dict[str, Any]) -> None:
    """A teardown that keeps a campaign tied to no endpoint, while that endpoint is still there: it is paused, and its
    blocks that have not started are cancelled, since nothing would run on them (`PoolBackend.withdraw`)."""
    stop_keep(app, [camp])
    await _pool(app, camp).withdraw(app, camp)


def after_stop(st: EndpointStatus, camps: list[dict[str, Any]], choice: str,
               results: list[CancelResult] | None = None) -> EndpointStatus:
    """The stop's answer with this endpoint's campaigns in it: `keep` and `cancel`, the user's answer; `late`, campaigns
    that were not in the stop's question (one turned up after it, or its read failed) — kept as `keep` keeps them, and
    said so: a stop that has acted never answers "Nothing was done" (the branch's review round 1, D7 again). One whose
    release refused after this (our work on the block) says what it had done to them all the same, its status kept
    (the branch's review round 3: a refusal had said nothing of the campaigns it aborted or paused first) — one it
    paused, and one already paused or aborting as it was. A kept pool is "spared by the release" only when the
    scheduler confirmed that release (`st._released`; the branch's review round 4: said of a release that never
    went)."""
    if st.status not in ("down", "draining"):
        if choice != "cancel":
            paused = [c for c in camps if c["state"] == "open"]   # read before the stop paused them
            rest = [c for c in camps if c not in paused]
            st.notice = ((f"Paused first (nothing more is admitted): campaign(s) {', '.join(c['id'] for c in paused)}"
                          " — open_campaign(campaign_id=…, confirm_spend=True) resumes one. " if paused else "")
                         + (f"Left as they were (nothing more is admitted): {named(rest)}. " if rest else "")
                         + (st.notice or ""))
            return st
    elif choice in ("late", "keep"):
        spared = ("each campaign's pool was spared by the release and runs what it has out" if st._released else
                  "each campaign's pool runs what it has out — this stop's release was not confirmed (below), and it "
                  "never cancels their blocks")
        if choice == "late":
            st.status, st.spend_stopped = "draining", False
            st.notice = (f"Not ended: campaign(s) {named(camps)} were not in this stop's question (one turned up "
                         f"after it, or its read failed), so it kept them — {spared} (nothing more is admitted). "
                         "stop_endpoint(campaigns=\"cancel\") or "
                         + ", ".join(f"cancel('{c['id']}', 'abort')" for c in camps) + " ends one. "
                         + (st.notice or ""))
            return st
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        st.notice = (f"Kept running, as asked: {named(camps)} — {spared} (nothing more is admitted; "
                     "open_campaign(campaign_id=…, confirm_spend=True) resumes one). " + (st.notice or ""))
        return st
    got = {r.id for r in results or []}
    short = [c for c in camps if c["id"] not in got] if results is not None else []
    done = [c for c in camps if c not in short]
    left = [r for r in (results or []) if r.status != "down"]
    if left and st.status == "down":
        st.status, st.spend_stopped = "draining", None
    words = ""
    if short:   # the stop's time ran out before their abort was done (stop_cancel): never down (review round 3)
        st.spend_stopped = False
        if st.status == "down":
            st.status = "draining"
        words = (f"Not ended: campaign(s) {', '.join(c['id'] for c in short)} — the stop's time ran out before its "
                 "abort was done; it admits nothing more, but what it has out can still bill: "
                 + ", ".join(f"cancel('{c['id']}', 'abort')" for c in short) + " ends it. ")
    if done:
        words += (f"Aborted, as asked: {named(done)}"
                  + (f" — not all ended yet ({'; '.join(r.notice or r.id for r in left)})" if left else
                     " — nothing of their pools is out or listed") + ". ")
    st.notice = words + (st.notice or "")
    return st


def after_stop_drained(app: AppCtx, st: EndpointStatus, camps: list[dict[str, Any]],
                       choice: str | None) -> EndpointStatus:
    """The stop's answer with the campaigns it could only drain in it (`split_ends`), as their pool says it."""
    now = [_led(app).campaign(c["id"]) or c for c in camps]   # read after the pause (fix round 1: it said "open")
    return _pool(app, camps[0]).stop_answer(app, st, now, choice)


async def blocks_listed(app: AppCtx, camp: dict[str, Any]) -> bool:
    """Whether a block of the campaign can still bill, the scheduler asked now (its backend's `listing`)."""
    await _pool(app, camp).listing(app, camp)
    return bool(blocks_up(app, camp))


def cancel_not_gone(app: AppCtx, camp: dict[str, Any], why: str) -> str:
    """What a teardown that could not end an untied campaign's blocks says of it: why, and what can still bill."""
    return (f"the cancel did not go to campaign {camp['id']}'s blocks ({why}), and it rides this endpoint's login "
            f"channel, which a teardown removes.{_up_words(app, camp, blocks_up(app, camp))}")


def after_teardown(st: EndpointStatus, kept: list[dict[str, Any]], ended: list[CancelResult]) -> EndpointStatus:
    """The teardown's answer with the untied campaigns it kept, and those it ended first. What of them can still bill is
    named as the answer is given (`beside_untied`)."""
    words = []
    if kept:
        words.append(f"Kept, as asked: {named(kept)} — nothing more is admitted; what is out finishes, and the blocks, "
                     "jobs of their own, release themselves.")
    for r in ended:
        words.append(f"Ended first, as asked: {r.notice}" if r.status == "down" else
                     f"Campaign {r.id} was aborted first, as asked: the cancel went to its blocks, whose end is not "
                     "confirmed yet.")
    st.notice = " ".join([*words, st.notice or ""]).strip()
    return st


def _untimed(words: str) -> str:
    """The words without until when a block can bill, which each reading of it moves."""
    return re.sub(r", until \S+ at the latest", "", words)


def beside_untied(app: AppCtx, st: EndpointStatus, op: Literal["stop", "teardown"] = "stop",
                  about: Collection[str] | None = None) -> EndpointStatus:
    """The answer `st` of a stop or a teardown that did not ask, looked at once more as it is given: every campaign tied
    to no endpoint with a block that can still bill is named once, with until when and what ends it. One at a facility
    the call was `about` (None: every one) keeps the answer from `down` and its spend from stopped. One at any other is
    not this call's to end, and changes neither: it is in `st.elsewhere` (#368's rule for Jobs-mode jobs), put there by
    `elsewhere.name_on` where the session is connected to that facility. Nothing is awaited here. A ledger that could
    not be read may hold one of this call's: not `down` either."""
    if st.status == "needs_confirmation":
        return st
    try:
        rows = [(c, up) for c in live_work.read(app).campaigns if c.get("untied") and (up := blocks_up(app, c))]
    except (LedgerError, sqlite3.Error) as exc:
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
            st.notice = (f"{st.notice or ''} hpc-bridge's ledger could not be read ({type(exc).__name__}: {exc}), so a "
                         "campaign whose blocks can still bill is not named here: status() reads it again.").strip()
        return st
    if not rows:
        return st
    ours = [up for c, up in rows if about is None or c["facility"] in about]
    if ours and st.status == "down":
        st.status = "draining"
    if ours and st.spend_stopped is not False:   # a cancel sent to every one and not confirmed: not known
        st.spend_stopped = None if all(j.get("cancel_requested") for up in ours for j in up) else False
    connected = {facility_key(view) for view in elsewhere.others(app)}
    already, said, away = _untimed(st.notice or ""), [], []
    for c, up in rows:
        if c["facility"] in connected or _untimed(words := _up_words(app, c, up)) in already:
            continue   # `elsewhere.name_on` names it with the rest its facility has up, or the answer has already
        if about is None or c["facility"] in about:
            said.append(f"Campaign {named([c])}:{words}")
        else:
            away.append((c, f"campaign {named([c])}:{words}"))
    st.notice = " ".join(filter(None, [st.notice, *said])).strip()
    return _said_elsewhere(st, away, op, about or ())


def _said_elsewhere(st: EndpointStatus, away: list[tuple[dict[str, Any], str]], op: Literal["stop", "teardown"],
                    about: Collection[str]) -> EndpointStatus:
    """The answer with the campaigns (each with its words) of facilities it is not about, and the session is not
    connected to: as `sched_jobs` says the Jobs-mode jobs there."""
    if not away:
        return st
    for fac in sorted({c["facility"] for c, _words in away}):
        ids = [c["id"] for c, _words in away if c["facility"] == fac]
        st.elsewhere.append(Elsewhere(facility=fac, block_state="cold", campaigns=ids, stop=(
            f"connect_facility to {fac} with an endpoint hpc-bridge stands up, then "
            + ", ".join(f"cancel('{i}', 'abort')" for i in ids))))
    st.notice = (f"{st.notice or ''} Elsewhere, not this {op}'s to end: {' '.join(words for _c, words in away)} This "
                 f"answer's status and spend_stopped are for {', '.join(sorted(about))} alone; calling {op}_endpoint "
                 "again here does not end them.").strip()
    return st
