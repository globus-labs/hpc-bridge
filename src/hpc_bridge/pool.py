"""Batch phase 3a: campaign pools on an endpoint hpc-bridge stood up over SSH (vault `Planned/Batch and swarm
execution.md` §0, §3, §5, §7, §10 "Phase 3", "Phase 3a, stage A").

A campaign is a pool of its own: its own user endpoint (a block request of its own, `hpcb_block` — the same line of
hpc-bridge's template that names the session's blocks in their user endpoints' logs), `init_blocks: 0` (nothing starts
before a row is admitted), `min_blocks: 0` (the template's literal), up to `max_blocks` one-node blocks, a
`drain_period` that leaves every task its whole bound before the block's walltime, and the pool's own `max_idletime`.
Its config is fixed when it opens; its worst case to the deadline is reserved against the session's budget envelope
(phase 2a) for its whole life.

- **The window** is `max_blocks × nodes × workers` tasks, one worker per block until a result reports the block's
  `PARSL_WORKER_COUNT`. No worker is kept back: interactive work runs on the session's own block.
- **Chunks.** One row per task until a few rows have been measured, then ⌈60 s ÷ the median row⌉ rows per task (at
  most CHUNK_MAX, at most the backlog's share of the window). A chunk's wrapper starts no row once it is CHUNK_SPAN_S
  old, so a task runs at most CHUNK_SPAN_S + task_walltime_s (+ the wrapper's tail): `drain_period` is the walltime
  less that and a margin. The rows a chunk never started go back to the backlog unrun.
- **The stop is the campaign's.** An abort retires the pool's config first, drops the backlog, then has the pool's
  backend end it and read what is left (hpc_bridge.pool_backend). Other campaigns, Jobs-mode jobs and the session's own
  block are never touched.
- **The backends.** What the pool runs on answers for itself: `parsl_pool` on an endpoint hpc-bridge stood up over SSH,
  `mep_pool` on a facility's multi-user endpoint (drain-only there, or ended through its blocks' stewards).
"""
from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import math
import re
import secrets
import statistics
import sys
import time
from typing import Any, cast

from . import (
    backends,
    batch,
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
from . import envs as env_mod
from .config import _parse_hhmmss
from .context import (
    AppCtx,
    _no_facility_bound,
    facility_key,
    scheduler_of,
)
from .facility.remote import block_number
from .ledger import (
    ENVELOPE_ADMITTING,
    HOLDING,
    CampaignNotOpen,
    EnvelopeError,
    EnvelopeExhausted,
    Owner,
    RetiredConfig,
)
from .models import (
    NAME,
    NATIVE_ID,
    WALLTIME,
    BatchCounts,
    BatchStatus,
    CampaignInfo,
    CampaignResult,
    CancelResult,
    EndpointStatus,
    EnvelopeInfo,
    EnvelopeRequest,
)
from .notices.phrases import _skipped_end
from .pool_backend import (
    Answer,
    Ended,
    Listing,
    OpenPool,
    PoolBackend,
    PoolBusy,
    PoolPlan,
    PoolRefusal,
    PoolSpec,
    Queue,
    Room,
    RowRef,
    Sent,
    uec_hash,
)
from .pool_terms import drain_period_s, named, terms_of, uec_of, window_of
from .sched_channel import fig, iso_utc
from .terms import (
    cost_words,
    own_columns,
)

CAMP_ID = re.compile(r"^camp-[0-9a-f]{12}$")
STATES = ("open", "paused", "aborting", "closed")
CHUNK_TARGET_S = 60.0          # a task runs about this long once rows are measured
CHUNK_MAX = 64                 # rows in one task, at most
CHUNK_PROBE = 4                # rows measured before chunks grow (at most this many; the window's, if smaller)
# What one admission pass (`_admit`) sends at most, in scripts (#354): the SDK sends the tasks of one pass as one
# submission, and Globus Compute refuses a submission over 10 MB (TASK_PAYLOAD_TOO_LARGE; serialized, ~4/3 of the
# scripts). 2 MiB leaves room for two passes that meet. A chunk over what is left gives its last rows back to the
# backlog until it fits; a pass's first chunk always goes (one row, at least), and the next pass sends the rest.
PASS_MAX_BYTES = 2 * 1024 * 1024
MAX_BLOCKS = 64
MAX_WORKERS = 1024
MIN_IDLE_S = 30.0
MAX_IDLE_S = 86400.0
WALLS_KEPT = 64
TICK_S = 2.0
IDLE_TICK_S = 10.0             # the background pass while nothing of the campaign is out (its deadline still acts)
REST_EVERY_S = 10.0            # how often a restarted server pulls the chunks it holds no future for
PHASE = {"open": "open", "paused": "needs_confirmation", "aborting": "draining", "closed": "closed"}
_KEYS = frozenset({"max_blocks", "walltime", "task_walltime_s", "partition", "account", "nodes", "cores", "memory_gb",
                   "gpus", "whole_node", "workers_per_node", "max_idletime"})
_SERVERS = {
    "hpcb_block": "the pool's block request is hpc-bridge's own (it makes the pool's user endpoint its own): never "
                  "the caller's",
    "min_blocks": "a campaign's pool holds no block: it is sent min_blocks 0 on every facility",
    "hpcb_pool": "the pool's own token is hpc-bridge's (it makes the pool's user endpoint its own): never the caller's",
    "init_blocks": "a pool starts with no block (init_blocks 0): its first block starts with its first row",
    "drain_period": "hpc-bridge sets drain_period itself, from walltime and task_walltime_s",
    "max_workers_per_node": "use workers_per_node",
}


class PoolStateError(ValueError):
    """A campaign event its state does not allow (nothing admits unless open; nothing brings back an aborting or closed
    campaign; only a stop with its evidence settles one)."""


def _now() -> float:
    return time.time()


# ---- pure rules ---------------------------------------------------------------------------------------------------

def step(state: str, event: str, *, at_deadline: str = "drain", past_deadline: bool = False) -> str:
    """The campaign's state after `event` (see the module doc): open → paused (drain, restart, new_session, exhausted,
    deadline with at_deadline drain) → open again only on `resume`, never past the deadline; open or paused → aborting
    (abort, or a deadline with at_deadline abort) → closed on `settled` (the stop's evidence; a paused campaign only
    once its deadline passed); paused → closed on `drained` (its envelope admits nothing more and nothing of it is out
    or listed: review round 2). PoolStateError for what is never allowed."""
    if state not in STATES:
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


# ---- the pool's spec -------------------------------------------------------------------------------------------------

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
        if k not in _KEYS:
            why = _SERVERS.get(str(k), "a key a campaign's pool does not take")
            raise PoolRefusal(f"pool key {k!r}: {why}. A pool takes {', '.join(sorted(_KEYS))}")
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


# ---- this process's part of a campaign -------------------------------------------------------------------------------

def _led(app: AppCtx) -> Any:
    return ledger_session.ledger_of(app)


def _eid(app: AppCtx) -> str:
    return str(app.state.endpoint_id or "")


def _owner_row(camp: dict[str, Any]) -> Owner:
    return Owner(str(camp.get("owner_host") or ""), int(camp.get("owner_pid") or 0), camp.get("owner_start"))


def _mine(app: AppCtx, camp: dict[str, Any]) -> bool:
    return camp.get("session") == app.session_token


def _walls(camp: dict[str, Any]) -> list[float]:
    try:
        return [float(w) for w in json.loads(camp.get("walls") or "[]")]
    except (TypeError, ValueError):
        return []


def _backlog(led: Any, cid: str) -> int:
    return sum(led.counts(b["id"]).get("backlog", 0) for b in led.campaign_batches(cid) if b["state"] == "admitting")


def _chunk_now(led: Any, camp: dict[str, Any]) -> int:
    return next_chunk(_walls(camp), window=window_of(camp), backlog=_backlog(led, camp["id"]))


def _elsewhere(app: AppCtx, camp: dict[str, Any]) -> str | None:
    """Why this server cannot run the campaign's pool here, or None: it is bound to another endpoint or facility than
    the campaign's (its rows, its user endpoint and its stop are that endpoint's alone)."""
    eid, fac = camp.get("endpoint_id"), camp.get("facility")
    if app.state.endpoint_id != eid or (fac and facility_key(app) != fac):
        return (f"{camp['id']} runs on endpoint {eid} of {fac or 'its facility'}, and this server is bound to "
                f"{app.state.endpoint_id or 'no endpoint'}: connect_facility to {fac or 'that facility'} first. "
                "Nothing was sent")
    return None


def _live(app: AppCtx, camp: dict[str, Any]) -> Queue:
    """This process's live part of the campaign: one, whichever facility of the session asks. One that was only read on
    another facility, its own not connected then, moves here once this is its own."""
    cid = camp["id"]
    q = app.campaigns.get(cid)
    if q is not None:
        return q
    there = next((v for v in app.views() if cid in v.campaigns), None)
    if there is None:
        q = Queue(cid, backends.for_campaign(app, camp))
    else:
        q = there.campaigns[cid]
        if _elsewhere(app, camp) is not None:
            return q
        del there.campaigns[cid]
        if q.loop is not None:
            q.loop.cancel()
            q.loop = None
    app.campaigns[cid] = q
    return q


def _at_hand(app: AppCtx, camp: dict[str, Any]) -> Queue:
    """The campaign's live part here, or, where this process has none, an empty one that is not kept: what is only
    asked of its pool needs no more."""
    return app.campaigns.get(camp["id"]) or Queue(camp["id"], backends.for_campaign(app, camp))


def info_of(app: AppCtx, camp: dict[str, Any]) -> CampaignInfo:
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


def _set_state(app: AppCtx, camp: dict[str, Any], event: str, *, reason: str | None = None) -> dict[str, Any]:
    past = _now() >= float(camp["deadline"])
    new = step(camp["state"], event, at_deadline=str(camp.get("at_deadline") or "drain"), past_deadline=past)
    fields: dict[str, Any] = {"state": new}
    if new == "paused":
        fields["pause_reason"] = reason or event
    elif new == "open":
        fields["pause_reason"] = None
    elif new == "closed":
        fields["closed_at"] = _now()
        fields["close_reason"] = reason or event
    _led(app).update_campaign(camp["id"], **fields)
    _led(app).event(camp["id"], f"campaign.{event}", {"from": camp["state"], "to": new, "reason": reason})
    ledger_session.journal({"event": f"campaign.{event}", "campaign_id": camp["id"], "state": new, "reason": reason})
    if new == "closed":
        _close_reservation(app, camp)
        q = app.campaigns.pop(camp["id"], None)
        if q is not None:
            _drop_sent(app, q)
    return {**camp, **fields}


def _drop_sent(app: AppCtx, q: Queue) -> None:
    """Nothing the campaign sent is waited for any more."""
    for sent in q.sent.values():
        q.backend.dropped(app, sent)
    q.sent.clear()


def _close_reservation(app: AppCtx, camp: dict[str, Any]) -> None:
    """The campaign is over: its reservation ends, held at its worst case (as a confirmed block's is at a stop: never
    less than it could have billed)."""
    led = _led(app)
    j = led.job(camp.get("job_id") or "")
    if j is not None and j.get("state") in ("reserved", "queued", "running"):
        led.update_job(j["id"], state="done", charged=float(j.get("worst_case") or 0.0), committed=0.0,
                       meter_source=meter.RESERVATION, ended_at=_now())


def _refresh(app: AppCtx, camp: dict[str, Any]) -> dict[str, Any]:
    """The campaign as this server finds it: another session's whose server is gone is paused (its yes lived in that
    session); one past its deadline is drained or aborted, as its envelope says."""
    led = _led(app)
    if camp["state"] in ("open",) and not _mine(app, camp) and not led.holder_alive(_owner_row(camp)):
        camp = _set_state(app, camp, "restart", reason="restart")
    e = led.envelope(camp.get("envelope_id") or "")
    if camp["state"] == "open" and e is not None and e["state"] not in ("open", "exhausted"):
        camp = _set_state(app, camp, "drain", reason="envelope")   # its envelope admits nothing more
    if camp["state"] in ("open", "paused") and _now() >= float(camp["deadline"]) and camp.get("pause_reason") != \
            "deadline":
        camp = _set_state(app, camp, "deadline", reason="deadline")
        if camp["state"] == "aborting":
            _begin_abort(app, camp)
    if (camp["state"] in ("paused", "aborting") and _now() >= float(camp["deadline"])
            and backends.for_campaign(app, camp).over_by_clock(app, camp) and not led.campaign_holding(camp["id"])):
        camp = _set_state(app, camp, "settled", reason="deadline")   # nothing can read its blocks: over by the clock
    return camp


def _refused(reason: str, notice: str, **kw: Any) -> CampaignResult:
    return CampaignResult(phase="refused", reason=reason, notice=notice, **kw)


# ---- open_campaign ---------------------------------------------------------------------------------------------------

def _plan_refused(exc: PoolRefusal) -> CampaignResult:
    if exc.reason == "needs_account":
        return CampaignResult(phase="needs_account", reason="needs_account", notice=f"Nothing was opened: {exc}.")
    return _refused(exc.reason, f"Refused, nothing was opened: {exc}")


def _shown(wire: dict[str, Any]) -> str:
    """The template keys a pool sends, as a user reads them (`queue=debug, max_blocks=2, …`)."""
    return "the template keys " + ", ".join(f"{k}={v}" for k, v in wire.items())


def _key(app: AppCtx, spec: PoolSpec) -> tuple[Any, ...]:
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
        return _refused("no_facility", "No facility is connected: connect_facility first. Nothing was opened.")
    if exclude_jobs is not None and (not isinstance(exclude_jobs, list)
                                     or not all(isinstance(x, str) and NATIVE_ID.fullmatch(x) for x in exclude_jobs)):
        return _refused("invalid", "Refused, nothing was opened: exclude_jobs is a list of scheduler job ids (the ones "
                                   "the notice names)")
    if (own := governance.own_block_refusal(app, exclude_jobs)) is not None:
        return _refused("invalid", f"Refused, nothing was opened: {own}")
    if campaign_id is not None:
        if exclude_jobs:
            return _refused("invalid", "Refused, nothing was resumed: exclude_jobs goes with a new campaign's open, "
                                       "not a resume (campaign_id), which counts nothing new")
        return await _resume(app, campaign_id, confirm_spend=confirm_spend, agent_id=agent_id)
    b = backends.for_opening(app)
    if app.state.endpoint_id is None:
        return _refused("no_facility", "No endpoint is up: connect_facility first. Nothing was opened.")
    try:
        spec = parse_pool(pool)
    except PoolRefusal as exc:
        return _refused(exc.reason, f"Refused, nothing was opened: {exc}")
    if (no := await b.takes_pools(app)) is not None:
        return _refused(no.reason, f"Refused, nothing was opened: {no}")
    try:
        req = EnvelopeRequest(**(envelope or {})) if not isinstance(envelope, EnvelopeRequest) else envelope
        governance.check_envelope(req)
        hours = governance._deadline_hours(req)
    except (TypeError, ValueError, sched_channel.JobRefusal) as exc:
        return _refused("invalid", f"Refused, nothing was opened: the envelope: {exc}")
    if req.at_deadline == "abort" and (why := b.why_no_abort(app)) is not None:
        return _refused("invalid", f"Refused, nothing was opened: {why}")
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
    key = _key(app, spec)
    deadline = (float(mine["deadline"]) if mine is not None else
                governance.proposal_deadline(app.campaign_proposals, key, spec.walltime_s, hours))
    try:   # off the event loop: a facility's template renders in a child process
        plan = await asyncio.to_thread(b.plan, app, spec, deadline, req.site_backstop)
    except PoolRefusal as exc:
        return _plan_refused(exc)
    if spec.walltime_s > deadline - _now():
        return _refused("invalid", f"Refused, nothing was opened: a block's walltime ({spec.walltime}) does not fit "
                                   "before the envelope's deadline — ask for a longer deadline or a shorter walltime")
    if (why := _limit_refusal(led, mine, req, spec)) is not None:
        return CampaignResult(phase="needs_confirmation", reason="envelope_limit", terms=plan.terms,
                              notice=f"{why}. Nothing was opened.")
    if mine is not None:
        if exclude_jobs and confirm_spend:
            if (why := governance.exclusion_refusal(app, mine, exclude_jobs)) is not None:
                return _refused("invalid", f"Refused, nothing was opened: {why}")
            mine = sched_jobs.exclude_on_yes(app, mine, exclude_jobs)
        return await _open_in(app, b, mine, plan, limit_blocks=req.max_concurrent_blocks)
    # no envelope of this session here: propose one (the campaign's terms), or open it on the yes (governance.propose)
    p = await governance.propose(app, req, proposals=app.campaign_proposals, key=key, account=account, unit=plan.unit,
                                 worst=plan.terms.worst_case, basis=plan.terms.basis, deadline=deadline,
                                 confirm_spend=confirm_spend, what="campaign", call="open_campaign",
                                 nothing="Nothing was opened.", binds=plan.binds, exclude=exclude_jobs,
                                 readable=b.proves_end)
    if p.answer == "refused":
        return _refused(p.reason, p.words)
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
                                  f"{cost_words(plan.terms, plan.unit)}; init_blocks 0 (no block starts "
                                  f"before a row is admitted), min_blocks 0, up to {spec.max_blocks} block(s) of "
                                  f"{spec.walltime}; {plan.life}. It would send {_shown(plan.shown)}, "
                                  f"and {plan.own} on the yes. The envelope: a cap of "
                                  f"{sched_channel.fig_up(p.cap)} {plan.unit}, deadline {p.info.deadline}, site "
                                  f"backstop {req.site_backstop or 'none'}.{p.note} "
                                  f"{plan.binds} Ask the user; on their yes call open_campaign again with the same "
                                  "arguments and confirm_spend=True."))
    e, refused = governance.open_envelope(app, req, p, account=account, unit=plan.unit, agent_id=agent_id,
                                          exclude=exclude_jobs)
    if e is None:
        return _refused("envelope_ceiling", (refused.notice if refused is not None else None) or "")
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
        return _refused(refused.reason or "envelope_ceiling", refused.notice or "")
    return await _open_in(app, b, _led(app).envelope(e["id"]) or e, plan)


def _busy(app: AppCtx, e: dict[str, Any], plan: PoolPlan, wait: tuple[str, str]) -> CampaignResult:
    return CampaignResult(phase="busy", reason=wait[0], terms=plan.terms, envelope=governance.envelope_info(app, e),
                          notice=wait[1])


async def _open_in(app: AppCtx, b: PoolBackend, e: dict[str, Any], plan: PoolPlan, *,
                   limit_blocks: int | None = None) -> CampaignResult:
    """Reserve the campaign's worst case in envelope `e` (BEGIN IMMEDIATE: it fits, or nothing is recorded) — where the
    pool's scheduler can be read, only once what else the user runs has been read into it (`governance.first_reading`),
    and once the backend has made the pool ready (`prepare`); either not done just now answers `busy`, the yes kept on
    the open envelope — then record the campaign with its own block request and build its pool's runner. No task is
    sent: init_blocks 0."""
    led = _led(app)
    if b.proves_end:   # else nothing reads its scheduler (no channel): its envelope said so
        try:
            e, wait, _read = await governance.first_reading(app, e, call="open_campaign", done="opened")
        except sched_channel.LoginRefusal as exc:   # no Globus login works: refused as submit_job's, the yes kept
            return _refused("no_login", sched_channel.login_refusal_words(e, str(exc)[:1000], call="open_campaign",
                                                                          nothing="Refused, nothing was opened:"),
                            terms=plan.terms, envelope=governance.envelope_info(app, e))
        if wait is not None:
            return _busy(app, e, plan, wait)
    # a yes cannot fix it: refused
    if (why := governance.unit_refusal(e, plan.unit, call="open_campaign")) is not None:
        return _refused("envelope_unit",
                        f"Refused: the campaign: {why}. Nothing was opened.{governance.close_words(e)}",
                        terms=plan.terms, envelope=governance.envelope_info(app, e))
    used = {int(c["token"]) for c in led.campaigns()}
    rt = app.shapes.get("compute")
    if rt is not None and block_number(rt.user_endpoint_config.get("hpcb_block")) is not None:
        used.add(int(rt.user_endpoint_config["hpcb_block"]))
    cid = "camp-" + secrets.token_hex(6)
    try:
        ready = await b.prepare(app, plan, cid, frozenset(used))
    except PoolRefusal as exc:
        return _plan_refused(exc)
    except PoolBusy as exc:
        # our own login command in the way is over soon: nothing to tell the user
        tail = "" if exc.reason == "login_channel_busy" else (" If it keeps answering this, tell the user."
                                                              + governance.close_words(e))
        return _busy(app, e, plan, (exc.reason, governance.wait_words(e, str(exc), call="open_campaign",
                                                                      done="opened", tail=tail)))
    try:
        # nothing reserved or recorded for an endpoint that went
        if (changed := sched_channel.call_changed(app)) is not None:
            return _changed_open(changed)
        return await _record_open(app, e, plan, cid, ready, limit_blocks=limit_blocks)
    finally:
        await stewards.discard(app, ready.steward)   # a campaign not recorded: its steward's mailbox goes


async def _record_open(app: AppCtx, e: dict[str, Any], plan: PoolPlan, cid: str, ready: OpenPool, *,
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
                     block_request=ready.token)
    if ready.steward is not None:
        stewards.keep_box(app, "campaign", cid, ready.steward)   # its steward's row, now that its record exists
    camp = led.campaign(cid)
    assert camp is not None
    _live(app, camp)
    _start_loop(app, cid)   # its deadline acts with no tool call (review round 1)
    ledger_session.journal({"event": "campaign.open", "campaign_id": cid, "max_blocks": plan.spec.max_blocks,
                            "worst_case": terms.worst_case})
    info = governance.envelope_info(app, led.envelope(e["id"]) or e)
    ends = (f"end it with cancel('{cid}', 'drain')"
            + (f" — {plan.no_abort}" if plan.no_abort else f" or cancel('{cid}', 'abort')"))
    return CampaignResult(phase="open", campaign=info_of(app, camp), terms=terms, envelope=info,
                          user_endpoint_config=dict(ready.wire), notice=(
        f"{cid} is open in envelope {e['id']} with NO block started: its pool's first block starts with the first row "
        f"admitted. Its own user endpoint, up to {plan.spec.max_blocks} block(s) of {plan.spec.walltime} "
        f"({terms.basis}: at most {sched_channel.fig_up(terms.worst_case)} {plan.unit}{cost_words(terms, plan.unit)}); "
        f"{plan.life}. "
        f"Send rows with run_batch(command, rows, "
        f"task_walltime_s ≤ {plan.spec.task_walltime_s:g}, campaign_id='{cid}'); follow it with status('{cid}'); "
        f"{ends}."))


async def _resume(app: AppCtx, cid: str, *, confirm_spend: bool, agent_id: str = "") -> CampaignResult:
    """open_campaign(campaign_id=…): a paused campaign — a drain, a restart, another session — resumes only on the
    user's yes; the same pool, the same config, the same user endpoint."""
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return _refused("invalid", f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return _refused("invalid", f"no campaign {cid} in the ledger")
    camp = _refresh(app, camp)
    terms = terms_of(camp)
    if camp["state"] in ("aborting", "closed"):
        return _refused("closed", f"{cid} is {camp['state']}: it cannot be resumed. Open a new campaign.",
                        campaign=info_of(app, camp), terms=terms)
    if camp["state"] == "open" and _mine(app, camp):
        if (why := _elsewhere(app, camp)) is not None:   # before anything of it is made here
            return _refused("elsewhere", f"Refused: {why}.", campaign=info_of(app, camp), terms=terms)
        _live(app, camp)
        return CampaignResult(phase="open", campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp),
                              notice=f"{cid} is open: nothing to resume.")
    if camp["state"] == "open" and led.holder_alive(_owner_row(camp)):
        return _refused("invalid", f"{cid} is run by another hpc-bridge server ({_owner_row(camp)}): only that server "
                                   f"admits for it. status('{cid}') reads it from here.", campaign=info_of(app, camp))
    if _now() >= float(camp["deadline"]):
        return _refused("closed", f"{cid}'s deadline has passed: it cannot be resumed. Open a new campaign.",
                        campaign=info_of(app, camp), terms=terms)
    if (why := _elsewhere(app, camp)) is not None:
        return _refused("elsewhere", f"Refused: {why}.", campaign=info_of(app, camp), terms=terms)
    e0 = led.envelope(camp.get("envelope_id") or "")
    if e0 is not None and e0.get("approved_by") != app.session_token and governance._owner_alive(app, e0):
        return _refused("invalid", f"{cid}'s envelope {e0['id']} is another hpc-bridge session's, whose server still "
                                   f"runs: only that session admits for it. status('{cid}') reads it from here.",
                        campaign=info_of(app, camp), terms=terms)
    if e0 is None or e0["state"] not in ENVELOPE_ADMITTING:   # review round 2: the envelope governs a resume too
        what = f"envelope {e0['id']} is {e0['state']}" if e0 is not None else "envelope is gone from the ledger"
        return _refused("closed", f"Refused, nothing was sent: {cid}'s {what} — it admits nothing more, so the "
                                  "campaign cannot be resumed. Open a new campaign (it proposes a new envelope).",
                        campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp))
    reason = camp.get("pause_reason") or "restart"
    if not confirm_spend:
        return CampaignResult(phase="needs_confirmation", reason="restart" if reason in ("restart", "new_session")
                              else reason, campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp),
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
    camp = _set_state(app, {**camp, "session": app.session_token}, "resume", reason=None)
    old = app.campaigns.pop(cid, None)
    q = _live(app, camp)
    if old is not None:   # this process's own chunks still out: kept, never sent again
        q.sent = old.sent
    await _reconcile(app, camp, q)
    async with app.lock:
        admitted = _admit(app, led.campaign(cid) or camp)
    _start_loop(app, cid)
    camp = led.campaign(cid) or camp
    return CampaignResult(phase="open", campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp),
                          notice=f"{cid} resumed on the user's yes: {admitted} task(s) admitted now.")


# ---- admission and collection --------------------------------------------------------------------------------------

def _names_of(led: Any, q: Queue, bid: str) -> set[str]:
    if bid not in q.names:
        names = {"index"}
        for row in led.tasks(bid):
            r = json.loads(row["row_json"])
            names |= set(r) if isinstance(r, dict) else {"row"}
        q.names[bid] = names
    return q.names[bid]


def _admit(app: AppCtx, camp: dict[str, Any]) -> int:
    """Fill the campaign's window: each free task takes the next chunk of the batch with the fewest tasks out (round
    robin), reserved in the ledger (BEGIN IMMEDIATE: open, this session's, not retired, a free slot) and sent to the
    pool — at most PASS_MAX_BYTES of scripts a pass. Callers hold app.lock."""
    if camp["state"] != "open" or not _mine(app, camp) or _elsewhere(app, camp) is not None:
        return 0
    led = _led(app)
    q = _live(app, camp)
    room = q.backend.room(app, q, camp)
    if not isinstance(room, Room):
        return 0
    cid = camp["id"]
    win = room.window
    row_engine.wrapper_code()   # read before a chunk is reserved: a missing file raises with nothing changed
    sent = 0
    left = PASS_MAX_BYTES
    for _ in range(win):
        bs = [b for b in led.campaign_batches(cid) if b["state"] == "admitting"]
        cands = []
        for b in bs:
            c = led.counts(b["id"])
            if c.get("backlog", 0):
                out = len({t["chunk"] for t in led.tasks(b["id"], states=HOLDING) if t.get("chunk")})
                cands.append((out, float(b["created_at"]), b))
        if not cands:
            break
        _o, _t, b = min(cands, key=lambda x: (x[0], x[1]))
        backlog = sum(led.counts(x["id"]).get("backlog", 0) for _a, _b2, x in cands)
        k = next_chunk(_walls(camp), window=win, backlog=backlog)
        chunk = "c" + secrets.token_hex(8)
        try:
            rows = led.reserve_chunk(cid, b["id"], ledger_session.owner_of(app), k, window=win, chunk=chunk,
                                     uec_hash=q.backend.config_hash(), endpoint_id=str(camp.get("endpoint_id") or ""),
                                     session=app.session_token)
        except (CampaignNotOpen, RetiredConfig):
            break
        if not rows:
            break
        session = session_shell.Session(str(b.get("session_id") or "default"), app.scratch_root)
        need = float(b["task_walltime_s"]) + row_engine.WRAPPER_TAIL_S + batch.MARGIN_S if room.check_left else 0.0
        build = functools.partial(row_engine.chunk_script, str(b["command"]), results_dir=str(b["results_dir"]),
                                  batch_id=b["id"], task_walltime_s=float(b["task_walltime_s"]), session=session,
                                  names=_names_of(led, q, b["id"]), env_rec=env_mod.record_of(b), chunk=chunk,
                                  need_left_s=need)
        script = build([(t.index, t.attempt, t.row) for t in rows])
        while len(script) > left and len(rows) > 1:   # over what this pass may still send: its last rows go back
            keep = max(1, min(len(rows) - 1, len(rows) * max(0, left) // len(script)))
            for t in rows[keep:]:
                led.unsend(b["id"], t.index, t.attempt)
            rows = rows[:keep]
            script = build([(t.index, t.attempt, t.row) for t in rows])
        if len(script) > left and sent:   # not one row fits what is left: the next pass sends it
            for t in rows:
                led.unsend(b["id"], t.index, t.attempt)
            break
        left -= len(script)
        try:
            task = q.backend.send(app, q, tuple(RowRef(b["id"], t.index, t.attempt) for t in rows), script, chunk)
        except Exception as exc:  # noqa: BLE001 - never sent: the rows go back as they were
            for t in rows:
                led.unsend(b["id"], t.index, t.attempt)
            print(f"hpc-bridge: campaign {cid} chunk was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
            break
        q.sent[chunk] = task
        led.update_campaign(cid, last_send_at=_now())
        tid = getattr(task.handle, "task_id", None)
        for t in rows:
            if tid:
                led.set_task_id(b["id"], t.index, t.attempt, str(tid))
                task.noted = True
            ledger_session.journal({"event": "batch.admit", "batch_id": b["id"], "campaign_id": cid, "index": t.index,
                                    "attempt": t.attempt, "task_id": tid, "chunk": chunk, "rows": len(rows),
                                    "in_flight": led.chunks_out(cid), "capacity": win})
        sent += 1
    if sent:
        led.update_campaign(cid, heartbeat=_now())
        _note_group(app, camp, q)
    return sent


def _note_group(app: AppCtx, camp: dict[str, Any], q: Queue) -> None:
    """The task groups the pool's sends went out in, once the service minted them, on the record: a restarted server
    finds there the chunks whose ids it never recorded."""
    for tg in q.backend.facts().groups:
        if tg not in q.groups:
            _led(app).add_task_group(camp["id"], tg)
            q.groups.add(tg)


def _note_ids(app: AppCtx, camp: dict[str, Any], q: Queue) -> None:
    """Task ids the SDK set after the submit returned (its submitter thread sends, and the service answers, later):
    recorded on the chunk's rows as soon as they exist — the moment of the actual send, which the abort's grace counts
    from."""
    led = _led(app)
    for chunk, sent in list(q.sent.items()):
        tid = getattr(sent.handle, "task_id", None)
        if not tid or sent.noted:
            continue
        for t in led.chunk_rows(chunk):
            if t["state"] in HOLDING and not t.get("task_id"):
                led.set_task_id(t["batch_id"], int(t["idx"]), int(t["attempt"]), str(tid))
        sent.noted = True
        led.update_campaign(camp["id"], last_send_at=_now())
    _note_group(app, camp, q)


_FIELDS = ("rc", "tail", "stderr_tail", "stdout_path", "stdout_bytes", "truncated", "job_id", "host", "workers",
           "remaining_s", "started_at", "wall_s", "cpu_s", "peak_rss_kb", "why", "nproc", "cpus", "gpu_ids")


def _report_fields(rep: row_engine.TaskReport) -> dict[str, Any]:
    out = {"rc": rep.rc, "tail": rep.tail[-row_engine.TAIL_BYTES:],
           "stderr_tail": rep.stderr_tail[-row_engine.STDERR_TAIL_BYTES:],
           "stdout_path": rep.stdout_path, "stdout_bytes": rep.stdout_bytes, "truncated": int(bool(rep.truncated)),
           "job_id": rep.job, "host": rep.host, "workers": rep.workers, "remaining_s": rep.remaining_s,
           "started_at": rep.started, "wall_s": rep.wall_s, "cpu_s": rep.cpu_s, "peak_rss_kb": rep.peak_rss_kb,
           "why": rep.why, "nproc": rep.nproc, "cpus": rep.cpus, "gpu_ids": rep.gpu_ids}
    return {k: v for k, v in out.items() if k in _FIELDS}


def _ended_state(b: dict[str, Any]) -> str:
    return "cancelled" if b.get("cancel_requested") == "abort" or b["state"] == "cancelled" else "backlog"


def _collect(app: AppCtx, camp: dict[str, Any]) -> dict[str, Any]:
    """Every chunk of this process's that came back: its rows settled from their own results, the rows it never
    started back to the backlog (cancelled once their batch is), the block's workers and job learnt, the rows' walls
    kept for the next chunk's size. A row its chunk said nothing of is lost, on that evidence."""
    q = app.campaigns.get(camp["id"])
    if q is None:
        return camp
    _note_ids(app, camp, q)
    for chunk, sent in list(q.sent.items()):
        if not sent.handle.done():
            continue
        q.sent.pop(chunk, None)
        q.backend.dropped(app, sent)
        try:
            res = sent.handle.result()
        except Exception as exc:  # noqa: BLE001 - what it means for the rows is the backend's to say
            answer = q.backend.failure(exc)
            if answer is None:   # the channel's failure, not the task's: `_reconcile` finds its result
                q.last_recover = 0.0
                continue
        else:
            answer = q.backend.read(app, q, sent, res)
        _settle_chunk(app, camp, chunk, answer, sent)
    _finish_batches(app, camp["id"])
    return _led(app).campaign(camp["id"]) or camp


def _settle_chunk(app: AppCtx, camp: dict[str, Any], chunk: str, answer: Answer, sent: Sent | None = None) -> None:
    """One chunk's answer — its handle's (`sent`), or one pulled after a restart: its rows settled from their own
    results, the rows it never started back to the backlog (cancelled once their batch is), a duplicate attempt holding
    its slot as submit_unknown (its first copy's result is still to come), the block's workers and job learnt, the rows'
    walls kept for the next chunk's size. A row its chunk said nothing of is lost, on that evidence."""
    led = _led(app)
    camp = led.campaign(camp["id"]) or camp
    walls = _walls(camp)
    seen = json.loads(camp.get("blocks_seen") or "[]")
    workers = camp.get("workers_seen")
    rows = [r for r in led.chunk_rows(chunk) if r["state"] in HOLDING]
    if rows:
        bid = rows[0]["batch_id"]
        b = led.batch(bid)
        by = {(r["idx"], int(r["attempt"])): r for r in rows}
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
            if rep.cancelled:
                state = "cancelled"
            elif rep.rc == 0:
                state = "done"
            else:
                state = "failed"
            fields = _report_fields(rep)
            led.settle(bid, rep.index, rep.attempt, state, only_from=HOLDING, settled_by="result", **fields)
            ledger_session.event(bid, "batch.settle", rep.index, rep.attempt, state, campaign_id=camp["id"],
                                 job_id=rep.job, rc=rep.rc)
            if rep.wall_s is not None:
                walls.append(float(rep.wall_s))
            if rep.workers:
                workers = int(rep.workers)
            if rep.job and rep.job not in seen:
                seen.append(rep.job)
                led.add_block_seen(bid, rep.job)
        for i in answer.unstarted:
            r = next((x for x in rows if x["idx"] == i), None)
            if r is not None and (i, int(r["attempt"])) not in done:
                led.unsend(bid, i, int(r["attempt"]), state=_ended_state(b))
                done.add((i, int(r["attempt"])))
        near = answer.near_end.job if answer.near_end is not None else None
        if near and near not in seen:   # a block that took the chunk: seen, though it ran nothing
            seen.append(near)
            led.add_block_seen(bid, near)
        q = app.campaigns.get(camp["id"])
        if q is not None:
            q.backend.learn(app, q, sent, answer)
        for key in by:
            if key in done:
                continue
            why = answer.error or "its task ended with no result for it"
            if int(b.get("idempotent") or 0) and _ended_state(b) == "backlog":
                led.settle(bid, key[0], key[1], "backlog", only_from=HOLDING, evidence=why)
            else:
                led.settle(bid, key[0], key[1], "lost", only_from=HOLDING, settled_by=f"evidence: {why}"[:400],
                           evidence=why[:400])
            ledger_session.event(bid, "batch.settle", key[0], key[1], "lost", campaign_id=camp["id"], why=why[:200])
    upd: dict[str, Any] = {"walls": json.dumps(walls[-WALLS_KEPT:]), "blocks_seen": json.dumps(seen)}
    if workers:
        upd["workers_seen"] = int(workers)
    led.update_campaign(camp["id"], **upd)


async def _reconcile(app: AppCtx, camp: dict[str, Any], q: Queue) -> None:
    """After a restart (§4, as phase 1): the chunks a dead server sent, which this process holds no handle for. One
    whose task id is on the record is pulled and settled from its answer (pending: it may still run, and holds its
    slot). One whose id was never recorded is looked for in the campaign's task groups: a task the ledger does not
    know is pulled, and its answer names its chunk (`HPCB_CHUNK`); once every task of the recorded groups is accounted
    for, a row of an idempotent batch still without one goes back to the backlog. A non-idempotent one is never sent
    again on absence alone: its task may be in a group no record names, so it is lost on that evidence. A task
    of the groups that failed was sent, and its answer names no chunk: while one is there, no row is called never sent —
    each chunk still unplaced is settled from that failure, as phase 1 settles a failed task (review round 2).
    It only reads the service: in any state but closed, it starts nothing."""
    led = _led(app)
    stray = [t for t in led.campaign_holding(camp["id"]) if t.get("chunk") not in q.sent]
    if not stray or (q.last_recover and _now() - q.last_recover < REST_EVERY_S):
        return
    known = {str(t["task_id"]): str(t["chunk"]) for t in stray if t.get("task_id") and t.get("chunk")}
    before, q.last_recover = q.last_recover, _now()
    found = await q.backend.recover(app, q, known, (), frozenset())
    if found is None:   # nothing to read with: the next pass tries again
        q.last_recover = before
        return
    for chunk, answer in found.answers.items():
        _settle_chunk(app, camp, chunk, answer)
    # rows whose task the record does not name — never recorded, or a duplicate whose first copy's id is unknown —
    # are looked for in the task groups
    unsent = [t for t in led.campaign_holding(camp["id"]) if t.get("chunk") not in q.sent
              and (not t.get("task_id") or t["state"] == "submit_unknown")]
    groups = led.task_groups(camp["id"])
    if not unsent or not groups:
        _finish_batches(app, camp["id"])
        return
    recorded = frozenset(str(t["task_id"]) for b in led.campaign_batches(camp["id"]) for t in led.tasks(b["id"])
                         if t.get("task_id"))
    found = await q.backend.recover(app, q, {}, groups, recorded)
    if found is None:
        return
    for tid, answer in found.strays:
        ch = str(answer.key)
        for t in led.chunk_rows(ch):
            if t["state"] in HOLDING and not t.get("task_id"):
                led.set_task_id(t["batch_id"], int(t["idx"]), int(t["attempt"]), tid)
        _settle_chunk(app, camp, ch, answer)
    if found.complete:
        rest = [t for t in led.campaign_holding(camp["id"])
                if not t.get("task_id") and t.get("chunk") not in q.sent]
        if found.failed:   # sent, and its answer names no chunk
            why = (f"a task of the campaign's task group failed at the service ({found.failed[0][:200]}), and the "
                   "record cannot tell which of its unplaced chunks it was: each is settled from that failure, never "
                   "sent again on a presumption")
            for ch in sorted({str(t["chunk"]) for t in rest if t.get("chunk")}):
                _settle_chunk(app, camp, ch, Answer(error=why))
        else:
            for t in rest:   # back to the backlog — or cancelled, once its batch is (an abort)
                b = led.batch(t["batch_id"])
                if not int(b.get("idempotent") or 0) and _ended_state(b) == "backlog":
                    # never sent again on absence alone: its task may be in a group no record names (a runner rebuilt
                    # after a failed send mints its own), so it may have run — lost on that evidence, as a chunk's
                    # row with no result is (`_settle_chunk`; batch._reconcile_unsent's rule, code review #25)
                    why = ("its server died before recording its task, and the recorded task groups list nothing for "
                           "it: it may have run in a group no record names. Not sent again: the batch is not "
                           "idempotent")
                    led.settle(t["batch_id"], int(t["idx"]), int(t["attempt"]), "lost", only_from=HOLDING,
                               settled_by=f"evidence: {why}", evidence=why)
                    ledger_session.event(t["batch_id"], "batch.settle", int(t["idx"]), int(t["attempt"]), "lost",
                                         campaign_id=camp["id"], why="unknown fate, not idempotent")
                    continue
                led.unsend(t["batch_id"], int(t["idx"]), int(t["attempt"]), state=_ended_state(b))
                ledger_session.event(t["batch_id"], "batch.settle", int(t["idx"]), int(t["attempt"]), "never_sent",
                                     campaign_id=camp["id"])
    _finish_batches(app, camp["id"])


def _finish_batches(app: AppCtx, cid: str) -> None:
    led = _led(app)
    for b in led.campaign_batches(cid):
        if b["state"] in ("done", "cancelled"):
            continue
        c = led.counts(b["id"])
        if c.get("backlog", 0) == 0 and not any(c.get(s, 0) for s in HOLDING):
            led.update_batch(b["id"], state="cancelled" if b.get("cancel_requested") == "abort" else "done")


async def tick(app: AppCtx, cid: str) -> dict[str, Any] | None:
    """One pass of a campaign: collect what came back, take what this server finds (a restart, a deadline), admit what
    the window has room for."""
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return None
    q = app.campaigns.get(cid)
    if q is None and _reads(app, camp):
        q = _live(app, camp)          # a restarted server: what the dead one left out is read (review round 2)
    if q is not None:
        async with q.passing:
            camp = _collect(app, camp)
            camp = _refresh(app, camp)
            if camp["state"] == "aborting" and _mine(app, camp) and _now() - q.last_end >= REST_EVERY_S:
                q.last_end = _now()
                camp, _lst, _ended = await _abort_step(app, camp)   # an at_deadline abort acts with no tool call
            if _reads(app, camp):
                await _reconcile(app, camp, q)               # any state but closed: it only reads the service
            async for _verdict in q.backend.look(app, q, camp):
                pass   # a pool's own evidence settles no row: what became of one is its task's word, or the abort's
            camp = led.campaign(cid) or camp
            if camp["state"] == "open" and _mine(app, camp) and _elsewhere(app, camp) is None:
                async with app.lock:
                    _admit(app, camp)
    else:
        camp = _refresh(app, camp)
    return led.campaign(cid) or camp


def _reads(app: AppCtx, camp: dict[str, Any]) -> bool:
    """Whether this server reconciles the campaign's chunks: not closed, and its own — or its server is gone (a paused
    or aborting campaign a restart left: its finished chunks are collected, so a drain or an abort can end). Never a
    live server's: its own sends may still be on their way."""
    if camp["state"] == "closed":
        return False
    return _mine(app, camp) or not _led(app).holder_alive(_owner_row(camp))


def _start_loop(app: AppCtx, cid: str) -> None:
    q = app.campaigns.get(cid)
    if q is None or not app.batch_autoloop or (q.loop is not None and not q.loop.done()):
        return
    q.loop = app.reconciler.start_or_none("campaign", _loop(app, cid), key=cid,
                                          context=sched_channel.detached_context())


async def _loop(app: AppCtx, cid: str) -> None:
    """The campaign's background pass: collect, admit, and act at its deadline (an at_deadline abort included) with no
    tool call — every TICK_S while anything of it is out or waiting, every IDLE_TICK_S otherwise — until it is closed
    or another session's."""
    led = _led(app)
    while True:
        try:
            camp = await tick(app, cid)
        except Exception as exc:  # noqa: BLE001 - one failed pass is not the campaign's end
            print(f"hpc-bridge: campaign {cid} pass failed ({type(exc).__name__}: {exc})", file=sys.stderr)
            camp = led.campaign(cid)
        if camp is None or camp["state"] == "closed" or cid not in app.campaigns or not _mine(app, camp):
            return
        busy = (bool(app.campaigns[cid].sent) or camp["state"] == "aborting"
                or (camp["state"] == "open" and _backlog(led, cid)))
        await asyncio.sleep(TICK_S if busy else IDLE_TICK_S)


# ---- run_batch into a campaign ---------------------------------------------------------------------------------------

async def run_into(app: AppCtx, cid: str, *, command: Any, rows: Any, task_walltime_s: Any, results_dir: str | None,
                   session_id: str, idempotent: bool, env: Any, sized: bool, agent_id: str = "",
                   confirm_spend: bool = False) -> BatchStatus:
    """run_batch(…, campaign_id=…): the rows go to the campaign's own pool — never the session's block — with no spend
    question (the campaign's envelope is the approval) when that envelope's yes covers this call (`agent_id`, swarm
    phase 2: another conversation's rows need its own yes, confirm_spend=True); refused while the campaign admits
    nothing."""
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return batch.refused(f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return batch.refused(f"no campaign {cid} in the ledger: open one with open_campaign")
    if sized:
        return batch.refused(f"a campaign's rows take its pool's size (each block's, one worker a row): cores=, "
                              f"memory_gb=, gpus=, concurrency=, pin= and pilot= do not apply to {cid}. Run the rows "
                              "without them, or open a campaign of another size.")
    try:
        command, rows, wall, _names = row_engine.validate(command, rows, task_walltime_s)
    except row_engine.BatchRefusal as exc:
        return batch.refused(str(exc))
    if wall > float(camp["task_walltime_s"]) + 1e-9:
        return batch.refused(f"task_walltime_s {wall:g} is over {cid}'s own task_walltime_s "
                              f"{float(camp['task_walltime_s']):g} (its pool's drain period leaves room for that "
                              "much): split the rows' work, or open a campaign with a longer task_walltime_s")
    if results_dir is not None and not row_engine.RESULTS_DIR_RE.match(results_dir):
        return batch.refused(f"results_dir {results_dir!r} is not a plain absolute path (or one under $HOME / ~)")
    if (why := _elsewhere(app, camp)) is not None:
        return batch.refused(why)
    camp = await tick(app, cid) or camp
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
    env_rec, env_said, env_refusal = await batch.batch_env(app, env)
    if env_refusal is not None:
        return env_refusal
    bid = batch.new_id()
    rd = results_dir or f"{app.scratch_root.rstrip('/')}/batches"
    if not row_engine.RESULTS_DIR_RE.match(row_engine.batch_dir(rd, bid)):
        return batch.refused(f"the default results directory {rd!r} cannot be used; pass results_dir=")
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall, capacity=window_of(camp), results_dir=rd,
                  idempotent=idempotent, endpoint_id=camp.get("endpoint_id"), uec_hash=camp["uec_hash"],
                  session_id=session_id, owner=ledger_session.owner_of(app), facility=facility_key(app),
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], sized=False, env=env_rec,
                  campaign_id=cid)
    async with app.lock:
        admitted = _admit(app, led.campaign(cid) or camp)
    _start_loop(app, cid)
    out = _batch_status(app, bid)
    out.admitted = admitted
    out.notice = (f"{bid}: {len(rows)} row(s) accepted into {cid}; {admitted} task(s) sent now, at most {out.capacity} "
                  f"out at once ({out.chunk} row(s) a task; the window grows as its blocks report their workers). "
                  f"Results land in {row_engine.batch_dir(rd, bid)}. Follow it with status('{bid}', wait_s=60).") + (
                      f" The batch's env: {env_said}" if env_said else "")
    return out


def _batch_status(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50) -> BatchStatus:
    led = _led(app)
    b = led.batch(bid)
    camp = led.campaign(b.get("campaign_id") or "") or {}
    c = led.counts(bid)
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
    held = sum(c.get(s, 0) for s in HOLDING)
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
            f"{c.get('backlog', 0)} in the backlog of {total}")
    for k in ("lost", "cancelled"):
        if c.get(k):
            text += f", {c[k]} {k}"
    text += "."
    if phase == "needs_confirmation":
        text += (f" Paused ({reason}): it resumes when its campaign does — open_campaign(campaign_id='{cid}', "
                 "confirm_spend=True), on the user's yes.")
    if c.get("failed") and detail == "summary":
        text += f" status('{bid}', detail='failed') lists the failed rows with their exit codes."
    if camp:
        text += _short_words(app, camp, bid)
    return BatchStatus(
        batch_id=bid, phase=phase, tasks=total, chunk=_chunk_now(led, camp) if camp else 1,
        capacity=window_of(camp) if camp else int(b["capacity"] or 1),
        counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
        results=[batch.task_result(t, b) for t in rows], offset=offset, next_offset=nxt,
        results_dir=row_engine.batch_dir(str(b["results_dir"]), bid) if b.get("results_dir") else None,
        blocks_seen=json.loads(b.get("blocks_seen") or "[]"), reason=reason, notice=text,
        campaign=info_of(app, camp) if camp else None)


async def status_batch(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50,
                       wait_s: float = 0.0) -> BatchStatus:
    """status() of a batch that runs in a campaign: the campaign's pass first (collect, admit), then the batch — waiting
    up to `wait_s` for a change."""
    led = _led(app)
    cid = str(led.batch(bid).get("campaign_id") or "")
    deadline = time.monotonic() + max(0.0, min(float(wait_s or 0.0), batch.MAX_WAIT_S))
    before = batch.change_key(led, bid)
    await tick(app, cid)
    while time.monotonic() < deadline and batch.change_key(led, bid) == before:
        await asyncio.sleep(1.0)
        await tick(app, cid)
    _start_loop(app, cid)
    return _batch_status(app, bid, detail=detail, offset=offset, limit=limit)


async def resume_batch(app: AppCtx, bid: str, *, confirm_spend: bool) -> BatchStatus:
    """run_batch(batch_id=…) of a campaign's batch: one drained alone (cancel('batch-…', 'drain')) admits again on the
    user's yes while its campaign is open; a batch whose CAMPAIGN is paused resumes with it —
    open_campaign(campaign_id=…, confirm_spend=True)."""
    led = _led(app)
    b = led.batch(bid)
    cid = str(b.get("campaign_id") or "")
    camp = await tick(app, cid)
    if camp is None:
        return batch.refused(f"{bid}'s campaign {cid} is not in the ledger", bid=bid)
    if camp["state"] != "open" or not _mine(app, camp):
        out = _batch_status(app, bid)
        out.notice = (f"{bid} runs in {cid}, which is {camp['state']}"
                      + (f" ({camp.get('pause_reason')})" if camp.get("pause_reason") else "")
                      + (f": resume the campaign, on the user's yes — open_campaign(campaign_id='{cid}', "
                         "confirm_spend=True)." if camp["state"] == "paused" or not _mine(app, camp) else
                         ": it admits nothing more."))
        return out
    if b["state"] == "needs_confirmation":
        if not confirm_spend:
            out = _batch_status(app, bid)
            out.notice = (f"{bid} was drained: it admits again only on the user's yes — run_batch(batch_id='{bid}', "
                          "confirm_spend=True).")
            return out
        led.update_batch(bid, state="admitting", pause_reason=None)
        async with app.lock:
            _admit(app, led.campaign(cid) or camp)
        _start_loop(app, cid)
    return _batch_status(app, bid)


# ---- status and cancel of a campaign ---------------------------------------------------------------------------------

async def _listing(app: AppCtx, b: PoolBackend, camp: dict[str, Any]) -> Listing:
    """What is left of the campaign's pool, as its backend `b` reads it; not read where nothing here can."""
    why = b.why_no_end(app, camp)
    return await b.listing(app, camp) if why is None else Listing(False, said=why)


def _begin_abort(app: AppCtx, camp: dict[str, Any]) -> int:
    """The abort's first, local steps: retire the pool's config (no admission path can revive the pool), drop the
    backlog of every batch of the campaign (cancelled), mark the batches cancelled."""
    led = _led(app)
    led.retire(str(camp.get("endpoint_id") or ""), str(camp["uec_hash"]), why=f"{camp['id']} aborted")
    led.update_campaign(camp["id"], abort_at=_now())
    q = app.campaigns.get(camp["id"])
    if q is not None:
        _note_ids(app, camp, q)
        try:   # a task not handed to the service yet is cancelled: it is never sent
            q.backend.close()
        except Exception:  # noqa: BLE001 - closing is best-effort: the grace covers a send in flight
            pass
    dropped = 0
    for b in led.campaign_batches(camp["id"]):
        dropped += led.cancel_backlog(b["id"])
        if b["state"] not in ("done", "cancelled"):
            led.update_batch(b["id"], state="cancelled", cancel_requested="abort")
    return dropped


async def _abort_step(app: AppCtx, camp: dict[str, Any],
                      b: PoolBackend | None = None) -> tuple[dict[str, Any], Listing, Ended]:
    """The abort's facility steps, through the campaign's backend (`b`, else its own): end the pool, then read what is
    left. Nothing of it listed and the pool quiet: the rows still out are settled on that evidence, and the campaign is
    closed once none is."""
    led = _led(app)
    b = b or backends.for_campaign(app, camp)
    if (no := b.why_no_end(app, camp)) is not None:
        return camp, Listing(False, said=no), Ended("")
    ended = await b.end(app, camp)
    if ended.uep_id and not camp.get("uep_id"):
        led.update_campaign(camp["id"], uep_id=ended.uep_id)
    lst = await b.listing(app, camp)
    camp = led.campaign(camp["id"]) or camp
    seen = json.loads(camp.get("blocks_seen") or "[]")
    if new := [j for j in lst.jobs if j not in seen]:   # its own, though no row ever ran there: never taken for the
        led.update_campaign(camp["id"], blocks_seen=json.dumps([*seen, *new]))   # REPL's block (governance.unclaimed)
    # `down` needs the backend's word that the pool is quiet (nothing of it can start a block again) AND the last send
    # and the abort SEND_GRACE_S old: a send still in flight — the SDK sends later than the submit returns — revives a
    # user endpoint within ~18 s (S5), its log or not (review round 1)
    last = max(float(camp.get("abort_at") or 0.0), float(camp.get("last_send_at") or 0.0))
    young = _now() - last < pool_terms.SEND_GRACE_S
    if lst.ok and young:
        lst.said = (f"the last send or the abort was {max(0.0, _now() - last):.0f} s ago; a send still in flight can "
                    "start its user endpoint again, so nothing is settled before "
                    f"{pool_terms.SEND_GRACE_S:g} s")
    elif lst.ok and lst.unproven and not lst.jobs:
        lst.said = lst.unproven
    if lst.ok and not lst.jobs and lst.quiet and not young:
        why = ("the campaign's abort ended its user endpoint, and the scheduler lists none of its blocks")
        for t in led.campaign_holding(camp["id"]):
            led.settle(t["batch_id"], int(t["idx"]), int(t["attempt"]), "cancelled" if t["state"] == "in_flight"
                       else "lost", only_from=HOLDING, settled_by=f"evidence: {why}", evidence=why)
        if (q := app.campaigns.get(camp["id"])) is not None:
            _drop_sent(app, q)
        _finish_batches(app, camp["id"])
        camp = led.campaign(camp["id"]) or camp
        if camp["state"] == "aborting" and not led.campaign_holding(camp["id"]):
            camp = _set_state(app, camp, "settled", reason="abort")
    return camp, lst, ended


async def status_campaign(app: AppCtx, cid: str) -> BatchStatus:
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return batch.refused(f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return batch.refused(f"no campaign {cid} in the ledger")
    camp = await tick(app, cid) or camp
    lst: Listing | None = None
    b = backends.for_campaign(app, camp)
    if camp["state"] == "aborting":
        camp, lst, _ended = await _abort_step(app, camp, b)
    elif camp["state"] == "paused" and _now() >= float(camp["deadline"]) and not led.campaign_holding(cid):
        lst = await _listing(app, b, camp)   # past its deadline, drained: over once nothing of its pool is listed
        if lst.ok and not lst.jobs:
            camp = _set_state(app, camp, "settled", reason="deadline")
    _start_loop(app, cid)
    return _campaign_status(app, camp, lst)


def _short_words(app: AppCtx, camp: dict[str, Any], bid: str | None = None) -> str:
    """What a block gave the campaign's rows below what its terms said, from what the rows reported — the rows of
    batch `bid`, else of every batch of the campaign: the workers a block runs (PARSL_WORKER_COUNT), and the CPUs a row
    saw at its start (`nproc`) against its share of the terms' CPUs, ⌊CPUs ÷ its block's workers⌋ — a template that
    pins each worker to its own CPUs (Polaris's cpu_affinity) gives a row only its share, which is no shortfall. Read
    as one aggregate per call (`Ledger.nproc_by_block`), never the rows. A block is named only while it may still run —
    a row of it started less than the pool's walltime ago, as `_held_until` counts a healthy block; one with no start
    on record is named — so a block that has ended stops being named (review round 2). Not named: workers sharing a
    step bound below its --cpus-per-task (a launcher override), each of which sees more than its share. The Anvil field
    report of 2026-12-09: terms of 128 workers and 128 cores, a block of 1 worker on 1 CPU, nothing said while two
    blocks billed."""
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
    info = info_of(app, camp)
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
    pool = cast(PoolBackend, _at_hand(app, camp).backend)   # a campaign's rows always run on a pool
    text += pool.status_words(app, camp, lst.jobs if lst is not None else ()) + _short_words(app, camp)
    return BatchStatus(kind="campaign", phase=PHASE[camp["state"]], tasks=sum(c.values()),  # type: ignore[arg-type]
                       chunk=info.chunk, capacity=info.window,
                       counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
                       blocks_seen=info.blocks_seen, reason=camp.get("pause_reason"), notice=text, campaign=info,
                       envelope=_envelope_of(app, camp))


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
    the pool is listed); abort — retire the config, drop the backlog, end the pool's user endpoint and its jobs, ITS
    only (`down` once nothing of it is listed or running and nothing is out). Never another campaign's, a Jobs-mode
    job or the session's block."""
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
    pool = backends.for_campaign(app, camp)
    can = pool.why_no_end(app, camp) is None   # something here can end it, and read what is left of it
    if mode == "abort" and camp["state"] in ("open", "paused") and not can:
        if sched_channel.call_changed(app) is not None:   # no channel because the session moved: THE answer (round 6)
            return _moved_campaign(app, cid, mode, "none", 0, 0)
        return pool.cancel_answer(app, camp, mode, 0, 0, None) or pool_terms.abort_refused(cid)
    dropped = 0
    async with app.lock:   # admission stops FIRST, under the lock, before anything is released (§5)
        camp = led.campaign(cid) or camp
        if mode == "abort" and camp["state"] in ("open", "paused"):
            camp = _set_state(app, camp, "abort", reason="abort")
            dropped = _begin_abort(app, camp)
        elif mode == "drain" and camp["state"] == "open":
            camp = _set_state(app, camp, "drain", reason="drain")
    if _reads(app, camp):   # what came back, and what a dead server left out (review round 2): read, never sent
        q = _live(app, camp)
        async with q.passing:
            camp = _collect(app, camp)
            await _reconcile(app, camp, q)
        camp = led.campaign(cid) or camp
    if camp["state"] == "aborting":
        camp, lst, ended = await _abort_step(app, camp, pool)
    elif mode == "abort" and camp["state"] == "closed" and can and not pool.proves_end:
        # its last row's return closed it past its deadline, and a block of it may still be up, idle until the facility
        # releases it (the Anvil live check, 2026-12-14): its steward is the one channel that ends it, as an open
        # campaign's abort would, under the same drained rule (`MepPool.end`); the campaign stays closed
        ended = await pool.end(app, camp)
        lst = await pool.listing(app, camp)
    else:
        lst, ended = await _listing(app, pool, camp), Ended("")
    holding = len(led.campaign_holding(cid))
    if (own := pool.cancel_answer(app, camp, mode, holding, dropped, ended if can else None)) is not None:
        return own
    down = camp["state"] == "closed" or (lst.ok and not lst.jobs and holding == 0 and mode == "drain")
    over = False
    if down and mode == "drain" and camp["state"] == "paused":
        e = led.envelope(camp.get("envelope_id") or "")
        if e is None or e["state"] not in ENVELOPE_ADMITTING:   # nothing can resume it: closed, so its envelope can
            camp = _set_state(app, camp, "drained", reason="drained")
            over = True
    # the session moved during it: THE answer, its end in its three states
    if sched_channel.call_changed(app) is not None:
        return _moved_campaign(app, cid, mode, "none" if ended.changed is not None else ended.went, dropped, holding)
    if mode == "abort":
        word = (f"aborted: its config retired, {dropped} backlog row(s) cancelled, its user endpoint sent SIGTERM and "
                "its jobs cancelled (the session's block, other campaigns and Jobs-mode jobs untouched)")
        if ended.stale:
            word += "; a daemon.pid named a process that is not its user endpoint, so nothing was signalled there"
    elif over:
        word = ("drained and closed: nothing of it is out or listed, and its envelope admits nothing more, so it "
                "cannot be resumed")
    else:
        word = (f"drained: it admits nothing more; {holding} row(s) out finish on their own, and its blocks "
                f"idle-release after {float(camp.get('max_idletime_s') or 0):g} s"
                f"{_skipped_end(app, their=True)}"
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
    out = CancelResult(id=cid, status="down" if down else "draining", mode=mode,  # type: ignore[arg-type]
                       backlog_dropped=dropped, in_flight=holding,
                       blocks_left=pool.blocks_left(app, _at_hand(app, camp), camp),
                       notice=f"{cid} {word}.{tail}")
    out._went = ended.went   # sent only on its end marker or a steward's acceptance: never inferred from silence
    return out


async def cancel_in_envelope(app: AppCtx, camp: dict[str, Any], mode: str) -> tuple[CancelResult, bool]:
    """A campaign of an envelope that is cancelled (`sched_jobs.cancel`'s `cancel_campaign`): its answer, and whether
    `draining` is that answer's last word — a pool whose end nothing here proves. One of those that nothing here can
    end is drained, whatever the envelope's cancel is."""
    pool = backends.for_campaign(app, camp)
    if not pool.proves_end and pool.why_no_end(app, camp) is not None:
        mode = "drain"
    return await cancel_campaign(app, camp["id"], mode), not pool.proves_end


async def cancel_batch(app: AppCtx, bid: str, mode: str = "drain") -> CancelResult:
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
    if camp is not None and cid in app.campaigns:
        _collect(app, camp)
    c = led.counts(bid)
    out = sum(c.get(s, 0) for s in HOLDING)
    return CancelResult(id=bid, status="draining" if out else "down", mode=mode,  # type: ignore[arg-type]
                        backlog_dropped=dropped, in_flight=out,
                        notice=f"{bid} ({'aborted' if mode == 'abort' else 'drained'}) in campaign {cid}: {out} row(s) "
                               "still out" + ("" if mode != "abort" or not out else
                                              ", each ends within a few seconds (its CANCELLED marker)" if here else
                                              ", each to its own end (its facility is not connected: nothing told "
                                              "them to stop)") + ". The campaign runs on.")


# ---- the stop (stop_endpoint / teardown_endpoint) --------------------------------------------------------------------

def live(app: AppCtx) -> list[dict[str, Any]]:
    """The bound endpoint's campaigns that can still bill (not closed). Raises LedgerError where the ledger is there
    and cannot be read now."""
    return live_work.read(app).campaigns_on(app.state.endpoint_id)


def split_ends(app: AppCtx, camps: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """`camps` in two: those a stop can end, and asks about, and those it can only drain, with no question — nothing
    here can prove their pool's end (`proves_end`)."""
    ends = [c for c in camps if backends.for_campaign(app, c).proves_end]
    return ends, [c for c in camps if c not in ends]


def stop_question(app: AppCtx, camps: list[dict[str, Any]], *, op: str = "stop") -> EndpointStatus:
    """A stop or teardown with a campaign of this endpoint that can still bill: ask first, change nothing. A teardown
    takes only campaigns="cancel" (it ends their pools with the endpoint): its words never offer it "keep"."""
    call = "stop_endpoint(campaigns=…)" if op == "stop" else "teardown_endpoint(campaigns=\"cancel\")"
    what = ("stop_endpoint(campaigns=\"cancel\") aborts each campaign (its pool's user endpoint and blocks end) and "
            "releases the session's block; stop_endpoint(campaigns=\"keep\") releases only the session's block and "
            "leaves each campaign's pool running what it has out (it admits nothing more; draining, naming them)."
            if op == "stop" else
            "A teardown stops every user endpoint of this endpoint — each campaign's pool too: "
            "teardown_endpoint(campaigns=\"cancel\") aborts them first. To keep a campaign, do not tear down: "
            "stop_endpoint(campaigns=\"keep\").")
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                        notice=(f"Nothing was done: campaign(s) of this endpoint can still bill — {named(camps)}. "
                                f"{what} Ask the user, then call {call}."))
    st._asks = ("campaigns",)
    return st


def _room(deadline: float | None) -> float | None:
    """What is left of a stop's `deadline` for its next campaign step, or None (no deadline); 0 when nothing is."""
    if deadline is None:
        return None
    room = deadline - time.monotonic()
    return room if room > 0.5 else 0.0


def keep_scope(app: AppCtx, camps: list[dict[str, Any]]) -> tuple[tuple[str, ...], tuple[int, ...]]:
    """What a stop that keeps the campaigns must spare: each one's user endpoint, by its block request (and by its id,
    once an abort recorded one). Nothing is read here: the release finds them in the very command that cancels
    (scheduler_ops._scope_sh), and one that never started a user endpoint has no block there and spares nothing — so
    the session's own block is released all the same (review round 1). The branch's review round 4: a read here, of
    whether each had started one, shared the swarms' and aborts' time, and one not read in time made the release
    refuse while the session's block billed on."""
    own = [backends.for_campaign(app, c).spared(c) for c in camps]
    return tuple(uep for uep, _token in own if uep is not None), tuple(t for _uep, t in own if t is not None)


async def stop_cancel(app: AppCtx, camps: list[dict[str, Any]], *,
                      deadline: float | None = None) -> list[CancelResult]:
    """A stop's campaigns="cancel": each campaign aborted in turn (`cancel_campaign`), within the stop's `deadline` for
    them (the branch's review round 3: the aborts had no bound, and took the time of the steps after them). One the
    deadline cut short or did not reach has no result here (`after_stop` names it as not ended): it is paused, so it
    admits nothing more, and cancel('camp-…', 'abort') ends it."""
    out: list[CancelResult] = []
    for c in camps:
        try:
            if (room := _room(deadline)) == 0.0:
                raise TimeoutError
            out.append(await asyncio.wait_for(cancel_campaign(app, c["id"], "abort"), room))
        except TimeoutError:
            stop_keep(app, [_led(app).campaign(c["id"]) or c])
    return out


def stop_keep(app: AppCtx, camps: list[dict[str, Any]]) -> None:
    """A stop that keeps the campaigns: nothing more is admitted after a stop; what each has out runs on."""
    for c in camps:
        if c["state"] == "open":
            _set_state(app, c, "stop", reason="stop_endpoint")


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
    return backends.for_campaign(app, camps[0]).stop_answer(app, st, now, choice)
