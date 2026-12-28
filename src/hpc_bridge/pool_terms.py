"""What both kinds of pool bill and say: a campaign pool's worst case, the drain period that fits its rows, the size
its partition can give, and the words of its terms (vault `Modules/pool_terms.md`).

What it is: the rules the pool of jobs (`counterpart_pool`) and the facility pool (`mep_pool`) share. The two never
import each other, so what both need is here."""
from __future__ import annotations

import json
import math
import secrets
import time
from collections.abc import Collection, Sequence
from typing import Any, Literal

from . import governance, ledger_session, resources, row_engine, sched_channel, warmth
from .context import AppCtx, facility_key, facility_meta, scheduler_of
from .models import CampaignTerms, CancelResult
from .pool_backend import PoolPlan, PoolRefusal, PoolSpec, Record
from .sched_adapter import adapter_for
from .sched_channel import fig, iso_utc
from .terms import billing_cost, block_size, cost_line, queue_word, with_default_gpus

POOL_MARGIN_S = 120.0          # drain_period's margin: the admission margin plus a manager's start after its job's
POOL_IDLE_S = 120.0            # the idle release of a block of the pool of jobs (§7)
MIN_DRAIN_S = 60               # a block that drains sooner than this after it starts carries almost nothing
ENGINE_IDLE_S = 120.0          # GlobusComputeEngine's job_status_kwargs max_idletime, where a template sets none (S7)
LATE_IDLE_MARGIN_S = 30.0      # a block's idle release comes up to parsl's strategy period after max_idletime
TOKEN_MAX = 2 ** 48            # a pool's token is below it: digits only in a template, and exact in JSON
# the keys of a pool's config that hpc-bridge sets itself, and what is said to a caller that names one
OWN_KEYS = {
    "min_blocks": "a campaign's pool holds no block: it is sent min_blocks 0 on every facility",
    "hpcb_pool": "the pool's own token is hpc-bridge's (it makes the pool's user endpoint its own): never the caller's",
    "init_blocks": "a pool starts with no block (init_blocks 0): its first block starts with its first row",
    "drain_period": "hpc-bridge sets drain_period itself, from walltime and task_walltime_s",
    "max_workers_per_node": "use workers_per_node",
}
NO_BLOCK_YET = "init_blocks 0 (no block starts before a row is admitted), min_blocks 0"
NO_CHANNEL = ("no channel here can read or end this pool's blocks (a facility endpoint, or another endpoint than the "
              "bound one): its blocks idle-release on their own — or, if that is skipped (as after an external "
              "cancel), at the latest at their walltime")


def _now() -> float:
    return time.time()


def uec_of(rec: Record) -> dict[str, Any]:
    """The config a campaign's pool was opened with, as its record keeps it; {} where that cannot be read."""
    try:
        out = json.loads(rec.get("uec") or "{}")
    except ValueError:
        return {}
    return out if isinstance(out, dict) else {}


def terms_of(rec: Record) -> CampaignTerms | None:
    """The terms a campaign was opened on, as its record keeps them; None where they cannot be read."""
    try:
        return CampaignTerms(**json.loads(rec.get("terms") or "{}"))
    except (ValueError, TypeError):
        return None


def min_life_of(rec: Record) -> float:
    """How long a campaign's blocks live at least, by the terms it was opened on; 0 where they state none (a facility's
    pool, or one an earlier build opened: its idle time alone is as long as the minimum charge)."""
    said = terms_of(rec)
    return float(said.min_life_s or 0.0) if said is not None else 0.0


def drain_period_s(walltime_s: float, task_walltime_s: float) -> int:
    """parsl's drain_period for the pool: a manager takes no task this long after it starts, so the block has a whole
    task's bound (and a margin that also covers the manager's start after its job's) left for any task it took."""
    d = int(float(walltime_s) - row_engine.chunk_bound_s(task_walltime_s) - POOL_MARGIN_S)
    if d < MIN_DRAIN_S:
        need = math.ceil(row_engine.chunk_bound_s(task_walltime_s) + POOL_MARGIN_S + MIN_DRAIN_S)
        raise PoolRefusal(f"a block's walltime of {int(walltime_s)} s leaves no room for a task of task_walltime_s "
                          f"{float(task_walltime_s):g} s (a task runs at most "
                          f"{row_engine.chunk_bound_s(task_walltime_s):g} s, and a block needs a "
                          f"{POOL_MARGIN_S:g} s margin): ask for a walltime of at least {need} s or a shorter "
                          "task_walltime_s")
    return d


def worst_case(*, max_blocks: int, rate: float, walltime_s: float, idle_s: float, min_charge_h: float | None,
               horizon_s: float, drain_s: float | None = None, scheduler: str = "slurm",
               after: int | None = None, min_life_s: float = 0.0) -> float:
    """The most a campaign's pool can bill to its deadline. Each of its `max_blocks` slots
    holds one block at a time (parsl counts a draining block among them), back to back. `rate`: one block's billing
    per hour. A block holds its slot from its submission to its end — its slot time, queued and running — and is
    charged max(its run + A, the queue's minimum), A the charge allowance a facility may bill a job past its end
    (resources.CHARGE_ALLOWANCE_S); one that never runs is charged nothing. Its slot time is at least
    `shortest_life_s` — min(idle release, drain_period, walltime), the idle release no sooner than `min_life_s` after
    the block's start: its idle clock starts no earlier than its submission (parsl submits a block only for work
    queued), so even a block idle-released soon after it starts has held its slot that long; a busy one drains at its
    drain_period and parsl starts the next for the work queued (review round 1); walltime counts from its start. So its
    charge is at most its slot time × max(life + A, minimum) ÷ that life: the allowance and the minimum weigh most on
    the shortest block. In a slot, every block submitted before the deadline but the last had ended before the last was
    submitted, so their slot times sum to at most the horizon (review 2026-12, round 1: slot time, not run time — a run
    alone can be shorter than the life); the last, and on PBS (no --deadline) one more submitted after it for rows
    already out — `after` blocks in all — are charged at most max(walltime + A, minimum) each:

        per slot = horizon × max(life + A, minimum) ÷ life + after × max(walltime + A, minimum)

    One block is outside it: a queued one that nothing needs is cancelled after the idle time alone, and one that starts
    just before its cancel (PBS: a look, then a qdel) is charged the minimum for less slot time. The ledger bounds
    those: `reserve_block` submits none that the campaign's reservation, this figure, has no room for.

    With no minimum that is the horizon × (1 + A ÷ life) plus `after` × (walltime + A). (The pool's own bound, with
    drain_period counted — review 2026-12 — and, the allowance aside, never above round 2's min(n × max(minimum,
    walltime), horizon + after × walltime + n × minimum), n = ⌈horizon ÷ life⌉ + after, which it replaces.)"""
    hours = max(0.0, float(horizon_s)) / 3600
    if after is None:   # a facility endpoint's blocks never carry --deadline: two there (the caller says so)
        after = adapter_for(scheduler).pool_overrun_blocks
    factor = slot_factor(shortest_life_s(idle_s, drain_s, walltime_s, min_life_s), min_charge_h)
    return float(max_blocks) * float(rate) * (hours * factor + after * resources.billed_hours(walltime_s,
                                                                                              min_charge_h))


def window(max_blocks: int, workers_per_node: int | None, *, nodes_per_block: int = 1,
           measured: int | None = None) -> int:
    """Tasks out at once: max_blocks × nodes × workers — one worker per block until a block reported its own count
    (`measured`, PARSL_WORKER_COUNT), never more than the config allows."""
    if measured is None or measured < 1:
        per = 1
    elif workers_per_node:
        per = min(int(measured), int(workers_per_node))
    else:
        per = int(measured)
    return max(1, int(max_blocks) * max(1, int(nodes_per_block)) * per)


def window_of(camp: dict[str, Any]) -> int:
    seen = camp.get("workers_seen")
    return window(int(camp["max_blocks"]), camp.get("workers_per_node"), nodes_per_block=int(camp.get("nodes") or 1),
                  measured=int(seen) if seen else None)


def slot_factor(life_s: float, min_charge_h: float | None) -> float:
    """How many times its slot time a pool block can bill at most (`worst_case`): max(life + the charge allowance, the
    queue's minimum) ÷ life, `life_s` its shortest life (`shortest_life_s`)."""
    return max(resources.bill_bound_s(life_s), float(min_charge_h or 0.0) * 3600) / life_s


def slot_words(life_s: float, min_charge_h: float | None, walltime: str) -> tuple[str, str]:
    """How a pool's terms say what one block is charged (`worst_case`): (a block inside the horizon, one after it) —
    "its run + 3 min a facility may bill past it" or "max(…, the queue's 2 h minimum)"; "01:00:00 walltime + 3 min" or
    "max(…, 2 h minimum)"."""
    run = f"its run + {resources.ALLOWANCE_WORDS}"
    last = f"{walltime} walltime + {resources.CHARGE_ALLOWANCE_MIN} min"
    if min_charge_h:
        return (f"max({run}, the queue's {float(min_charge_h):g} h minimum)",
                f"max({last}, {float(min_charge_h):g} h minimum)")
    return run, last


def shortest_life_s(idle_s: float, drain_s: float | None, walltime_s: float, min_life_s: float = 0.0) -> float:
    """The shortest a pool block lives: its idle release (never before it is `min_life_s` old), its drain_period (none:
    its walltime), or its walltime."""
    return max(1.0, min(max(float(idle_s), float(min_life_s)), float(drain_s or walltime_s), float(walltime_s)))


def held_words(idle_s: float, min_life_s: float, whose: str = "its") -> str:
    """What the idle release waits for beside the idle time, to follow it: "" where that alone is long enough."""
    return (f", but not before {min_life_s:g} s after {whose} start ({whose} queue charges that much in any case)"
            if min_life_s > idle_s else "")


def size_refusal(app: AppCtx, spec: PoolSpec, uec: dict[str, Any], *, words: tuple[str, ...],
                 channel: Literal["ssh", "mep"]) -> None:
    """A pool size its partition cannot give — a slice of a whole-node partition, more cores, memory or GPUs than a node
    has, whole_node with fewer cores than a node — refused by name, as ensure_endpoint_up's is (resources.refusal on
    the pool's runtime config `uec`): never sent as another size (the Anvil field report of 2026-12-09: `cores: 8` on
    `wholenode` was accepted, and the 8 dropped at the wire). `words`: the spec's fields that are a size on this kind of
    endpoint (`channel`: "ssh" or "mep"). A partition that takes no one-node job is refused with no size named too: a
    pool's block is one node. Raises PoolRefusal."""
    named = {resources.ARG_KEYS[w] for w in words if getattr(spec, w) is not None}
    parts, word = facility_meta(app).partitions, queue_word(app)
    shape = resources.shape_of(parts, uec.get("partition"))
    why = resources.too_few_nodes(1, shape, word=word, partitions=parts or (), one_node=True)
    if why is None and named:
        why = resources.refusal(uec, shape, named=named, word=word, partitions=parts, channel=channel)
    if why is not None:
        raise PoolRefusal(why)


def drain_words(drain_s: int) -> str:
    """The pool's drain_period, by its name (a campaign's own drain — cancel(…, "drain") — is another thing)."""
    if drain_s:
        return f"drain_period {drain_s} s: a block takes no new row that long after it starts"
    return ("no drain_period (the template renders none), so each row checks its block's remaining walltime: it starts "
            "only while its block has the row's task_walltime_s left")


def taken(app: AppCtx) -> frozenset[int]:
    """The tokens a new pool must not draw: every campaign's."""
    return frozenset(int(c["token"]) for c in ledger_session.ledger_of(app).campaigns())


def draw_token(taken: Collection[int]) -> int:
    """A pool's token, which no other pool has (`taken`)."""
    token = secrets.randbelow(TOKEN_MAX - 1) + 1
    while token in taken:
        token = secrets.randbelow(TOKEN_MAX - 1) + 1
    return token


def abort_refused(cid: str, *, more: str = "") -> CancelResult:
    """An abort of a pool nothing here can end: nothing was changed, and what can be done instead."""
    return CancelResult(id=cid, status="refused", mode="abort", notice=(
        f"Refused, nothing was changed: {cid} is drain-only here — {NO_CHANNEL}. cancel('{cid}', 'drain') admits "
        f"nothing more.{more}"))


def named(camps: Sequence[dict[str, Any]]) -> str:
    return "; ".join(f"{c['id']} ({c['state']}, up to {c['max_blocks']} block(s))" for c in camps)


# ---- a pool of hpc-bridge's own jobs --------------------------------------------------------------------------------

def pool_config(app: AppCtx, spec: PoolSpec, *, workers: int | None, idle_s: float) -> dict[str, Any]:
    """The pool's config (hpc-bridge's names): the facility's compute defaults with the session's partition and
    account, never the session's block size."""
    uec = warmth._seed_uec(app, "compute", session_size=False)
    if spec.partition:
        uec["partition"] = spec.partition
    if spec.account:
        uec["account"] = spec.account
    for k in (*resources.SIZE_KEYS, resources.WORKERS):
        uec.pop(k, None)
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, gpus=spec.gpus,
                                    whole_node=spec.whole_node)
    for k, v in upd.items():
        if v is None:
            uec.pop(k, None)
        else:
            uec[k] = v
    # the route's default GPUs, by the pool's partition, unless the pool asked its own (gpus: 0 included): a pool block
    # on Delta's personal `gpuA40x4` asked none, which sbatch refuses (review round 2 of the Delta shapes)
    with_default_gpus(app, uec, asked=spec.gpus is not None)
    uec.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
                "walltime": spec.walltime, "drain_period": spec.drain_period_s, "max_idletime": float(idle_s)})
    if workers:
        uec[resources.WORKERS] = int(workers)
    return uec


def pool_plan(app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
    """The pool's config and terms: the block's size and rate as the facility gives them, its idle time, how long it
    lives at least (its queue's minimum charge: it is paid already, so the block stays for it), the worst case to
    `deadline`. How its config is shown, how a block lives and what makes the
    pool its own are its kind's to say (`shown`, `life`, `own`)."""
    probe = pool_config(app, spec, workers=None, idle_s=POOL_IDLE_S)
    size_refusal(app, spec, probe, words=("cores", "memory_gb", "whole_node", "gpus"), channel="ssh")
    size, shape = block_size(app, probe)
    sched = scheduler_of(app)
    got = resources.rate_of(size, shape, sched)
    if got is None or not got[0]:
        raise PoolRefusal("the pool's cost cannot be bounded: its partition's node size (or billing) is not known "
                          "— name cores= (or the partition hpc-bridge discovered) so a block's rate can be read",
                          reason="unbounded")
    rate, unit, _per = got
    min_h = resources.min_hours(shape, rate if unit == resources.BILLING_UNITS else None)
    idle = float(spec.max_idletime or POOL_IDLE_S)
    min_life = min(float(min_h or 0.0) * 3600, float(spec.walltime_s))   # (none lives past its walltime)
    workers = spec.workers_per_node or spec.gpus or size.gpus or size.cores or None
    uec = pool_config(app, spec, workers=workers, idle_s=idle)
    horizon = max(0.0, deadline - _now())
    worst = worst_case(max_blocks=spec.max_blocks, rate=float(rate), walltime_s=spec.walltime_s, idle_s=idle,
                       min_life_s=min_life, min_charge_h=min_h, horizon_s=horizon, drain_s=spec.drain_period_s,
                       scheduler=sched)
    worst = sched_channel._up(worst, 2)
    after = "one more" if adapter_for(sched).has_deadline else "two more (PBS has no --deadline)"
    life = shortest_life_s(idle, spec.drain_period_s, spec.walltime_s, min_life)
    release = ("the idle release, which waits until its queue's minimum charge is used," if min_life > idle else
               "the idle release")
    charged, last = slot_words(life, min_h, spec.walltime)
    basis = (f"{spec.max_blocks} block slot(s) × {fig(float(rate))} {unit}/h, each slot's blocks back to back: "
             f"a block lives at least {life:g} s ({release} or the drain period) and is charged {charged}, "
             f"so the {horizon / 3600:.4g} h to the deadline bill at most {slot_factor(life, min_h):.4g}× their "
             f"hours, plus {after}, each charged {last}")
    partition = uec.get("partition")
    account = uec.get("account") or None
    line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
    terms = CampaignTerms(
        facility=facility_key(app), scheduler=sched, account=account, partition=partition, nodes_per_block=1,
        max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
        memory_gb=size.memory_gb, gpus_per_node=size.gpus, workers_per_node=workers, walltime=spec.walltime,
        task_walltime_s=spec.task_walltime_s, drain_period_s=spec.drain_period_s, max_idletime_s=idle,
        min_life_s=min_life or None, rate=float(rate), unit=unit, min_charge_h=min_h, worst_case=worst, basis=basis,
        deadline=iso_utc(deadline) or "",
        binds=governance.BINDS + (" Every pool block carries the deadline (Slurm --deadline)."
                                  if adapter_for(sched).has_deadline else
                                  " PBS has no --deadline: a pool block's own walltime is its end."),
        site_backstop=backstop or "none", max_charge=line.max_charge, charge_unit=line.charge_unit,
        charge_basis=line.charge_basis)
    return PoolPlan(spec, uec, terms, float(rate), min_h, idle, workers, account, partition, deadline, unit,
                    binds=governance.BINDS, min_life_s=min_life)
