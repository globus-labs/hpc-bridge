"""A campaign's pool on a facility's multi-user endpoint (Polaris, …): shaped by the facility's template, and
DRAIN-ONLY, since hpc-bridge has no channel to that facility's scheduler (vault `Modules/mep_pool.md`).

What it is: on such an endpoint hpc-bridge does not own the template, so a campaign's pool is what that template renders
or fixes. `fit_facility_pool` builds the config the pool would send and reads it back through the template, rule by
rule, refusing by name what the pool cannot use:
- KNOWN — rendered from the config or fixed by the template: max_blocks (the pool's), min_blocks 0, init_blocks 0,
  walltime (the pool's), nodes_per_block 1, and the idle release (max_idletime; the engine's 120 s where the template
  sets none, said so). Fixed at another value: `not_rendered`; computed: `unbounded`.
- RENDERED where it is used: drain_period (where the template takes none, each row starts only while its block has
  its task_walltime_s left — `row_engine.chunk_script(need_left_s=)`); max_workers_per_node for workers_per_node; both
  available_accelerators and max_workers_per_node for a pinned pool (`gpus` = one worker per GPU).
- THE POOL TOKEN (`hpcb_pool`; S3a: its own user endpoint): an unrendered key on an open schema, else at the
  start of worker_init on a strict one (where the schema lists it), else refused.
- The facility's schema bounds every value sent (`schema`); a required account is asked for (`needs_account`).
A key the template does not render is not sent (the template's own value stands); only `hpcb_pool` goes unrendered.
"""
from __future__ import annotations

import asyncio
import json
import math
import shlex
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar

from . import globus_tasks, ledger_session, pool_terms, resources, row_engine, sched_channel, stewards, warmth
from .config import _parse_hhmmss
from .context import AppCtx, facility_caps, facility_key, facility_meta, facility_uep, is_ours, scheduler_of
from .models import BlockLeft, CampaignTerms, CancelResult, EndpointStatus
from .notices.phrases import _skipped_end, more_cpus_clause, personal_route_pointer
from .pool_backend import (
    Answer,
    Ended,
    Listing,
    NearEnd,
    OpenPool,
    Pause,
    PoolBackend,
    PoolPlan,
    PoolRefusal,
    PoolSpec,
    Queue,
    Record,
    Recovered,
    Room,
    RowRef,
    Sent,
    SliceFacts,
    Wait,
)
from .pool_terms import (
    ENGINE_IDLE_S,
    LATE_IDLE_MARGIN_S,
    drain_words,
    draw_token,
    shortest_life_s,
    size_refusal,
    slot_factor,
    slot_words,
    worst_case,
)
from .runner import LOST_WORKER
from .sched_adapter import adapter_for
from .sched_channel import fig, iso_utc
from .terms import billing_cost, block_size, cost_line, gpu_line_refusal

_MEP_UNREAD = ("this facility endpoint's template could not be read, so what a pool there would render — its blocks, "
               "walltime and idle release — is not known (a campaign there is shaped by it). Try again; if it "
               "persists, use run_batch on the session's block")


FACILITY_BINDS = ("The envelope binds what hpc-bridge starts: this campaign's pool, at most its max_blocks blocks at "
                  "once. It cannot bind a shell or code it cannot see — a qsub or sbatch inside a row, Python's "
                  "subprocess. A hard cap needs the site: an sbank suballocation, a Slurm GrpTRESMins, or a small "
                  "dedicated account.")

STEWARD_READ_EVERY_S = 10.0    # how often a campaign's own server reads its stewards' mailbox (hpc_bridge.stewards)
# …within this: a real read is a round trip, then a 1 s idle listen that says the mailbox is empty, and stewards.read
# keeps 1 s of its budget as the listen's own margin — at 1 s an empty mailbox's read could never succeed
STEWARD_READ_S = 3.0


@dataclass
class _Fitted:
    """A facility endpoint's pool as its template will run it: the runtime config (hpc-bridge's names), the wire config
    (the facility's names; every key rendered but `hpcb_pool`), and what the template makes of it."""

    runtime: dict[str, Any]
    wire: dict[str, Any]
    idle_s: float
    idle_said: str
    drain_s: int
    workers: int | None
    uep_exit_s: int | None
    scheduler: str
    usable_cpus: int | None = None   # the CPUs the template gives a block's worker (uep_template.usable_cpus), if set


def fit_facility_pool(app: AppCtx, spec: PoolSpec, *, pool_token: int | None,
                      min_charge_h: float | None = None, steward: dict[str, str] | None = None) -> _Fitted:
    """The pool's config on the bound facility endpoint, gated by its template (see the section's note). Raises
    PoolRefusal (reason mep | not_rendered | unbounded | schema | invalid | needs_account). `pool_token` (`hpcb_pool`)
    None: the config without it (the ask), its place still checked. `steward`: the pool blocks' steward key
    (stewards.KEY), which the facility's dispatch_uec turns into the first line of worker_init."""
    from . import template_render, uep_template

    uep = facility_uep(app)
    text = uep.template_text
    if not isinstance(text, str) or not text.strip():
        raise PoolRefusal(_MEP_UNREAD, reason="mep")
    try:
        template_render.names(text)
    except template_render.TemplateUnread as e:
        raise PoolRefusal(f"this facility endpoint's template cannot be read — {e} — so what a pool there would render "
                          "is not known; use run_batch on the session's block", reason="mep") from None
    raw_schema = uep.schema
    schema: dict[str, Any] = raw_schema if isinstance(raw_schema, dict) else {}
    raw_props = schema.get("properties")
    props: dict[str, Any] = raw_props if isinstance(raw_props, dict) else {}
    strict = schema.get("additionalProperties") is False
    kmap = dict(uep.key_map)
    sched = scheduler_of(app)

    def wk(k: str) -> str:
        return str(kmap.get(k, k))

    def renders(k: str) -> bool:
        return template_render.renders(text, wk(k)) and (not strict or wk(k) in props)

    def not_rendered(k: str, why: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template does not render `{wk(k)}`: {why}", reason="not_rendered")

    # the size words: only where the facility's own template takes them (`gpus` is the pin, below)
    for word, key in (("cores", resources.CORES), ("memory_gb", resources.MEM), ("whole_node", resources.WHOLE)):
        if getattr(spec, word) is not None and not (uep.takes_size_key is not None and uep.takes_size_key(key)):
            raise not_rendered(key, f"the facility's endpoint sets the block size — leave {word}= out")
    rt = warmth._seed_uec(app, "compute", session_size=False)   # the facility's compute defaults, fitted to its schema
    for k in (*resources.SIZE_KEYS, resources.WORKERS, "hpcb_pool", "max_idletime", "drain_period",
              "available_accelerators"):
        rt.pop(k, None)
    if spec.partition:
        rt["partition"] = spec.partition
    if spec.account:
        rt["account"] = spec.account
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, whole_node=spec.whole_node)
    rt.update({k: v for k, v in upd.items() if v is not None})
    size_refusal(app, spec, rt, words=("cores", "memory_gb", "whole_node"), channel="mep")
    rt.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
               "min_blocks": 0, "walltime": spec.walltime})
    if renders("drain_period"):
        rt["drain_period"] = int(spec.drain_period_s)
    if spec.max_idletime is not None:
        if not renders("max_idletime"):
            raise not_rendered("max_idletime", "its blocks' idle release is the template's own — leave "
                                               "max_idletime out")
        rt["max_idletime"] = round(max(float(spec.max_idletime), float(min_charge_h or 0.0) * 3600))
    elif min_charge_h and renders("max_idletime"):   # never below the queue's minimum charge (§7)
        held = uep_template.unsent_value(text, "max_idletime", runtime=template_render.client_runtime(),
                                         endpoint_version=uep.endpoint_version)
        if not isinstance(held, int | float) or held < min_charge_h * 3600:
            rt["max_idletime"] = math.ceil(min_charge_h * 3600)
    if spec.gpus:   # a pinned pool: one worker per GPU, each its own device (parsl's available_accelerators; A9)
        missing = [wk(k) for k in ("available_accelerators", "max_workers_per_node") if not renders(k)]
        if missing:
            raise PoolRefusal(f"gpus={spec.gpus} pins one worker per GPU, which needs this facility's template to "
                              f"render available_accelerators and max_workers_per_node; it does not render "
                              f"{', '.join(missing)} — leave gpus out (unpinned)", reason="not_rendered")
        if spec.workers_per_node is not None and spec.workers_per_node != spec.gpus:
            raise PoolRefusal(f"workers_per_node {spec.workers_per_node} with gpus={spec.gpus}: a pinned pool runs one "
                              f"worker per GPU — leave workers_per_node out, or send {spec.gpus}")
        rt["available_accelerators"] = int(spec.gpus)
        rt["max_workers_per_node"] = int(spec.gpus)
    elif spec.workers_per_node is not None:
        if not renders("max_workers_per_node"):
            raise not_rendered("max_workers_per_node", "it fixes its own workers per node — leave workers_per_node out")
        rt["max_workers_per_node"] = int(spec.workers_per_node)
    # the pool's own user endpoint: the service keys one on the config it is sent
    wi_key = wk("worker_init")
    if not strict:
        if pool_token is not None:
            rt["hpcb_pool"] = int(pool_token)
    elif wi_key in props and template_render.renders(text, wi_key):
        if pool_token is not None:
            own = str(rt.get("worker_init") or "").strip()
            rt["worker_init"] = f"true hpcb_pool={int(pool_token)}" + (f"; {own}" if own else "")
    else:
        raise PoolRefusal("this facility's schema is strict and takes no worker_init, so no value can make the pool "
                          "its own user endpoint (its blocks would be the session's) — campaigns cannot run here; use "
                          "run_batch on the session's block", reason="not_rendered")
    if steward is not None:
        stewards.set_key(rt, steward)
    wire = dict(uep.dispatch_uec(dict(rt)))
    for k in list(wire):   # not rendered: not sent — the template's own value stands (read below)
        if k in ("compute", "interface") or (k != "hpcb_pool" and not template_render.renders(text, k)):
            wire.pop(k)   # (compute, interface: hpc-bridge's own markers, never a facility template's keys)

    for k, v in wire.items():   # the schema first: the endpoint checks a config against it before it renders
        if isinstance(props.get(k), dict) and (why := uep_template._schema_problem(k, v, props[k])) is not None:
            raise PoolRefusal(f"`{k}`={v!r}: {why}", reason="schema")
    missing_keys = [k for k in (schema.get("required") or []) if isinstance(k, str) and k not in wire]
    if missing_keys == [wk("account")]:
        raise PoolRefusal("this facility charges every block to an account, and neither the pool nor the session "
                          "names one: ask the user which account (project) to charge, then send pool.account",
                          reason="needs_account")
    if missing_keys:
        raise PoolRefusal(f"the facility's schema requires {missing_keys}", reason="schema")
    try:   # submitted by hpc-bridge: rendered with the runtime its SDK sends, as the endpoint's version passes it
        cfg = template_render.render(text, wire, runtime=template_render.client_runtime(),
                                     endpoint_version=uep.endpoint_version)
    except template_render.TemplateUnread as e:
        if e.name is not None:
            raise PoolRefusal(f"this facility's template cannot be read here — {e} — so what a pool there would "
                              "render cannot be told; campaigns cannot run here; use run_batch on the session's block",
                              reason="unbounded") from None
        raise PoolRefusal(f"this facility's template does not render for the pool's config ({e}), so its blocks, "
                          "walltime and idle release are not known — campaigns cannot run here; use run_batch on the "
                          "session's block", reason="unbounded") from None
    if (directive := uep_template.template_directive(cfg, wire, scheduler_of(app))) is not None:
        raise PoolRefusal(f"this facility's template {directive}, so the terms would not describe the blocks that "
                          "run; campaigns cannot run here; use run_batch on the session's block", reason="unbounded")

    def fixed(key: str, got: Any, want: Any, fix: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template gives {key} as {template_render.said(repr(got))}, not the pool's "
                           f"own, and the pool needs {want!r} — {fix}", reason="not_rendered")

    def unread(key: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template gives no {key} the pool can read, so the pool cannot be bounded "
                           "— campaigns cannot run here; use run_batch on the session's block", reason="unbounded")

    for key, want, dflt, fix in (
            ("max_blocks", spec.max_blocks, 1, "ask for that many blocks at most"),
            ("min_blocks", 0, 0, "a campaign holds no block, so campaigns cannot run here"),
            ("init_blocks", 0, 1, "a campaign starts no block before a row, so campaigns cannot run here"),
            ("nodes_per_block", 1, 1, "a campaign's pool runs one-node blocks, so campaigns cannot run here")):
        got = uep_template.read(cfg, key, dflt)
        if not isinstance(got, int) or isinstance(got, bool):
            raise unread(key)
        if got != want:
            raise fixed(key, got, want, fix)
    wall = uep_template.walltime_of(cfg, sched, adapter_for(sched).default_block_walltime)
    if not isinstance(wall, str) or not _parse_hhmmss(wall):
        raise unread("walltime")
    if float(_parse_hhmmss(wall)) != spec.walltime_s:
        raise fixed("walltime", wall, spec.walltime, f"ask for walltime {wall!r}")
    idle = uep_template.read(cfg, "max_idletime", None)
    if idle is None:
        idle_s, said = ENGINE_IDLE_S, f"{ENGINE_IDLE_S:g} s — the engine's default; the template doesn't set it"
    elif isinstance(idle, int | float) and not isinstance(idle, bool) and idle > 0:
        idle_s = float(idle)
        said = f"{idle_s:g} s" + ("" if wk("max_idletime") in wire else " (the template's)")
    else:
        raise unread("max_idletime")
    # the drain_period that renders (the pool's own where the template takes it): a shorter one cycles blocks faster
    drain = uep_template.read(cfg, "drain_period", None)
    if drain is not None and (isinstance(drain, bool) or not isinstance(drain, int | float) or drain < 0):
        raise unread("drain_period")
    if wk("drain_period") in wire and int(drain or 0) != rt["drain_period"]:
        raise fixed("drain_period", drain, rt["drain_period"], "campaigns cannot run here")
    got_exit = uep_template.uep_exit(cfg)
    # the workers parsl runs: the template's max_workers_per_node, at most one per CPU its worker gets (PARSL_CORES —
    # the field report's block ran 1 worker where the terms had said the template's 128)
    return _Fitted(runtime=rt, wire=wire, idle_s=idle_s, idle_said=said, drain_s=int(drain or 0),
                   workers=uep_template.workers_of(cfg, sched), uep_exit_s=got_exit[2] if got_exit else None,
                   scheduler=sched, usable_cpus=uep_template.usable_cpus(cfg, sched))


def _usable_words(app: AppCtx, spec: PoolSpec, size: resources.Size, partition: str | None, cpus: int | None,
                  workers: int | None) -> str:
    """Where a block's worker gets fewer CPUs than the block may hold and bill, the CPUs a row's processes can use and
    how to get more (`more_cpus_clause`), said in the terms' basis — never the node's count alone (the Anvil field
    report of 2026-12-09). The session's rule (notices.spend `_usable_cpus_sentence`): a whole node that gives its
    worker fewer than its cores, or a block the template sizes that may be a whole node; not a slice, nor a size the
    pool asked where the partition decides."""
    cores, whole = size.cores, size.whole_node
    if cpus is None or whole is False or (whole and cores is not None and cpus >= cores):
        return ""
    if whole is None and (spec.cores is not None or spec.memory_gb is not None or spec.whole_node is False):
        return ""   # a size the pool asked (a slice), where the partition decides: as the session's (review round 2)
    held = (f" of the {cores} a block holds and bills" if whole and cores is not None else
            " of the whole node a block bills" if whole else ", though a block may hold — and bill — the whole node")
    ran = f", shared by its {workers} worker{'' if workers == 1 else 's'}" if workers is not None else ""
    return (f"; a row's processes can use {cpus} CPU{'' if cpus == 1 else 's'}{held}: the block's worker gets "
            f"cores_per_node {cpus} (Slurm --cpus-per-task={cpus}){ran} — "
            + more_cpus_clause(app, cpus, partition, whole=bool(spec.whole_node), arg="pool cores: N",
                               gpus=bool(spec.gpus or size.gpus)))


async def _place_steward(app: AppCtx, plan: PoolPlan, token: int, cid: str,
                         fitted: _Fitted) -> tuple[dict[str, Any], stewards.Prepared | None]:
    """A facility pool's steward (off app.lock): the placement (stewards.prepare_pool: the install and a credential this
    process laid down there must cover the pool's walltime), then the pool fitted again with its key —
    taken only where the template renders the steward's line added before what it renders with none
    (stewards.adds_only_the_steward) and the schema's bounds still hold. Anything else: the pool's config as it was,
    and why none (`not_rendered`), its placement's mailbox discarded. Returns (the wire to send, the placement)."""
    prep = await stewards.prepare_pool(app, fitted.runtime, walltime_s=plan.spec.walltime_s)
    if prep is None or not prep.placement.mailbox:
        return fitted.wire, prep
    key = stewards.key_of(prep.placement.mailbox, cid)
    text = stewards.snippet(prep.placement.mailbox, cid, plan.spec.walltime_s, proxy=facility_meta(app).node_proxy)
    try:
        keyed = await asyncio.to_thread(fit_facility_pool, app, plan.spec, pool_token=token, min_charge_h=plan.min_h,
                                        steward=key)
        ok = await asyncio.to_thread(stewards.adds_only_the_steward, app, fitted.wire, keyed.wire, text)
    except PoolRefusal:
        ok = False
    if ok:
        return keyed.wire, prep
    await stewards.discard(app, prep)
    return fitted.wire, stewards.Prepared(stewards.Placement(None, "not_rendered"))


def _steward_placed(app: AppCtx, rec: Record) -> bool:
    """The campaign's pool blocks carry a steward: its mailbox row has a mailbox, not closed (ledger read only)."""
    try:
        box = ledger_session.ledger_of(app).steward_box("campaign", str(rec["id"]))
    except Exception:  # noqa: BLE001 - unread: none, drain-only as before
        return False
    return box is not None and bool(box.get("mailbox")) and box.get("closed_at") is None


def _left_facility(app: AppCtx, rec: Record) -> list[BlockLeft]:
    """A facility endpoint's pool blocks, as its rows reported them: nothing here can read or end them. Each bills at
    the latest until its walltime from its first row's start (the block started before it) and the charge allowance a
    facility may bill past it (resources.bill_bound_s), and the user's own qdel/scancel on the facility ends it
    sooner."""
    led = ledger_session.ledger_of(app)
    wall = float(rec.get("walltime_s") or 0.0)
    first: dict[str, float] = {}
    for b in led.campaign_batches(rec["id"]):
        for t in led.tasks(b["id"]):
            job, st = t.get("job_id"), t.get("started_at")
            if job and isinstance(st, int | float) and st > 0:
                first[str(job)] = min(first.get(str(job), float(st)), float(st))
    cancel = adapter_for(str(rec.get("scheduler") or "")).cancel   # the campaign's own facility's
    out = []
    for j in json.loads(rec.get("blocks_seen") or "[]"):
        until = (first[str(j)] if str(j) in first else pool_terms._now()) + resources.bill_bound_s(wall)
        out.append(BlockLeft(job_id=str(j), bill_until=iso_utc(until), how_to_end=(
            f"`{cancel} {shlex.quote(str(j))}` on the facility ends it — once nothing of the campaign is queued or "
            "running: a cancel while work is queued gets a replacement block (S6); nothing here can cancel it. Else it "
            f"ends by itself after {float(rec.get('max_idletime_s') or 0):g} s idle{_skipped_end(app)}")))
    return out


def _blocks_words(blocks: list[BlockLeft]) -> str:
    """The blocks a facility endpoint's campaign left, for an answer that has no blocks_left of its own."""
    if not blocks:
        return ""
    return " Its block(s): " + "; ".join(f"{b.job_id}, billing at the latest until {b.bill_until} — {b.how_to_end}"
                                          for b in blocks) + "."


def _facility_ends(app: AppCtx, rec: Record, *, stewards: bool = False) -> str:
    """How a facility endpoint's drained campaign ends, said plainly (the user's choice, 2026-12-02): `draining`, its
    reservation held until its deadline; its blocks end by themselves. `stewards`: an abort through its blocks'
    stewards, which can end a block but never read the scheduler."""
    held = ("Its reservation ended at its deadline." if rec["state"] == "closed" else
            f"Draining — reservation held until {iso_utc(float(rec['deadline']))}.")
    if stewards:
        return (f"{held} A facility endpoint gives hpc-bridge no channel to its scheduler: only a block's own steward "
                "can end it, and nothing here reads the scheduler, so this answer stays `draining`. A block no steward "
                f"ended ends by itself, released after {float(rec.get('max_idletime_s') or 0):g} s idle"
                f"{_skipped_end(app)}. A block still pending in the queue reported nothing and cannot be named here "
                "(the user's own qstat/squeue lists it).")
    return (f"{held} A facility endpoint gives hpc-bridge no channel to its scheduler, so nothing here can read or end "
            "its blocks, and this answer stays `draining`. Each block ends by itself, released after "
            f"{float(rec.get('max_idletime_s') or 0):g} s idle{_skipped_end(app)}. A block still pending in "
            "the queue reported nothing and cannot be named here (the user's own qstat/squeue lists it).")


def _aborted_facility(app: AppCtx, rec: Record, holding: int, dropped: int, ended: Ended) -> CancelResult:
    """cancel(rec, "abort") on a facility endpoint through the pool's stewards (`MepPool.end`): its config retired
    and its backlog dropped by the queue, then — once drained — `end()` to its blocks' current stewards. The answer
    is `draining` for good, as a facility pool's always is (closing keeps today's evidence, or its deadline): each block
    its rows reported, the ones a steward's `end()` was accepted for said so (first-hand: its answer, `cancelling
    <job>`; the scheduler's accounting the confirmation, the user's own qdel/scancel the fallback if it is still
    listed), and the others with the user's own qdel/scancel, as before."""
    from .notices.stop import _same_job, _steward_ended

    cid, said = rec["id"], set()
    cancel = adapter_for(str(rec.get("scheduler") or "")).cancel + " {job}"
    left: list[BlockLeft] = []
    lines: list[str] = []
    accepted: set[str] = set()
    for b in _left_facility(app, rec):
        hit = next((j for j in ended.cancelled if _same_job(j, b.job_id)), None)
        if hit is None:
            left.append(b)
            continue
        said.add(hit)
        accepted.add(str(b.job_id))
        lines.append(_steward_ended(str(b.job_id), ended.cancelled[hit], cancel))
        left.append(BlockLeft(job_id=b.job_id, bill_until=b.bill_until, how_to_end=(
            f"its steward accepted end() and answered `cancelling {b.job_id}` — the scheduler's accounting is the "
            f"confirmation; if it is still listed, `{cancel.format(job=b.job_id)}` on the facility ends it")))
    lines += [_steward_ended(j, at, cancel) for j, at in ended.cancelled.items() if j not in said]
    out = " ".join(lines)
    more = "" if not holding else (f" {holding} row(s) of it are still out: once they are, cancel('{cid}', 'abort') "
                                   "again sends end() to its blocks' stewards (a queued task would make a replacement "
                                   "block).")
    rest = _blocks_words([b for b in left if str(b.job_id) not in accepted])
    return CancelResult(id=cid, status="draining", mode="abort", backlog_dropped=dropped, in_flight=holding,
                        blocks_left=left,
                        notice=(f"{cid} aborted: its config retired, {dropped} backlog row(s) cancelled; "
                                f"{ended.said or 'no end() sent'}.{(' ' + out) if out else ''}{more}{rest} "
                                f"{_facility_ends(app, rec, stewards=True)}"))


def _drained_facility(app: AppCtx, rec: Record, holding: int, mode: str = "drain") -> CancelResult:
    """cancel(rec, "drain") on a facility endpoint: admission stopped (the caller paused it), and the answer is
    `draining` for good — never `down` — naming each block its rows reported and the user's own qdel/scancel."""
    cid = rec["id"]
    what = ("closed at its deadline" if rec["state"] == "closed" else
            f"drained: it admits nothing more; {holding} row(s) out finish on their own (resume with "
            f"open_campaign(campaign_id='{cid}', confirm_spend=True))")
    return CancelResult(id=cid, status="draining", mode=mode, in_flight=holding,  # type: ignore[arg-type]
                        blocks_left=_left_facility(app, rec), notice=f"{cid} {what}. {_facility_ends(app, rec)}")


def _checks_left(rec: Record) -> bool:
    """Whether each row checks its block's remaining walltime itself (the terms': the template renders no drain_period
    to leave a row its bound)."""
    return bool(getattr(pool_terms.terms_of(rec), "row_walltime_check", False))


def runner_for(app: AppCtx, rec: Record) -> Any:
    """The pool's runner: for the campaign's OWN endpoint and its recorded config (never the bound endpoint's: a server
    bound elsewhere never sends a campaign's rows)."""
    ceiling = row_engine.chunk_bound_s(float(rec["task_walltime_s"])) + 60.0
    return app.runner_factory(str(rec.get("endpoint_id") or ""), user_endpoint_config=pool_terms.uec_of(rec),
                              walltime=ceiling, timeout=min(30.0, ceiling))


class MepPool(PoolBackend):
    """The facility endpoint's pool: planned by reading the facility's own template back. `rec`: the campaign whose pool
    this is, as recorded when it opened; None: the pool is not open yet, and only planned. No login shape reaches its
    scheduler, so it is ended and read through its blocks' stewards, where one is placed in them (hpc_bridge.stewards;
    vault `Planned/Stewards.md` §9), and only drained where none is.

    A task is a chunk (`row_engine.chunk_script`): one or more rows of one batch, sent through the pool's own runner,
    its own Executor for its own config. What the task's output says of each row is the answer (`read`); a chunk with
    no future here is asked for at the service, by its id or its task group (`recover`).

    Its template may render no drain_period (the terms' `row_walltime_check`): each row's wrapper then checks that its
    block has the row's bound left, and a chunk whose block had too little sends its rows back. Nothing goes out while
    every block is that near its end (`_held_until`)."""

    name: ClassVar[str] = "mep"
    starter: ClassVar[str] = "user endpoint"
    # the SDK's submitter thread sends after the submit returned, and a stray submit revived a user endpoint and a block
    # in ~18 s (spike S5)
    SEND_GRACE_S: ClassVar[float] = 60.0
    own_jobs: ClassVar[bool] = False

    def __init__(self, rec: Record | None = None) -> None:
        self.rec = rec
        self.runner: Any = None           # the pool's own, built at its first use (`_runner`)
        self.old_runners: list[Any] = []  # those whose result channel failed, closed once nothing is out
        self.steward_read: float = 0.0    # when its stewards' mailbox was last read
        # blocks too near their end that sent a chunk's rows back: job -> (when it has ended or idle-released, s left)
        self.near_end: dict[str, tuple[float, float]] = {}

    def _runner(self, app: AppCtx) -> Any:
        if self.runner is None:
            assert self.rec is not None   # a pool that is only planned sends and reads nothing
            self.runner = runner_for(app, self.rec)
        return self.runner

    # ---- planned and opened ----

    async def takes_pools(self, app: AppCtx) -> PoolRefusal | None:
        """Any facility endpoint may: its template, read here if it was not yet, decides pool by pool (`plan`)."""
        load = facility_uep(app).load_template
        if facility_uep(app).template_text is None and load is not None:
            try:   # the template not read yet: read before anything is offered
                await load()
            except Exception:  # noqa: BLE001 - not read: fit_facility_pool refuses by name (mep)
                pass
        return None

    def why_no_abort(self, app: AppCtx) -> str | None:
        return ("at_deadline 'abort' cannot be done on a facility "
                "endpoint (hpc-bridge has no channel to its scheduler, so nothing here can end the "
                "pool): send at_deadline 'drain' — the campaign stops admitting at its deadline. "
                + personal_route_pointer(app))

    def plan(self, app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
        """The pool the template gives (`fit_facility_pool`) and its terms: the rate in the facility's billing where
        its weights are known, else node-hours; the worst case with two walltimes after the horizon (no --deadline
        reaches a facility's blocks); the idle release as the usual end, the walltime as the sure one (#258, S6)."""
        from . import uep_template

        parts = facility_meta(app).partitions
        seed = warmth._seed_uec(app, "compute", session_size=False)
        partition = spec.partition or seed.get("partition")
        shape = resources.shape_of(parts, partition)
        if (why := gpu_line_refusal(app, seed, shape)) is not None:   # the entry's own GPU line, GPU-less partition
            raise PoolRefusal(why)
        node_gpus = None if shape is None else shape.node_gpus
        if spec.gpus and node_gpus == 0:
            raise PoolRefusal(f"gpus={spec.gpus}: queue {partition!r} has no GPUs (its nodes, as the registry knows "
                              "them) — leave gpus out, or name a GPU queue")
        if spec.gpus and node_gpus is not None and spec.gpus > node_gpus:
            raise PoolRefusal(f"gpus={spec.gpus}: a node of queue {partition!r} has {node_gpus} GPUs — ask for gpus="
                              f"{node_gpus} or fewer (one worker each)")
        fit = fit_facility_pool(app, spec, pool_token=None)
        size, _shape = block_size(app, fit.runtime)
        got = resources.rate_of(size, shape, fit.scheduler)
        min_h = resources.min_hours(shape, got[0] if got is not None and got[1] == resources.BILLING_UNITS else None)
        if min_h:   # the idle release raised to it, which leaves the size as it is
            fit = fit_facility_pool(app, spec, pool_token=None, min_charge_h=min_h)
        # none known (a whole node whose cores are not): its one node an hour — nothing meters a facility pool's blocks
        # in another unit, so the envelope opens in node-hours
        rate, unit = (got[0], got[1]) if got is not None and got[0] else (1.0, sched_channel.NODE_HOURS)
        horizon = max(0.0, deadline - pool_terms._now())
        worst = sched_channel._up(worst_case(max_blocks=spec.max_blocks, rate=rate, walltime_s=spec.walltime_s,
                                             idle_s=fit.idle_s, min_charge_h=min_h, horizon_s=horizon,
                                             drain_s=fit.drain_s or None, scheduler=fit.scheduler, after=2), 2)
        ends = (f"idle release: {fit.idle_said}; a block is released after it"
                + uep_template.skipped_end(fit.uep_exit_s, end=f"at its walltime ({spec.walltime})")
                + ", which this bound counts")
        blocks = (f"{spec.max_blocks} one-node block(s), billed in node-hours" if unit == "node-hours" else
                  f"{spec.max_blocks} block(s) × {fig(rate)} {unit} an hour")
        pinned = ""
        if spec.gpus:
            pinned = ((f"; pinned: {spec.gpus} of the node's {node_gpus} GPUs, one worker each"
                       + (" (the whole node bills)" if spec.gpus < node_gpus else "")) if node_gpus else
                      f"; pinned: {spec.gpus} workers, one GPU each (the node's GPU count is not known here)")
        life = shortest_life_s(fit.idle_s, fit.drain_s or None, spec.walltime_s)
        charged, last = slot_words(life, min_h, spec.walltime)
        basis = (f"{blocks}, back to back for the {horizon / 3600:.4g} h to the deadline — a block lives at least "
                 f"{life:g} s and is charged {charged}, so those hours bill at most {slot_factor(life, min_h):.4g}× — "
                 f"plus two more past it (no --deadline reaches a facility's blocks), each charged {last}; {ends}"
                 f"{pinned}"
                 + _usable_words(app, spec, size, partition, fit.usable_cpus, fit.workers))
        binds = (FACILITY_BINDS + " Drain-only: a facility endpoint gives hpc-bridge no channel to its scheduler, so "
                 "it cannot read or end this pool's blocks — a drain stops admission and each block ends by itself; "
                 + drain_words(fit.drain_s) + ". " + personal_route_pointer(app))
        account = fit.runtime.get("account") or None
        line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
        terms = CampaignTerms(
            facility=facility_key(app), scheduler=fit.scheduler, account=account, partition=partition,
            nodes_per_block=1, max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
            memory_gb=size.memory_gb, gpus_per_node=node_gpus or spec.gpus or size.gpus, workers_per_node=fit.workers,
            usable_cpus=fit.usable_cpus, walltime=spec.walltime, task_walltime_s=spec.task_walltime_s,
            drain_period_s=fit.drain_s, row_walltime_check=fit.drain_s == 0, max_idletime_s=fit.idle_s, rate=rate,
            unit=unit, min_charge_h=min_h, worst_case=worst, basis=basis, deadline=iso_utc(deadline) or "", binds=binds,
            site_backstop=backstop or "none", max_charge=line.max_charge,
            charge_unit=line.charge_unit, charge_basis=line.charge_basis)
        return PoolPlan(spec, fit.runtime, terms, rate, min_h, fit.idle_s, fit.workers, account, partition, deadline,
                        unit, fit.wire, life=f"{drain_words(fit.drain_s)}; released after {fit.idle_s:g} s idle",
                        binds=FACILITY_BINDS, own="its pool token (`hpcb_pool`)", no_abort=(
                            "drain-only here: a facility endpoint gives hpc-bridge no channel to its scheduler, "
                            "so an abort cannot be done"))

    async def prepare(self, app: AppCtx, plan: PoolPlan, campaign_id: str, taken: frozenset[int]) -> OpenPool:
        """Its pool token (`hpcb_pool`) where its template lets one ride, and a steward in each pool block, ITS stop:
        its key in the config the campaign keeps whole, only where the template carries it as an added line (stewards
        off: nothing, and the config as it was)."""
        token = draw_token(taken)
        fitted = await asyncio.to_thread(fit_facility_pool, app, plan.spec, pool_token=token, min_charge_h=plan.min_h)
        wire, prep = await _place_steward(app, plan, token, campaign_id, fitted)
        return OpenPool(wire, token, prep)

    # ---- admission ----

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        if (held := self._held_until(app, rec)) is not None:
            return Wait("every block of the pool is too near its end for a row: nothing is sent before "
                        f"{iso_utc(held)}, when one has ended or idle-released")
        return Room(pool_terms.window_of(rec), check_left=_checks_left(rec))

    def config_hash(self) -> str:
        assert self.rec is not None
        return str(self.rec["uec_hash"])

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        try:
            return Sent(key, rows, self._runner(app).submit(script))
        except Exception:   # never sent: the next chunk gets a runner of its own
            self.runner = None
            raise

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        pass

    async def withdraw(self, app: AppCtx, rec: Record) -> None:
        pass   # nothing here reaches its scheduler

    # ---- what came back ----

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        got = row_engine.parse_chunk(row_engine.shell_fields(result)[1])
        return Answer(key=got.chunk, reports=got.reports, unstarted=got.unstarted,
                      near_end=NearEnd(got.late_job, max(0.0, float(got.late_left or 0))) if got.late else None,
                      error=f"the chunk could not run: {got.failed}" if got.failed and not got.reports else None)

    def failure(self, exc: BaseException) -> Answer | None:
        if globus_tasks.client_side(exc):
            # the SDK's result watcher quit (a laptop asleep, a network down), not the task, which runs on in the pool:
            # its chunk keeps its slot, the next one gets a runner of its own, and `recover` reads its result by REST
            if self.runner is not None:
                print(f"hpc-bridge: a pool's result channel failed ({type(exc).__name__}: {exc}); rebuilding its "
                      "runner, results by REST", file=sys.stderr)
                self.old_runners.append(self.runner)
                self.runner = None
            return None
        text = f"{type(exc).__name__}: {exc}"   # the endpoint's verdict on the whole task
        return Answer(error=text, lost=bool(LOST_WORKER.search(text)))

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        if answer.near_end is None or answer.reports or self.rec is None:
            return
        # its block was too near its end for any of them: send nothing until it ends (the time it reported left) or
        # idle-releases with nothing sent (the pool's idle release and parsl's strategy margin), whichever is first
        # — so it goes, and new work gets a fresh block (fix round 1: a 30 s hold kept it busy, never released)
        left = answer.near_end.left_s
        idle = float(self.rec.get("max_idletime_s") or ENGINE_IDLE_S) + LATE_IDLE_MARGIN_S
        self.near_end[answer.near_end.job or "?"] = (pool_terms._now() + min(left, idle), left)

    def _held_until(self, app: AppCtx, rec: Record) -> float | None:
        """Until when the pool sends nothing: only while EVERY block it knows of is too near its end for a row (fix
        round 2: a hold for one near-end block starved a healthy one, which idled out) — the blocks its rows ran on
        still inside their walltime, and the near-end ones that sent rows back. Then until the first of those ends or
        idle-releases, so new work gets a fresh block; None: send."""
        now = pool_terms._now()
        near = {job: until for job, (until, _left) in self.near_end.items() if until > now}
        if not near:
            return None
        wall = float(rec.get("walltime_s") or 0.0)
        led = ledger_session.ledger_of(app)
        healthy = {str(t["job_id"]) for b in led.campaign_batches(rec["id"]) for t in led.tasks(b["id"])
                   if t.get("job_id") and isinstance(t.get("started_at"), int | float)
                   and float(t["started_at"]) + wall > now} - set(near)
        return None if healthy else min(near.values())

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        if not known and not groups:   # its server died before the service named a group: nowhere to look
            return Recovered()
        who = f"campaign {q.id}"
        client = globus_tasks.reading_client(app, self._runner(app), who)
        if client is None:
            return None
        return await globus_tasks.recover(client, who, q, known, groups, recorded,
                                          read=lambda result: self.read(app, q, None, result),
                                          names_its_rows=lambda answer: bool(answer.key))   # its chunk

    # ---- the slice between its rows ----

    async def look(self, app: AppCtx, q: Queue, rec: Record) -> None:
        await self._read_stewards(app, rec)

    async def _read_stewards(self, app: AppCtx, rec: Record) -> None:
        """The campaign's stewards' mailbox, read by its own server at most every STEWARD_READ_EVERY_S, within
        STEWARD_READ_S (hpc_bridge.stewards: what they say is kept in the steward table, never in a campaign, batch or
        row record — it settles nothing). So a pass spends at most STEWARD_READ_S (3 s) more, one pass in ten seconds
        at most, only on the server that runs the campaign, never under app.lock. Stewards off, no mailbox, or closed:
        nothing."""
        if not (app.stewards and is_ours(app, rec.get("session")) and rec["state"] != "closed"):
            return
        if pool_terms._now() - self.steward_read < STEWARD_READ_EVERY_S:
            return
        self.steward_read = pool_terms._now()
        try:
            await stewards.read(app, "campaign", str(rec["id"]), budget_s=STEWARD_READ_S)
        except Exception:  # noqa: BLE001 - a read that failed is no evidence of anything: tried again next time
            pass

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        return None

    def facts(self) -> SliceFacts:
        groups = (getattr(r, "task_group_id", None) for r in (self.runner, *self.old_runners) if r is not None)
        return SliceFacts(groups=tuple(str(g) for g in groups if g))

    def passed(self, app: AppCtx, q: Queue) -> None:
        if not q.sent:
            globus_tasks.close_all(self.old_runners)

    def close(self) -> None:
        globus_tasks.close_all(self.old_runners)
        if self.runner is not None:
            self.runner.close()

    # ---- its end ----

    def _row_check_words(self, app: AppCtx, rec: Record) -> str:
        """What each row's check of its block's remaining walltime did, said plainly: a block too near its end that
        sent rows back, and until when nothing is sent; blocks whose end could not be read (their rows started
        unchecked)."""
        if not _checks_left(rec):
            return ""
        out = ""
        for job, (until, left) in self.near_end.items():
            if until > pool_terms._now():
                out += f" Block {job} had {left:.0f} s left — too near its end for a row: its rows went back unrun."
        if (held := self._held_until(app, rec)) is not None:
            out += (f" Every block of the pool is that near its end, so it sends nothing before {iso_utc(held)} "
                    "(by then one has ended or idle-released, and new work gets a fresh block).")
        led = ledger_session.ledger_of(app)
        unknown = sorted({str(t["job_id"]) for b in led.campaign_batches(rec["id"]) for t in led.tasks(b["id"])
                          if t.get("job_id") and t.get("started_at") and t.get("remaining_s") is None})
        if unknown:
            out += (f" Block(s) {', '.join(unknown)}: the end is not known (the scheduler did not say), so their rows "
                    "started without the walltime check, and one may be cut at the block's walltime (settled as such).")
        return out

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        return "nothing here writes in its blocks' file system (a facility endpoint has no login shape)"

    def why_no_end(self, app: AppCtx, rec: Record) -> str | None:
        """Its blocks' stewards end and read it, with stewards on and one placed in them (its mailbox open)."""
        return None if app.stewards and _steward_placed(app, rec) else pool_terms.NO_CHANNEL

    async def end(self, app: AppCtx, rec: Record) -> Ended:
        """`end()` to each of its current stewards (several blocks may run at once; one whose `end()` was accepted is
        never called again), concurrently, each call bounded — only once the campaign is drained: no row of it holds a
        slot, and the last send and the abort are SEND_GRACE_S old, since a queued or in-flight task makes a
        replacement block (A4). `Ended.cancelled`: the jobs they said they cancel."""
        holding = len(ledger_session.ledger_of(app).campaign_holding(rec["id"]))
        age = pool_terms._now() - max(float(rec.get("abort_at") or 0.0), float(rec.get("last_send_at") or 0.0))
        if holding or age < self.SEND_GRACE_S:
            why = (f"{holding} row(s) of it still hold a slot" if holding else
                   f"the last send or the abort was {max(0.0, age):.0f} s ago")
            return Ended(f"not drained: {why}, and a queued or running task makes a replacement block, so no end() "
                         "was sent")
        done = await stewards._end_calls(app, "campaign", [str(rec["id"])], once=True,
                                         budget_s=stewards.STOP_READ_S + stewards.STOP_END_S)
        return Ended(f"end() was accepted by {len(done)} steward(s) of its blocks",   # none answered: it may have
                     cancelled={str(a["cancelling"]): (agent, at) for agent, a, at in done},   # run (no answer came)
                     went="sent" if done else "maybe")

    async def listing(self, app: AppCtx, rec: Record) -> Listing:
        """Its mailbox read (`ok`: the read succeeded). `jobs`: its block jobs not ended first-hand — those of its
        stewards still up (running, or silent), and the blocks its rows reported where no steward was heard. Never
        `quiet`: silence, or the stewards alone, never close a campaign."""
        cid = str(rec["id"])
        if not app.stewards:   # (`why_no_end` says so first; a server with them off reads none)
            return Listing(False, said="this server has stewards off: its stewards' mailbox is not read")
        try:
            ok = await stewards.read(app, "campaign", cid, budget_s=stewards.READ_S) is True
            heard = ledger_session.ledger_of(app).stewards_of("campaign", cid)
        except Exception as exc:  # noqa: BLE001 - not read: never `down`
            return Listing(False, said=f"{type(exc).__name__}: {exc}")
        up = [str(s["native"]) for s in heard if s["state"] == "up" and s.get("native")]
        known = {str(s["native"]) for s in heard if s.get("native")}
        unheard = [str(j) for j in json.loads(rec.get("blocks_seen") or "[]") if str(j) not in known]
        jobs_ = list(dict.fromkeys([*up, *unheard]))
        return Listing(ok, jobs=jobs_, unproven="the manager's log could not be read",   # it has none here
                       said="" if ok else "its stewards' mailbox could not be read")

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        return _left_facility(app, rec)

    def over_by_clock(self, app: AppCtx, rec: Record) -> bool:
        """A facility endpoint's drained campaign holds its reservation until its deadline (the user's choice,
        2026-12-02): nothing can read its blocks there, so it closes then, by the clock — one aborted through its
        stewards too (its listing never settles it: §13 Q4)."""
        return rec["state"] == "paused" or (rec["state"] == "aborting" and _steward_placed(app, rec))

    # ---- how it is said ----

    def ended_words(self, ended: Ended) -> str:
        return ended.said

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        ends = f" {_facility_ends(app, rec)}" if rec["state"] == "paused" else ""
        still = f" Still listed by the scheduler: {' '.join(listed)}." if listed else ""
        return ends + still + self._row_check_words(app, rec)

    def cancel_answer(self, app: AppCtx, rec: Record, mode: str, holding: int, dropped: int,
                      ended: Ended | None) -> CancelResult | None:
        """`draining` for good, whatever the stewards say (§13 Q4)."""
        if ended is None and mode == "abort" and rec["state"] in ("open", "paused"):
            # a facility endpoint's pool can never be aborted, whatever the session connects next: it stays on the
            # endpoint it started on (review round 1: following the pointer left it billing, still drain-only). A
            # campaign opened on your own endpoint can be: the pointer is for that one — and only while that same
            # facility's endpoint is bound, since the pointer names the bound facility (review round 2: a polaris
            # campaign was pointed at anvil's route)
            here = facility_caps(app).facility_endpoint and rec.get("facility") == facility_key(app)
            return pool_terms.abort_refused(str(rec["id"]), more=(
                " It stays drain-only wherever this session connects next: a campaign stays on the endpoint it started "
                "on. A campaign opened on your own endpoint can be aborted."
                + (" " + personal_route_pointer(app) if here else "")))
        if ended is None or mode == "drain":
            return _drained_facility(app, rec, holding, mode)
        out = _aborted_facility(app, rec, holding, dropped, ended)
        out._went = ended.went
        return out

    def stop_answer(self, app: AppCtx, st: EndpointStatus, recs: Sequence[Record],
                    choice: str | None) -> EndpointStatus:
        """Drained with no question, since nothing there can be ended, and named as they are now, each with the blocks
        its rows reported (until when each bills, at the latest, and the user's own qdel/scancel): `draining`, never
        `down`."""
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        cannot = ("An abort cannot be done on a facility endpoint (hpc-bridge has no channel to its scheduler): "
                  if choice == "cancel" else "")
        blocks = "".join(_blocks_words(_left_facility(app, c)) for c in recs)
        st.notice = (f"{cannot}Drained — nothing more is admitted: {pool_terms.named(recs)}. Each holds its "
                     f"reservation until its deadline, and its blocks end by themselves (drain-only on a facility "
                     f"endpoint).{blocks} The session's own block: {st.notice or 'nothing to say.'}")
        return st
