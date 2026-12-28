"""The `runs` level (billed, small): stage 2 of the live runner (vault `Planned/Live facility testing.md`, L34-L44).

Per route, after its `connects` level passed in the same sweep, through hpc-bridge's own functions (no model):

1. **The budget, before anything bills.** The route is bound (connect_facility), then ensure_endpoint_up is asked for
   the block WITHOUT a spend confirmation: hpc-bridge answers `needs_confirmation` with the block's terms (its queue,
   account, size, walltime, `max_node_hours`, `max_charge` and unit) and provisions nothing. Refused (skipped) when
   the terms are not the block the maintainer approved, when the worst case in the cap's unit is not known, over the
   route's cap, or over what is left of its facility's month — the month the block starts in, read at its reservation
   (MONTHLY_CAP a facility a month, per unit, from the local ledger `<root>/spend.json`, which the facilities'
   workers share: the check and the booking happen under one hold of its lock, `check_and_book`) — or when the block
   holds a GPU the facility is not opted in to.
2. **One small block.** Only then is the budget check recorded for this app (`approve`) and the block's worst case
   reserved in the ledger; ensure_endpoint_up(confirm_spend=True) is polled until the block is up, within its queue
   budget (still queued past it: stopped, `runs: queued too long`, skipped — failed when that stop is not confirmed);
   `hostname; nproc` runs on it (run_shell, the compute shape); stop_endpoint releases it — on a personal route a
   cancel by its job id (hpc-bridge's own release), on a facility route a drain (no cancel exists there: the job id
   and the user's own cancel command are named).
   Who runs the block depends on the route. A facility route's is Globus Compute's. A personal route's is a job of
   hpc-bridge's own, whose node program takes the commands over the Academy exchange: it needs the exchange's consent
   (run.globus_state) and nodes that reach the exchange. What its node did is kept (`NodeRecord`, `Outcome.node`,
   local): whether it reached the exchange and by which path (a probe on the block, after the command: `probe`), how
   long after its job's start its first answer came, and whether the stop ended the job. Its job running and its
   program not on the exchange: stopped as soon as hpc-bridge says so, `runs: its nodes do not reach the exchange`,
   failed.
3. **Reconcile, once the job has left the queue.** The scheduler's own accounting for that job id (Slurm `sacct -j`,
   PBS `qstat -x -f`) is read over a login shape — the personal route's own, or, for a facility route (which has none),
   the same facility's personal route afterwards (`reconcile_later`). An SU or GPU-hours bill on Slurm is its billing
   over the registry's billing units per unit of the allocation where the terms quoted the block by it
   (`Billed.per_unit`, taken from the terms: Delta's and DeltaAI's 1000, Expanse's 3600), else read by main's rules
   (one billing unit an SU; GPU-hours over one GPU's own weight); for SU the partition's live CPU weight is read beside
   it as local evidence (`cpu_weight`). One test decides (`covered`, the maintainer's
   decision of 2026-12-12): the bill must be at most the worst case the terms gave before the block started, with only
   the scheduler's rounding allowed (ROUNDING_S of the block) — the product's promise; above it a FAILED result,
   `runs: spend understated (worst W < bill B unit)`. Not read: `reconciled: "unknown"`, with a reason; an error
   reading it: FAILED, `runs: bill not read (<class>)`. hpc-bridge's session meter (its figure on the stop's answer —
   which counts a facility block to the latest end the stop named — at the terms' own rate) is published beside the
   bill as evidence (`meter`, `gap`), never deciding anything. The spend published is the bill, else the worst case.
4. **Teardown** as connects does — always, in a `finally`: a full teardown on a personal route, a detach on a facility
   route.
5. A facility route's pass carries its registry entry's verification block (the facility's metadata before and after
   the block, unchanged, and what its worker reported), which the runner writes into the checkout's seed to commit.

Rails: every billed call (a spend confirmation, a compute-shape command) is a method of `Billed` that first checks the
budget passed for that app (`_require_approval`) — tests/test_live_runner.py holds that in the source and at run time;
every call into hpc-bridge runs under a budget (`connects._within`); a Ctrl-C mid-block stops (or cancels) the block by
its job id, shielded, and says what may still bill, with its job id and cancel command; the runner never cancels by
user (`cancel_command`, by job id only); one sweep at a time on a runner's dir (run.take_lock). The public result is
allow-listed (live.public): its spend, unit, reconciled, meter and gap; no account, job id, hostname or accounting
text, which stay in the local log.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime as dt
import json
import math
import os
import re
import secrets
import shlex
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from live import connects, public
from live.connects import HpcBridge, NoAnswer, Outcome, Target, _within
from live.manifest import PARTITION, RunsConfig

MONTHLY_CAP = 20.0      # the standing budget (L5): per facility per month, in each unit
RUNS_CALL_S = 300       # one ensure_endpoint_up call: the terms, or one poll of the block
QUEUE_POLL_S = 30
SHELL_CALL_S = 300      # the command on the block, its worker's warm-up included
STOP_CALL_S = 300       # one stop_endpoint call
STOP_TRIES = 4
STOP_POLL_S = 20
RECONCILE_WAIT_S = 1200   # how long the job may take to leave the queue before its accounting is given up on
RECONCILE_POLL_S = 60
META_CALL_S = 60        # the facility endpoint's published metadata (its verification block)
NODE_POLL_S = 5         # between two polls of a personal route's block whose job runs: they time its first answer
NODE_START_S = 600      # how long its node program may take to answer once the job runs, whatever the queue took
UNSUBMITTED_LOOKS = 3   # polls that find its job not submitted before it is given up (each one tries the submit again)
COMMAND = "hostname; nproc"
ROUNDING_S = 5.0        # the bill may pass the worst case by this much of the block's walltime (the scheduler rounds)
# a terms' charge read as SU where no registry factor applies: Slurm's billing units (Anvil, Midway3: one is an SU), or
# an allocation listing's SU
SU_UNITS = ("SU", "billing units")
JOB_ID = re.compile(r"^[0-9]{1,12}(\[[0-9]{0,9}\])?(\.[A-Za-z0-9][A-Za-z0-9.-]{0,120})?$")
SACCT_FIELDS = "JobID,State,ElapsedRaw,NNodes,AllocTRES%300"
# a Slurm job still in the queue (sacct's State); REQUEUED is an earlier run of a requeued job (-D), ended
_STILL = frozenset({"PENDING", "RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "RESIZING", "STAGE_OUT",
                    "SIGNALING", "STOPPED", "REQUEUE_HOLD", "REQUEUE_FED"})
_EPS = 1e-9


# ------------------------------------------------------------------------------------------- the budget check, held

@dataclass(frozen=True)
class Approval:
    """A passed budget check: this route's block, its worst case and its cap, in one unit."""
    facility: str
    route: str
    unit: str
    worst: float
    cap: float


_APPROVED: dict[int, tuple[Any, Approval]] = {}   # id(app) -> (the app, its approval): held until the route ends
# the stewards sweep's one job (live/steward_checks.py): its own budget check, held only while its yes may go out
_JOB_APPROVED: dict[int, tuple[Any, Approval]] = {}


def approve(app: Any, approval: Approval) -> None:
    _APPROVED[id(app)] = (app, approval)


def approve_job(app: Any, approval: Approval) -> None:
    _JOB_APPROVED[id(app)] = (app, approval)


def approved(app: Any, *, job: bool = False) -> Approval | None:
    """The passed budget check for this app's block (`job`: for its stewards-sweep job), or None: no billed call may
    go out for it."""
    entry = (_JOB_APPROVED if job else _APPROVED).get(id(app))
    return entry[1] if entry is not None and entry[0] is app else None


def revoke(app: Any) -> None:
    for held in (_APPROVED, _JOB_APPROVED):
        entry = held.get(id(app))
        if entry is not None and entry[0] is app:
            del held[id(app)]


def revoke_job(app: Any) -> None:
    entry = _JOB_APPROVED.get(id(app))
    if entry is not None and entry[0] is app:
        del _JOB_APPROVED[id(app)]


class BudgetNotPassed(RuntimeError):
    """A billed call for an app whose block no budget check passed: refused before it reaches hpc-bridge."""


def _require_approval(app: Any, *, job: bool = False) -> None:
    if approved(app, job=job) is None:
        raise BudgetNotPassed("a billed call with no budget check passed for this " + ("job" if job else "block")
                              + ": refused")


class Billed(HpcBridge):
    """hpc-bridge's functions the runs level adds, looked up when called (a test patches them on hpc_bridge.server):
    the block's terms (no spend confirmation: nothing provisioned), the block and the command on it — each only behind
    a passed budget check — the stop, and what hpc-bridge says the block cost."""

    async def terms(self, app: Any, **kw: Any) -> Any:
        """ensure_endpoint_up without a spend confirmation: `needs_confirmation` with the block's terms."""
        from hpc_bridge import bring_up

        return await bring_up._ensure_endpoint_up(app, shape="compute", confirm_spend=False, **kw)

    async def start_block(self, app: Any, **kw: Any) -> Any:
        _require_approval(app)
        from hpc_bridge import bring_up

        return await bring_up._ensure_endpoint_up(app, shape="compute", confirm_spend=True, **kw)

    async def run_compute(self, app: Any, command: str) -> Any:
        _require_approval(app)
        from hpc_bridge import commands

        return await commands._run_shell(app, command, shape="compute")

    async def stop(self, app: Any) -> Any:
        from hpc_bridge import stopping

        return await stopping._stop_endpoint(app)

    async def job_terms(self, app: Any, **kw: Any) -> Any:
        """The stewards sweep's job (live/steward_checks.py): submit_job without a spend confirmation — the spend
        question with its terms (the runner's app has no envelope of its own open before it: nothing is submitted)."""
        from hpc_bridge import core

        return await core._submit_job(app, confirm_spend=False, **kw)

    async def submit_job_yes(self, app: Any, **kw: Any) -> Any:
        _require_approval(app, job=True)
        from hpc_bridge import core

        return await core._submit_job(app, confirm_spend=True, **kw)

    def session_spend(self, app: Any, st: Any) -> tuple[float | None, str | None]:
        """The session's spend as hpc-bridge states it on an answer (`with_session_spend`: THE place it is set), and
        its unit (node-hours: the runner sets no charge factor)."""
        from hpc_bridge.spend_view import with_session_spend

        st = with_session_spend(app, st)
        return st.session_spend, st.session_spend_unit

    def left_end_named(self, app: Any, job: str | None) -> bool:
        """Whether a facility stop named the latest its block `job` may still bill until (`LeftBlock.until`: its idle
        release, or its walltime) — the end the session's spend counts that block to (warmth._leave_block banks it).
        False when it named none: the session's spend then counts that block only up to the stop."""
        from hpc_bridge.meter import base_id

        for b in reversed(getattr(app, "left_blocks", None) or []):
            if job and b.job and base_id(b.job) == base_id(job):
                return b.until is not None
        return False

    def per_unit(self, app: Any, terms: Any, unit: str) -> float | None:
        """The registry's billing units in one unit of the facility's allocation (catalog `Defaults.allocation_units`:
        Delta's and DeltaAI's 1000, Expanse's 3600), where the runner reads the block by it — taken from the TERMS:
        - they quote a cost: exactly where they converted it (their `charge_unit` is a registry unit's name, which
          hpc-bridge never puts on a raw figure), so the bill is read by the factor the worst case was;
        - they quote none (Expanse: no weights curated): where the registry names the cap's own `unit` for the
          partition they name.
        Else None: no factor, and main's rules (one billing unit is one unit — Anvil's SU, whatever a partition
        weighs: its `highmem`, CPU=4.0, charges a core-hour 4 SU — and a GPU-hours bill over one GPU's own weight).
        Never from a partition the terms did not price: a template that drops the partition has the terms name none."""
        from hpc_bridge import resources

        units = getattr(app.facility, "allocation_units", None)
        if units is None:
            return None
        if getattr(terms, "max_charge", None) is not None:
            converted = terms.charge_unit is not None and terms.charge_unit in (units.gpu, units.cpu)
            return float(units.billing_per_unit) if converted else None
        queue = getattr(terms, "queue", None)
        shape = resources.shape_of(getattr(app.facility, "partitions", None), queue)
        return float(units.billing_per_unit) if queue and units.unit_for(shape) == unit else None

    def gpu_weight(self, app: Any, queue: str | None) -> float | None:
        """The billing weight of one GPU on the block's partition (its Slurm TRESBillingWeights), where known: main's
        GPU-hours rule where no registry factor applies (`per_unit` None)."""
        from hpc_bridge import resources

        shape = resources.shape_of(getattr(app.facility, "partitions", None), queue)
        w = (shape.billing or {}).get("gpu") if shape is not None else None
        return float(w) if w else None

    def shape(self, app: Any, queue: str | None) -> Any:
        """The registry's row of the block's partition, where it has one: the least a job is charged there."""
        from hpc_bridge import resources

        return resources.shape_of(getattr(app.facility, "partitions", None), queue)

    def node_block(self, app: Any) -> NodeSeen | None:
        """A look at a personal route's block, as hpc-bridge knows it now (it asks nothing of the node or the
        scheduler); None for a block that Globus Compute runs."""
        rt = getattr(app, "shapes", {}).get("compute")
        driver = getattr(getattr(rt, "block", None), "driver", None)
        if driver is None:
            return None
        from hpc_bridge.ledger_session import ledger_of

        row = ledger_of(app).job(driver.row) or {}
        cold, up = driver.cold(), driver.up()
        answer = driver.answer() if up else None
        return NodeSeen(up=up, running=up or cold.state == "running", stuck=not up and cold.stuck,
                        submitted=driver.native is not None, words="" if up else cold.words, host=driver.host,
                        job_began=row.get("run_started_at"), program_began=driver.began,
                        answered=None if answer is None else _wall() - (time.monotonic() - answer.answered_at))

    def exchange_url(self, app: Any) -> str:
        from hpc_bridge import exchange

        return str(getattr(exchange.exchange_of(app), "url", None) or exchange.DEFAULT_URL)

    def node_proxy(self, app: Any) -> str | None:
        """The registry's proxy for the facility's nodes, for the egress probe."""
        fac = getattr(app, "facility", None)
        return getattr(getattr(fac, "profile", None), "node_proxy", None) or getattr(fac, "node_proxy", None)

    def compute_canary(self, app: Any) -> Any:
        rt = getattr(app, "shapes", {}).get("compute")
        return getattr(rt, "last_canary", None)

    def meter_from(self, app: Any) -> str | None:
        """Where hpc-bridge's meter counts the compute block from (read before a stop drops the shape): its job's start
        as the scheduler reports it, or its worker's first answer — the start-up before it is then in the bill and not
        in the meter. None when no block was confirmed."""
        block = getattr(getattr(app, "shapes", {}).get("compute"), "block", None)
        if getattr(block, "since", None) is None:
            return None
        return "the job's start" if getattr(block, "scheduler_start", None) is not None else "the worker's first answer"

    async def fingerprint(self, uuid: str) -> dict[str, Any]:
        """What the facility's multi-user endpoint publishes about itself."""
        from globus_compute_sdk import Client

        from hpc_bridge.catalog.entry import facility_fingerprint

        md = await asyncio.to_thread(lambda: Client().get_endpoint_metadata(uuid))
        return dict(facility_fingerprint(md))


# ------------------------------------------------------------------------------------------- the block and its price

@dataclass(frozen=True)
class Ask:
    """One route's block as the maintainer approved it: the one account it may charge (L6), its runs block, and what
    ensure_endpoint_up is sent — the partition (the config's, else the registry route's default), the size as
    configured, the walltime only where it is not the route's own default (a facility template may fix it)."""
    account: str
    cfg: RunsConfig
    partition: str | None
    send_walltime: bool
    gpu_ok: bool
    later: bool = False            # a facility route whose accounting is read afterwards, over its personal route
    registry: str | None = None    # a facility route: the entry whose verification block its pass writes
    mep_uuid: str | None = None    # ... and its endpoint, whose metadata is that block

    def kwargs(self) -> dict[str, Any]:
        kw = {"account": self.account, "partition": self.partition, "cores": self.cfg.cores, "gpus": self.cfg.gpus,
              "nodes": self.cfg.nodes, "whole_node": self.cfg.whole_node,
              "walltime": self.cfg.walltime if self.send_walltime else None}
        return {k: v for k, v in kw.items() if v is not None}


@dataclass(frozen=True)
class Price:
    """A block's worst case in the cap's unit, from hpc-bridge's terms, and so its rate: what a node-hour (or a second)
    of it costs in that unit by hpc-bridge's own pricing; and what its bill is read by (`bill_of`): the registry's
    billing units in one unit of the cap's (`per_unit`, `Billed.per_unit`), else main's rules, with one GPU's weight
    (`gpu_weight`), and never under the least its partition charges a job (`shape`)."""
    unit: str
    worst: float
    node_hours: float      # the terms' max_node_hours (nodes × (walltime + the 3 min charge allowance))
    nodes: int
    per_unit: float | None = None
    gpu_weight: float | None = None
    shape: Any = None      # hpc_bridge.models.PartitionShape

    @property
    def rate_s(self) -> float:
        """The block's cost a second it runs, in `unit`."""
        return self.worst / (self.node_hours / self.nodes * 3600)

    def from_node_hours(self, node_hours: float) -> float:
        return node_hours * self.worst / self.node_hours


def _exact_hours(terms: Any, nh: float) -> float:
    """The terms' node-hours, or, for a block at its queue's minimum charge, the hours they were rounded up from: 3
    cores at Expanse's 1 SU are 0.3333 h, which the terms say as 0.34, and 3 × 0.34 is over a cap of 1 SU."""
    from hpc_bridge import resources

    least, secs = getattr(terms, "min_charge_h", None), _secs(getattr(terms, "walltime", None))
    if not least or secs is None:
        return nh
    exact = float(terms.nodes) * resources.billed_hours(secs, least)
    return exact if 0 <= nh - exact <= 0.01 else nh


def price_of(terms: Any, unit: str, per_unit: float | None = None, gpu_weight: float | None = None,
             shape: Any = None) -> Price | None:
    """The block's worst case in `unit` from hpc-bridge's terms, or None when they cannot say it (never a guess):
    - node-hours: `max_node_hours`;
    - where the terms converted the cost to the registry's allocation unit (`per_unit` set, a charge quoted:
      `Billed.per_unit`): their figure, where it is in `unit` — on SU with the cores × hours below, the larger — and
      None where it is in another of the allocation's units (Delta's GPU-hours against an SU cap): never re-read, and
      never a cores × hours fallback, which does not bound a block whose GPUs bill;
    - else main's rules: SU, `max_charge` where it is in SU or Slurm's billing units, and the cores it holds × its
      hours where no memory can raise them (no memory sent, or the partition's share known) — the larger; GPU-hours,
      the GPUs it holds × its hours, and `max_charge` over one GPU's billing weight where that is known — the larger.
    None for a GPU-hours cap on a block that holds no GPU, and where the node-hours are not known (a size the facility
    decides). `per_unit`, `gpu_weight` and `shape` ride along on the Price, for the bill (`bill_of`)."""
    nh, nodes = getattr(terms, "max_node_hours", None), getattr(terms, "nodes", None)
    if not nh or nh <= 0 or not nodes:
        return None
    converted = per_unit is not None and terms.max_charge is not None
    if converted and unit != "node-hours" and terms.charge_unit != unit:
        return None
    charge = terms.max_charge if terms.max_charge is not None and (
        converted or terms.charge_unit in SU_UNITS) else None
    candidates: list[float] = []
    hours = _exact_hours(terms, float(nh)) if unit == "SU" else float(nh)
    if unit == "node-hours":
        candidates = [float(nh)]
    elif unit == "SU":
        if charge is not None:
            candidates.append(float(charge))
        if terms.cores_per_node and (terms.memory_gb is None or terms.memory_default or terms.memory_share_known):
            candidates.append(float(terms.cores_per_node) * hours)
    elif unit == "GPU-hours":
        if not terms.gpus_per_node:   # no GPU held (or not known): a GPU-hours cap cannot price it (never 0)
            return None
        if converted and charge is not None:   # the terms' own GPU-hours, the bill read by the same factor
            candidates.append(float(charge))
        else:
            candidates.append(float(terms.gpus_per_node) * nh)
            if gpu_weight and charge is not None:
                candidates.append(float(charge) / gpu_weight)
    if not candidates:
        return None
    return Price(unit, max(candidates), hours, int(nodes), per_unit, gpu_weight, shape)


def refusal(terms: Any, cfg: RunsConfig, price: Price | None, *, spent: float, gpu_ok: bool) -> str | None:
    """Why the block may not start (a public kind), or None: a GPU the facility is not opted in to (L5), a worst case
    not known, over the route's cap, or over what is left of the facility's month (`spent` this month, same unit)."""
    if (getattr(terms, "gpus_per_node", None) or 0) > 0 and not gpu_ok:
        return public.NO_GPU
    if price is None:
        return public.COST_UNKNOWN
    if price.worst > cfg.cap.amount + _EPS:
        return public.OVER_BUDGET
    if spent + price.worst > MONTHLY_CAP + _EPS:
        return public.OVER_MONTH
    return None


def _secs(hms: Any) -> int | None:
    m = re.fullmatch(r"(\d+):(\d{2}):(\d{2})", hms) if isinstance(hms, str) else None
    return int(m[1]) * 3600 + int(m[2]) * 60 + int(m[3]) if m else None


def terms_differ(terms: Any, ask: Ask) -> list[str]:
    """What of hpc-bridge's terms is not the block the maintainer approved (empty: it is): the account (the one it
    may charge), the partition, the walltime, and the size as configured."""
    if terms is None:
        return ["no terms"]
    cfg, diff = ask.cfg, []
    if terms.account != ask.account:
        diff.append("account")
    if ask.partition and terms.queue != ask.partition:
        diff.append("partition")
    # a walltime not sent and not in the terms is the facility template's own: its cost is then not known (price_of)
    if (terms.walltime is not None or ask.send_walltime) and _secs(terms.walltime) != _secs(cfg.walltime):
        diff.append("walltime")
    if cfg.nodes is not None and terms.nodes != cfg.nodes:
        diff.append("nodes")
    if cfg.whole_node is not None and terms.whole_node is not cfg.whole_node:
        diff.append("whole_node")
    if cfg.cores is not None and terms.whole_node is not True and (terms.cores_asked or terms.cores_per_node) != \
            cfg.cores:
        diff.append("cores")
    if cfg.gpus is not None and terms.whole_node is not True and (terms.gpus_per_node or 0) != cfg.gpus:
        diff.append("gpus")
    return diff


def size_words(cfg: RunsConfig) -> str:
    out = []
    if cfg.whole_node:
        out.append("whole node")
    if cfg.cores:
        out.append(f"{cfg.cores} core" + ("s" if cfg.cores != 1 else ""))
    if cfg.gpus:
        out.append(f"{cfg.gpus} GPU" + ("s" if cfg.gpus != 1 else ""))
    if cfg.nodes and cfg.nodes != 1:
        out.append(f"{cfg.nodes} nodes")
    return ", ".join(out) or "the route's default size"


def mask(account: str) -> str:
    """An account as the terminal shows it: its first character, the rest starred."""
    return account[:1] + "*" * max(0, len(account) - 1)


def cancel_command(scheduler: str | None, job: Any) -> str | None:
    """The command that cancels ONE job by its id (`scancel <id>`, `qdel <id>`), or None for anything that is not a
    job id this runner read from hpc-bridge (never a user, never a pattern)."""
    if not isinstance(job, str) or not JOB_ID.fullmatch(job):
        return None
    if scheduler == "slurm":
        return f"scancel {job}"
    if scheduler == "pbs":
        return f"qdel {job}"
    return None


# ------------------------------------------------------------------------------------------- the month's ledger

class LedgerError(RuntimeError):
    pass


def _amount(v: Any) -> bool:
    """A ledger amount: a finite number, at least 0 (a NaN or a negative one would switch the month's check off)."""
    return isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v) and v >= 0


def month_total(entries: list[dict[str, Any]], facility: str, month: str, unit: str) -> float:
    """What a facility's month holds in one unit: each block at its spend, else its worst case — never under."""
    return sum(float(e["spend"] if e.get("spend") is not None else e["worst"]) for e in entries
               if (e["facility"], e["month"], e["unit"]) == (facility, month, unit))


def add_entry(entries: list[dict[str, Any]], *, facility: str, route: str, sweep: str, month: str, unit: str,
              worst: float) -> str:
    """A block about to start, counted at its worst case; its entry's id (its sweep, facility and route, and a random
    tag: unique even should two sweeps share a second), by which it is settled."""
    entry = f"{sweep}/{facility}/{route}/{secrets.token_hex(4)}"
    entries.append({"id": entry, "month": month, "facility": facility, "route": route, "sweep": sweep, "unit": unit,
                    "worst": round(worst, 6), "spend": None})
    return entry


class Ledger:
    """`<root>/spend.json` (local, 0600, never on the branch): every block the runs level started, by facility, month
    and unit — its worst case, reserved before the block starts, until its spend is known (the scheduler's figure).
    A month's total counts each block at its spend, else its worst case: never under.

    The facilities' workers share it (live/workers.py), so it is never trusted from memory: every read, every check
    and booking (`check_and_book`) and every settle re-reads the file under an exclusive lock on its sidecar
    `spend.json.lock` (fcntl.flock) and writes it back before the lock goes. Two workers booking at once can neither
    drop the other's entry nor both fit under a month's cap that holds room for one."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.lock_path = path.with_name(f"{path.name}.lock")

    @classmethod
    def load(cls, path: Path) -> Ledger:
        """The ledger at `path`, checked readable now: LedgerError when it is not (the sweep stops before anything
        remote). No lock is needed for that check (the file is only ever replaced whole), so a dry run makes none."""
        ledger = cls(path)
        ledger._read()
        return ledger

    @contextlib.contextmanager
    def locked(self) -> Iterator[list[dict[str, Any]]]:
        """The entries as they are on disk, read under the exclusive lock, which is held until the block ends; written
        back on the way out when the block changed them (left as they were when it raised)."""
        import fcntl

        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)   # waited for: another worker's hold is one read and one write
            data = self._read()
            before = json.dumps(data, sort_keys=True)
            yield data["entries"]
            if json.dumps(data, sort_keys=True) != before:
                self._write(data)
        finally:
            os.close(fd)   # the lock goes with it

    def entries(self) -> list[dict[str, Any]]:
        """The entries as they are on disk now."""
        with self.locked() as entries:
            return [dict(e) for e in entries]

    def month_total(self, facility: str, month: str, unit: str) -> float:
        with self.locked() as entries:
            return month_total(entries, facility, month, unit)

    def reserve(self, *, facility: str, route: str, sweep: str, month: str, unit: str, worst: float) -> str:
        """A block booked at its worst case, whatever the month holds (`check_and_book` checks first); its id."""
        with self.locked() as entries:
            return add_entry(entries, facility=facility, route=route, sweep=sweep, month=month, unit=unit,
                             worst=worst)

    def settle(self, entry: str, spend: float | None) -> None:
        """The block's spend once known (None: not known — it stays at its worst case)."""
        if spend is None:
            return
        with self.locked() as entries:
            for e in entries:
                if e.get("id") == entry:
                    e["spend"] = round(spend, 6)

    def _read(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"schema": 1, "entries": []}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            ok = isinstance(data, dict) and isinstance(data.get("entries"), list) and all(
                isinstance(e, dict) and isinstance(e.get("month"), str) and isinstance(e.get("facility"), str)
                and isinstance(e.get("unit"), str) and _amount(e.get("worst"))
                and (e.get("spend") is None or _amount(e.get("spend")))
                and (e.get("id") is None or isinstance(e.get("id"), str)) for e in data["entries"])
        except (OSError, ValueError) as exc:
            raise LedgerError(f"the spend ledger {self.path} cannot be read ({type(exc).__name__}): fix or remove it "
                              "— the runs level counts every block in it against its facility's month. Nothing was "
                              "run.") from None
        if not ok:
            raise LedgerError(f"the spend ledger {self.path} is not one the runner wrote: fix or remove it. Nothing "
                              "was run.")
        return data

    def _write(self, data: dict[str, Any]) -> None:
        tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        tmp.chmod(0o600)
        os.replace(tmp, self.path)


def check_and_book(ledger: Ledger, terms: Any, cfg: RunsConfig, price: Price | None, *, gpu_ok: bool, facility: str,
                   route: str, sweep: str, month: str) -> tuple[str | None, str, float]:
    """The budget check and the booking under ONE hold of the ledger's lock: the facility's month read from disk, then
    the block refused (`refusal`: a public kind) or booked at its worst case in that month. Returns (the refusal or
    None, the booked entry's id or "", what the month held before it)."""
    with ledger.locked() as entries:
        spent = month_total(entries, facility, month, cfg.cap.unit)
        kind = refusal(terms, cfg, price, spent=spent, gpu_ok=gpu_ok)
        if kind is not None or price is None:
            return kind or public.COST_UNKNOWN, "", spent
        return None, add_entry(entries, facility=facility, route=route, sweep=sweep, month=month, unit=price.unit,
                               worst=price.worst), spent


# ------------------------------------------------------------------------------------------- the scheduler's record

@dataclass(frozen=True)
class Run:
    """One run of the job as the scheduler records it (a requeued job has several)."""
    elapsed_s: float
    nodes: float | None
    billing: float | None    # Slurm's billing TRES: its charge an hour
    cpus: float | None
    gpus: float | None
    started: bool = False    # it ran, if for under a second (`elapsed_s` 0): a minimum charge is due


@dataclass(frozen=True)
class Acct:
    read: bool               # the accounting answered
    left: bool               # the job has left the queue: its record is final
    runs: tuple[Run, ...] = ()
    weight_said: str = ""    # the partition's CPU billing weight as read (`cpu_weight`): evidence, never a divisor


def _job(job: Any) -> str:
    if not isinstance(job, str) or not JOB_ID.fullmatch(job):
        raise ValueError(f"not a job id: {job!r}")
    return job


def accounting_cmd(scheduler: str | None, job: Any) -> str:
    """The login-shape command that reads the scheduler's own record of ONE job, by its id: Slurm `sacct -j` (every
    run of it, allocations only: elapsed, nodes, AllocTRES with its billing), PBS `qstat -x -f -F json` (its used
    walltime and node count), each with its exit code."""
    from hpc_bridge import meter

    j = shlex.quote(_job(job))
    if scheduler == "slurm":
        return f'env TZ=UTC0 sacct -X -D -n -P -j {j} -o {SACCT_FIELDS} 2>&1; echo "HPCB_SACCT_RC=$?"'
    if scheduler == "pbs":
        return (f'echo {meter.QSTAT_MARK}; env TZ=UTC0 qstat -x -f -F json {j} 2>/dev/null; echo "HPCB_QSTAT_RC=$?"; '
                f"echo {meter.END_MARK}")
    raise ValueError(f"no accounting read for scheduler {scheduler!r}")


def _num(text: str) -> float | None:
    try:
        return float(text)
    except ValueError:
        return None


def parse_accounting(scheduler: str | None, job: str, stdout: str) -> Acct:
    """The job's record from `accounting_cmd`'s output: its runs (that job's rows only), and whether it has left the
    queue. PBS through hpc-bridge's own reader (meter.parse_pbs: a run is never less than PBS counted)."""
    from hpc_bridge import meter

    base = meter.base_id(job)
    if scheduler == "pbs":
        view = meter.parse_pbs(stdout)
        if not view.ok:
            return Acct(False, False)
        rows = view.rows.get(base) or []
        return Acct(True, bool(rows) and base not in view.live,
                    tuple(Run(r.elapsed_s, r.nodes, None, r.cpus, None, meter.started(r)) for r in rows))
    m = re.search(r"HPCB_SACCT_RC=(\d+)", stdout)
    if m is None or m.group(1) != "0":
        return Acct(False, False)
    runs: list[Run] = []
    states: list[str] = []
    for line in stdout.splitlines():
        cols = line.split("|")
        if len(cols) < 5 or not cols[0][:1].isdigit() or meter.base_id(cols[0]) != base:
            continue
        tres, state, elapsed = cols[4], (cols[1].split() or ["UNKNOWN"])[0], _num(cols[2] or "0")
        if elapsed is None:   # how long it ran is not said, so neither is whether it ran
            return Acct(False, False)
        runs.append(Run(elapsed, _num(cols[3]) or meter.tres(tres, "node"), meter.tres(tres, "billing"),
                        meter.tres(tres, "cpu"), meter.tres(tres, "gres/gpu"),
                        meter.started(meter.Row(base, None, "", state, elapsed, None, None))))
        states.append(state)
    return Acct(True, bool(runs) and not any(s in _STILL for s in states), tuple(runs))


def partition_cmd(partition: str) -> str:
    """The login-shape command that reads ONE Slurm partition's settings on one line (its TRESBillingWeights among
    them), with its exit code."""
    if not PARTITION.fullmatch(partition or ""):
        raise ValueError(f"not a partition name: {partition!r}")
    return f'scontrol show partition {shlex.quote(partition)} -o 2>&1; echo "HPCB_SCONTROL_RC=$?"'


def parse_cpu_weight(partition: str, stdout: str) -> tuple[float | None, str]:
    """A partition's CPU billing weight from `partition_cmd`'s output, and what was read: its TRESBillingWeights' cpu
    (or CPU) weight — Expanse's `cpu=3600,mem=1800.00G,node=0`, Anvil's `CPU=1.0` (its `highmem`: `CPU=4.0`). None
    when the partition sets none (Midway3: Slurm then bills its CPUs), it is not a finite number above 0, or it cannot
    be read. Local evidence beside an SU bill, never its divisor (the registry's factor is: `Billed.per_unit`)."""
    from hpc_bridge import resources

    m = re.search(r"HPCB_SCONTROL_RC=(\d+)", stdout)
    if m is None or m.group(1) != "0":
        return None, f"partition {partition}'s billing weights not read (rc {m.group(1) if m else 'none'})"
    spec = re.search(r"(?:^|\s)TRESBillingWeights=(\S*)", stdout)
    if spec is None:
        return None, f"partition {partition} sets no billing weights (Slurm bills its CPUs)"
    weight = (resources.billing_weights(spec.group(1)) or {}).get("cpu")
    if weight is None or not math.isfinite(weight) or weight <= 0:
        return None, f"partition {partition} sets no usable CPU billing weight (TRESBillingWeights={spec.group(1)})"
    return weight, f"partition {partition}'s CPU billing weight {weight:g} (TRESBillingWeights={spec.group(1)})"


def bill_of(acct: Acct, price: Price) -> float | None:
    """What the scheduler's record says a block or a job of this price cost."""
    return charge(acct, price.unit, price.per_unit, price.gpu_weight, price.shape)


def charge(acct: Acct, unit: str, per_unit: float | None = None, gpu_weight: float | None = None,
           shape: Any = None) -> float | None:
    """What the scheduler's record says the job cost, in `unit`, over all its runs, or None when it does not say. A run
    that never started cost nothing (Slurm gives a job cancelled in its queue no billing at all); one that did:
    - node-hours: its nodes × elapsed;
    - read by the registry's factor (`per_unit`, `Billed.per_unit`: the one the terms quoted the block by), SU and
      GPU-hours alike: its billing (Slurm's billing TRES) × elapsed over it; with no billing in the record, not known
      — its CPUs or GPUs are another unit than the allocation's (an A40 hour is half of Delta's GPU-hours);
    - else main's rules: SU, its billing (else its CPUs) × elapsed; GPU-hours, its GPUs × elapsed, or its billing over
      one GPU's weight (`gpu_weight`) where larger.
    The scheduler knows nothing of a site's minimum charge, so a run that started counts for at least as long
    as it takes to reach the least its partition (`shape`) charges, as the registry has it: Expanse's 1 SU
    (resources.min_hours)."""
    from hpc_bridge import resources

    if not acct.runs or unit not in ("node-hours", "SU", "GPU-hours"):
        return None
    total = 0.0
    for r in acct.runs:
        if not (r.elapsed_s > 0 or r.started):
            continue
        h = max(r.elapsed_s / 3600, resources.min_hours(shape, r.billing) or 0.0)
        rate: float | None
        if unit == "node-hours":
            rate = r.nodes
        elif per_unit is not None:
            rate = r.billing / per_unit if r.billing is not None else None
        elif unit == "SU":
            rate = r.billing if r.billing is not None else r.cpus
        else:
            c = ([r.gpus] if r.gpus is not None else []) + (
                [r.billing / gpu_weight] if r.billing is not None and gpu_weight else [])
            rate = max(c) if c else None
        if rate is None:
            return None
        total += rate * h
    return total


def covered(worst: float, bill: float, rate_s: float) -> bool:
    """Whether the scheduler's bill stayed within the worst case hpc-bridge's terms gave for the block before it
    started — the one test a runs level passes or fails on (the product's promise: the terms never understate the
    bill) — allowing only the scheduler's rounding, ROUNDING_S of the block (`rate_s`: its cost a second)."""
    return bill <= worst + ROUNDING_S * rate_s + _EPS


# ------------------------------------------------------------------------------------------- one route's runs level

def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


@dataclass
class Ctx:
    """What every route of a sweep shares at the runs level: the month's ledger, the sweep's id, and the clock each
    reservation reads its month from (the month a block starts in, which a sweep across midnight UTC may change)."""
    ledger: Ledger
    sweep: str
    now: Callable[[], dt.datetime] = _utcnow

    def month(self) -> str:
        return self.now().astimezone(dt.UTC).strftime("%Y-%m")


@dataclass
class Block:
    """One billed block (local only): its job, its price, hpc-bridge's session meter for it (in the price's unit), its
    ledger entry, whether its command ran (its cost then decides the result), what its release and teardown said, an
    error that kept its bill from being read, its partition (whose CPU billing weight an SU bill is read in), and where
    the meter counted the block from (`Billed.meter_from`)."""
    facility: str
    route: str
    scheduler: str | None
    job: str | None
    price: Price
    hpcb: float | None = None
    entry: str = ""
    ran: bool = False
    tail: list[str] = field(default_factory=list)
    bill_error: BaseException | None = None
    partition: str | None = None
    meter_from: str | None = None
    witness: Any = None    # a stewards sweep's (live.steward_checks.Witness): a facility route's End read later


def _wall() -> float:
    return time.time()


@dataclass(frozen=True)
class NodeSeen:
    """One look at a personal route's block, a job of hpc-bridge's own (`Billed.node_block`; local only)."""
    up: bool                             # its node answers over the exchange
    running: bool                        # its job runs (and bills)
    stuck: bool                          # it does not come up without help: `words` say why
    submitted: bool                      # the scheduler gave its job an id
    words: str = ""                      # hpc-bridge's own, on a block that is not up
    host: str | None = None
    job_began: float | None = None       # by the scheduler, where hpc-bridge read it
    program_began: float | None = None   # its node program's start, by the node's own clock
    answered: float | None = None        # its node's last answer, by our clock


# how a node reaches the exchange, in the words of its note
_PATHS = {"direct": "directly", "node_proxy": "through the registry's node_proxy",
          "environment": "through the proxy that its job's environment sets", None: "by a path that was not read"}


@dataclass
class NodeRecord:
    """What a personal route's block showed of its node over the run (the module doc, 2): the last look, the first
    answer, the probe of the exchange's address, and when its stop was asked. Evidence: a look or a probe that fails
    is kept in `raw` and never fails the route. Empty (`seen` None) for a block that Globus Compute runs."""
    raw: dict[str, Any]
    seen: NodeSeen | None = None
    began: float | None = None
    program_began: float | None = None
    answered: float | None = None     # the first
    stop_asked: float | None = None
    egress: dict[str, Any] = field(default_factory=dict)

    def look(self, api: Any, app: Any) -> NodeSeen | None:
        try:
            seen: NodeSeen | None = api.node_block(app)
        except Exception as exc:  # noqa: BLE001 - evidence only: the block is then judged by its status alone
            self.raw["node_error"] = f"{type(exc).__name__}: {connects._short(exc, 300)}"
            return None
        if seen is not None:
            self.seen = seen
            self.began = seen.job_began if seen.job_began is not None else self.began
            self.program_began = seen.program_began if seen.program_began is not None else self.program_began
            self.answered = seen.answered if self.answered is None else self.answered
        return seen

    async def probe(self, api: Any, app: Any) -> None:
        """The exchange's address asked from the node, on the block already up: which path its program takes."""
        from live import steward_checks  # it imports this module

        try:
            self.egress, self.raw["egress"] = await steward_checks.ask_egress(api, app)
        except (NoAnswer, Exception) as exc:  # noqa: BLE001 - evidence only
            self.raw["egress_error"] = f"{type(exc).__name__}: {connects._short(exc, 300)}"

    def _path(self) -> str | None:
        """The path its node program takes, as counterpart.connect decides it: a proxy that the job's environment
        sets, else the registry's, else none. None when the probe was not read."""
        env = self.egress.get("env_proxy")
        if env is None:
            return None
        return "environment" if env else "node_proxy" if self.egress.get("proxy_named") else "direct"

    def _start(self, acct: Acct | None) -> tuple[float | None, str | None]:
        """Seconds from its job's start to its first answer, and by what: the scheduler's start; or, where hpc-bridge
        did not read that (it stops asking once the node answers), at most what the accounting leaves: the job ran
        `elapsed_s`, and ended no earlier than its stop was asked."""
        if self.answered is None:
            return None, None
        if self.began is not None:
            return round(max(0.0, self.answered - self.began), 1), "the scheduler's start"
        if acct is not None and acct.runs and self.stop_asked is not None:
            left = acct.runs[-1].elapsed_s - (self.stop_asked - self.answered)
            return round(max(0.0, left), 1), "at most, by the accounting"
        return None, None

    def result(self, *, stopped: bool, acct: Acct | None, why: str) -> dict[str, Any] | None:
        """`Outcome.node` (local only). `stopped`: hpc-bridge's stop saw the job leave the queue; `confirmed`: the
        scheduler's accounting, read after it, has the job's end."""
        seen = self.seen
        if seen is None:
            return None
        reached = True if self.answered is not None else False if seen.stuck and seen.submitted else None
        start_s, start_from = self._start(acct)
        program_s = (round(self.program_began - self.began, 1)
                     if self.program_began is not None and self.began is not None else None)
        return {"reached": reached, "path": self._path() if reached else None,
                "direct_ok": self.egress.get("direct_ok"), "host": seen.host, "start_s": start_s,
                "start_from": start_from, "program_start_s": program_s, "ran": seen.running,
                "submitted": seen.submitted, "stopped": stopped, "confirmed": acct is not None,
                "why": "" if acct is not None else why}


def node_note(r: Mapping[str, Any]) -> str:
    """`NodeRecord.result` in one line for the terminal: no host, no job id."""
    if r["reached"]:
        said = f"its node reached the Academy exchange ({_PATHS[r['path']]})"
        if r["path"] != "direct" and r["direct_ok"] is not None:
            said += f"; directly it {'does too' if r['direct_ok'] else 'does not'}"
        said += ("; how long after its job's start is not known" if r["start_s"] is None else
                 f"; its first answer came {'at most ' if r['start_from'].startswith('at most') else ''}"
                 f"{r['start_s']:g} s after its job began")
    elif r["reached"] is False:
        said = "its node did not reach the Academy exchange, while its job ran and billed"
    else:
        said = "not known whether its node reaches the Academy exchange: " + (
            "its job ran, and its node program gave no answer" if r["ran"] else
            "its job did not start" if r["submitted"] else "its job was not submitted")
    if not r["submitted"]:
        return said
    if not r["stopped"]:
        return f"{said}; its stop was not confirmed"
    return f"{said}; the stop ended the job, and " + (
        "the scheduler's accounting has its end" if r["confirmed"] else
        f"the scheduler's accounting of it was not read ({r['why'] or 'no accounting'})")


def settle(o: Outcome, acct: Acct | None, why: str, ledger: Ledger) -> Outcome:
    """`o`'s block (`o.later`) settled with the scheduler's record `acct` (None: not read, `why`): the ledger takes the
    scheduler's figure (else the worst case stays; a ledger that cannot be saved is said, never fatal); the result
    publishes its spend (the scheduler's figure, else the worst case: never under), its unit, hpc-bridge's session
    meter and its gap to the bill (measured, never decisive); and a block whose command ran is decided by `covered` —
    reconciled when the bill stayed within the terms' worst case, understated (FAILED) above it, unknown when not read,
    and `runs: bill not read` (FAILED) when an error kept it from being read — then what its release and teardown
    said."""
    blk = o.later
    if not isinstance(blk, Block):
        return o
    o.later = None
    per = blk.price.per_unit
    sched = bill_of(acct, blk.price) if acct is not None else None
    if acct is not None and sched is None and not why:
        why = "no charge in the record"
    try:
        ledger.settle(blk.entry, sched)
    except (OSError, LedgerError) as exc:   # said; the other routes and their teardowns go on
        o.warnings.append(f"{blk.facility} ({blk.route}): the spend ledger could not be saved ({type(exc).__name__}: "
                          f"{connects._short(exc, 200)}); on disk this block stays at its worst case "
                          f"({round(blk.price.worst, 6)} {blk.price.unit}) until it is fixed.")
    unit = blk.price.unit
    o.evidence["unit"] = unit
    o.spend = public.spend_value(sched if sched is not None else blk.price.worst)
    if blk.hpcb is not None:
        o.evidence["meter"] = public.spend_value(blk.hpcb)
        if sched is not None:
            o.evidence["gap"] = public.gap_value(blk.hpcb - sched)
    # what an SU bill — or a GPU-hours bill read by the registry's factor — was read in (the billing units per unit:
    # the registry's, else one per SU) and, for SU, the partition's CPU weight as read: local, as the public evidence's
    # keys are the allow-list's
    weight = ""
    if acct is not None and (unit == "SU" or (unit == "GPU-hours" and per is not None)):
        one, by = (unit[:-1] if unit.endswith("hours") else unit), (per if per is not None else 1.0)
        weight = (f"{by:g} billing unit{'' if by == 1 else 's'} per {one}"
                  + (f"; {acct.weight_said}" if acct.weight_said else ""))
    said = (f"worst case {round(blk.price.worst, 6)}, the scheduler's bill "
            f"{sched if sched is None else round(sched, 6)}{f' ({weight})' if weight else ''}, hpc-bridge's meter "
            f"{blk.hpcb if blk.hpcb is None else round(blk.hpcb, 6)} {unit}"
            f"{f' (counted from {blk.meter_from})' if blk.meter_from and blk.hpcb is not None else ''}")
    o.raw["reconciliation"] = {"worst": blk.price.worst, "scheduler": sched, "meter": blk.hpcb, "unit": unit,
                               "meter_from": blk.meter_from,
                               "why": why, "bill_error": repr(blk.bill_error) if blk.bill_error else None,
                               "per_unit": per if unit != "node-hours" else None, "gpu_weight": blk.price.gpu_weight,
                               "weight": weight or None}
    if blk.bill_error is not None:
        o.reason = public.THEN.join([public.bill_not_read(blk.bill_error), *blk.tail])
        o.result = "failed"
        o.evidence["reconciled"] = "unknown"
        o.detail = f"{o.detail}; the bill not read ({type(blk.bill_error).__name__}); {said}".strip("; ")
        return o
    if not blk.ran:
        o.detail = f"{o.detail}; {said}".strip("; ")
        return o
    rec: bool | str
    if sched is None:
        head, rec, failed = public.runs_unknown(why or "no accounting"), "unknown", False
    elif covered(blk.price.worst, sched, blk.price.rate_s):
        head, rec, failed = public.PASS_RUNS, True, False
        said = f"{said}: within the worst case"
    else:
        head, rec, failed = public.understated(blk.price.worst, sched, unit), False, True
        said = f"{said}: ABOVE the worst case"
    o.reason = public.THEN.join([head, *blk.tail])
    o.result = "failed" if failed or blk.tail else "pass"
    o.evidence["reconciled"] = rec
    o.detail = f"{o.detail}; {said}".strip("; ")
    return o


def _scheduler(app: Any, t: Target) -> str | None:
    fac = getattr(app, "facility", None)
    return t.scheduler or getattr(fac, "scheduler", None) or getattr(getattr(fac, "profile", None), "scheduler", None)


def _dump(terms: Any) -> Any:
    dump = getattr(terms, "model_dump", None)
    return dump(exclude_none=True) if callable(dump) else (str(terms) if terms is not None else None)


def _check_terms(st: Any, ask: Ask) -> Outcome | None:
    """The terms' answer: None when it is the spend question about the block the maintainer approved; else why not."""
    if st.status != "needs_confirmation":
        return Outcome("failed", public.runs_answered(st.status), "terms", {"block": _status(st.status)},
                       connects._short(st.notice, 600))
    if getattr(st, "_nothing_set", False):   # hpc-bridge refused this call's arguments: these are other terms
        return Outcome("skipped", public.TERMS_DIFFER, "terms", {}, f"hpc-bridge refused the block's arguments: "
                       f"{connects._short(st.notice, 600)}")
    diff = terms_differ(getattr(st, "block", None), ask)
    if diff:
        return Outcome("skipped", public.TERMS_DIFFER, "terms", {}, f"hpc-bridge's terms differ from the runs block in "
                       f"live/facilities.local.yaml: {', '.join(diff)}")
    return None


def _status(s: Any) -> str:
    return s if isinstance(s, str) and s in public.STATUSES else public.OTHER


JOB_SAID = "the block is job"   # the line `note_job` says, which run.may_be_left looks for in a lost worker's lines


def note_job(blk: Block, job: Any, out: Callable[[str], None]) -> None:
    """A job id hpc-bridge names for the block: kept (to read and to cancel it by) and, when new, said at once in one
    plain line with the command that ends it, so that should its worker end without handing back its results, the job
    to cancel is in its lines (the terminal's and the local log's; never published)."""
    if isinstance(job, str) and JOB_ID.fullmatch(job) and job != blk.job:
        blk.job = job
        cancel = cancel_command(blk.scheduler, job)
        out(f"{blk.facility} ({blk.route}): {JOB_SAID} {job}" + (f" (to end it by hand: `{cancel}`)" if cancel else ""))


async def _until_block(api: Any, app: Any, ask: Ask, blk: Block, node: NodeRecord, ev: dict[str, Any],
                       raw: dict[str, Any], sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float],
                       out: Callable[[str], None]) -> Any:
    """ensure_endpoint_up(confirm_spend=True), polled while the block is queued, within its queue budget; every job
    id hpc-bridge names is kept and said (`note_job`). A personal route's block is looked at after each poll (`node`),
    as its status stays `provisioning` whatever happens to it: one whose node cannot be reached is given up at once,
    one whose job cannot be submitted after UNSUBMITTED_LOOKS; one whose job runs has left the queue, and has
    NODE_START_S from then on to answer."""
    t0 = clock()
    running_from: float | None = None
    unsubmitted = 0
    polls: list[dict[str, Any]] = []
    while True:
        st = await _within(api.start_block(app, **ask.kwargs()), time.monotonic() + RUNS_CALL_S)
        job = getattr(st, "block_job_id", None)
        note_job(blk, job, out)
        polls.append({"status": st.status, "job": job, "notice": connects._short(st.notice, 600)})
        raw["block"] = polls[-6:]
        ev["block"] = _status(st.status)
        seen = node.look(api, app)
        if st.status != "provisioning":
            return st
        if seen is not None and seen.stuck:
            unsubmitted = 0 if seen.submitted else unsubmitted + 1
            if seen.submitted or unsubmitted >= UNSUBMITTED_LOOKS:
                return st
        else:
            unsubmitted = 0
        if seen is not None and seen.running:
            running_from = clock() if running_from is None else running_from
            if clock() - running_from >= NODE_START_S:
                return st
            await sleep(NODE_POLL_S)
            continue
        running_from = None
        if clock() - t0 >= ask.cfg.queue_wait_min * 60:
            return st
        await sleep(QUEUE_POLL_S)


def _never_up(seen: NodeSeen | None, ask: Ask, blk: Block) -> Outcome:
    """The result of a block given up while hpc-bridge still said `provisioning` (it is stopped next). Queued past
    its budget is a skip; a personal route's block that would not come up, or that ran and gave no answer, a failure."""
    if seen is not None and seen.stuck:
        return Outcome("failed", public.NODE_UNREACHED if seen.submitted else public.runs_answered("provisioning"),
                       "block", {}, connects._short(seen.words, 600))
    if seen is not None and seen.running:
        return Outcome("failed", public.RUNS_NO_ANSWER, "block", {}, "its job runs, and its node program did not "
                       f"answer within {NODE_START_S // 60} min (job {blk.job or 'not named'}): stopped")
    return Outcome("skipped", public.QUEUED_TOO_LONG, "block", {}, f"still queued after "
                   f"{ask.cfg.queue_wait_min} min (job {blk.job or 'not named'}): stopped")


async def _command(api: Any, app: Any, sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float]) -> Any:
    t0 = clock()
    while True:
        sh = await _within(api.run_compute(app, COMMAND), time.monotonic() + SHELL_CALL_S)
        if sh.phase != "cold_start" or clock() - t0 > connects.COLD_WAIT_S:
            return sh
        await sleep(connects.COLD_POLL_S)


async def _stop(api: Any, app: Any, facility: bool, sleep: Callable[[float], Awaitable[Any]]) -> Any:
    """stop_endpoint until it answers what it can: `down` (a personal route's cancel, confirmed), `draining` on a
    facility route (final: nothing there can cancel), or a question (never answered unasked)."""
    st = None
    for i in range(STOP_TRIES):
        st = await _within(api.stop(app), time.monotonic() + STOP_CALL_S)
        if st.status == "down" or st.status == "needs_confirmation" or (facility and st.status == "draining"):
            return st
        if i + 1 < STOP_TRIES:
            await sleep(STOP_POLL_S)
    return st


def _nproc(stdout: str) -> int | None:
    lines = [ln.strip() for ln in (stdout or "").splitlines() if ln.strip()]
    return public.count(int(lines[-1])) if lines and lines[-1].isdigit() else None


async def _fingerprint(api: Any, uuid: str | None, notes: list[str]) -> dict[str, Any] | None:
    if not uuid:
        return None
    try:
        return dict(await _within(api.fingerprint(uuid), time.monotonic() + META_CALL_S))
    except (NoAnswer, Exception) as exc:  # noqa: BLE001 - the verification block is left unwritten, and said
        notes.append(f"the facility endpoint's metadata could not be read ({type(exc).__name__}): no verification "
                     "block for it this sweep")
        return None


async def read_accounting(api: Any, app: Any, blk: Block, raw: dict[str, Any],
                          sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float],
                          wait_s: float = RECONCILE_WAIT_S) -> tuple[Acct | None, str]:
    """The scheduler's record of the block's job, read over `app`'s login shape (free) once the job has left the
    queue, polled for up to `wait_s`: (its record, "") or (None, why not). An SU bill on Slurm comes with the
    partition's CPU billing weight, read then over the same login node (`cpu_weight`)."""
    scheduler, job = blk.scheduler, blk.job
    if not job:
        return None, "no job id"
    try:
        cmd = accounting_cmd(scheduler, job)
    except ValueError:
        return None, "no accounting"
    t0 = clock()
    while True:
        try:
            out = await connects._login(api, app, cmd, sleep, clock)
        except NoAnswer:
            return None, "accounting failed"
        raw.setdefault("accounting", []).append(connects._said(out))
        acct = parse_accounting(scheduler, job, out.stdout or "") if out.phase == "complete" else Acct(False, False)
        if acct.read and acct.left:
            if scheduler == "slurm" and blk.price.unit == "SU":   # evidence beside the bill (never its divisor)
                _weight, said = await cpu_weight(api, app, blk.partition, raw, sleep, clock)
                acct = dataclasses.replace(acct, weight_said=said)
            return acct, ""
        if clock() - t0 >= wait_s:
            return None, "still in the queue" if acct.read else "accounting failed"
        await sleep(RECONCILE_POLL_S)


async def cpu_weight(api: Any, app: Any, partition: str | None, raw: dict[str, Any],
                     sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float]) -> tuple[float | None, str]:
    """The block's partition's CPU billing weight, read live over `app`'s login node (`scontrol show partition <p>
    -o`), and what was read: the local log's evidence beside an SU bill, so a weight that only rescales the units (as
    Expanse's `cpu=3600`) shows where a facility's registry entry may need its `allocation_units`. Never a divisor:
    elsewhere a weight is a price. (None, why) when there is none or it cannot be read (`parse_cpu_weight`)."""
    if not partition or not PARTITION.fullmatch(partition):
        return None, "the block's partition is not known"
    try:
        out = await connects._login(api, app, partition_cmd(partition), sleep, clock)
    except NoAnswer:
        return None, f"partition {partition}'s billing weights not read (no answer)"
    except Exception as exc:  # noqa: BLE001 - evidence only: not read, said
        return None, f"partition {partition}'s billing weights not read ({type(exc).__name__})"
    raw["partition"] = connects._said(out)
    if out.phase != "complete":
        return None, f"partition {partition}'s billing weights not read ({_status(out.phase)})"
    return parse_cpu_weight(partition, out.stdout or "")


def _may_bill(t: Target, blk: Block, *, released: bool, steward_ended: bool = False) -> str:
    """What a block left after the runner is done with it may still bill, with its job id and the command that ends it
    (by that id): the terminal's, never published. `steward_ended` (a stewards sweep): the facility stop's `end()` was
    accepted by the block's steward, which is cancelling it — said so, the user's own command the fallback."""
    cancel = cancel_command(blk.scheduler, blk.job)
    end = (f" To end it now, on one of {t.facility}'s login nodes: `{cancel}`." if cancel else
           " Its job id is not known here (a facility endpoint names it once its block is up): list your jobs on one "
           f"of {t.facility}'s login nodes and cancel the hpc-bridge one by its id.")
    job = f"job {blk.job}" if blk.job else "its job"
    if t.kind == "facility" and steward_ended:
        return (f"{t.facility} (facility): the block, {job}: its steward accepted the stop's end() and is cancelling "
                "it (first-hand; the scheduler's accounting is the confirmation)." + end.replace("To end it now",
                                                                                                 "Should it still be "
                                                                                                 "listed"))
    if t.kind == "facility":
        stop = "" if released else " (and its stop did not answer as it should)"
        return (f"{t.facility} (facility): the block, {job}, bills until the facility releases it — hpc-bridge's stop "
                f"drains a facility endpoint's block and cannot cancel it{stop}." + end)
    said = "its release was confirmed" if released else "its release was not confirmed"
    return f"{t.facility} ({t.route}): the block, {job}, may still bill: {said}." + end


async def run_runs(api: Any, t: Target, ask: Ask, ctx: Ctx, *, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
                   clock: Callable[[], float] = time.monotonic, out: Callable[[str], None] = print,
                   witness: Any = None) -> Outcome:
    """The runs level on one route (the module doc): bound, the budget checked, one small block, released, its
    accounting read (a personal route's; a facility route's later, `reconcile_later`, when `ask.later`), torn down —
    whatever happened, an interruption included. `witness` (a stewards sweep: live.steward_checks.Witness) watches the
    block's steward, the stop's `end()`, the scheduler's End and, on an SSH route, its one job; it never changes the
    runs level's own result (`Outcome.stewards` holds what it found). `Outcome.node`: what a personal route's block
    showed of its node (`NodeRecord`)."""
    app = api.new_app()
    facility = t.kind == "facility"
    ev: dict[str, Any] = {}
    raw: dict[str, Any] = {"target": {"facility": t.facility, "route": t.route, "kind": t.kind},
                           "ask": {"partition": ask.partition, "cap": str(ask.cfg.cap), "walltime": ask.cfg.walltime}}
    notes: list[str] = []
    warnings: list[str] = []
    step = "connect"
    outcome: Outcome = Outcome("failed", public.RUNS_NO_ANSWER, step)
    blk: Block | None = None
    node = NodeRecord(raw)
    started = ran = interrupted = released = False
    canary: Any = None
    fp0: dict[str, Any] | None = None
    acct: Acct | None = None
    why_acct = ""
    tail: list[str] = []
    word = "detach" if facility else "teardown"
    td: Any = None
    why_td = ""
    deadline = time.monotonic() + connects.CONNECT_WAIT_S
    try:
        with connects._endpoint_name(t.endpoint_name if t.kind == "brought" else None):
            try:
                res = await connects.bring_up(api, app, t, raw, sleep=sleep, clock=clock, deadline=deadline,
                                              fresh=False)
                classified = connects._classify(res)
                if classified is not None:
                    outcome = classified
                else:
                    if witness is not None:   # the node program installed before the block is asked (SSH; free)
                        step = "install"
                        await witness.prepare(api, app, sleep, clock, out)
                    step = "terms"
                    st = await _within(api.terms(app, **ask.kwargs()), time.monotonic() + RUNS_CALL_S)
                    terms = getattr(st, "block", None)
                    raw["terms"] = {"status": st.status, "notice": st.notice, "block": _dump(terms)}
                    refused = _check_terms(st, ask)
                    if refused is None and terms is not None and facility:   # before the check: the check and the
                        fp0 = await _fingerprint(api, ask.mep_uuid, notes)  # reservation then read one month
                    price = None
                    entry = ""
                    if refused is None and terms is not None:
                        step = "budget"
                        unit = ask.cfg.cap.unit
                        price = price_of(terms, unit, api.per_unit(app, terms, unit),
                                         api.gpu_weight(app, terms.queue) if unit == "GPU-hours" else None,
                                         api.shape(app, terms.queue))
                        month = ctx.month()   # the month this block starts in (UTC): checked and booked in it
                        # the check and the booking under one hold of the ledger's lock (the workers share it)
                        kind, entry, spent = check_and_book(ctx.ledger, terms, ask.cfg, price, gpu_ok=ask.gpu_ok,
                                                            facility=t.facility, route=t.route, sweep=ctx.sweep,
                                                            month=month)
                        raw["budget"] = {"worst": price.worst if price else None, "cap": str(ask.cfg.cap),
                                         "month": month, "month_so_far": spent, "monthly_cap": MONTHLY_CAP}
                        if kind is not None:
                            refused = Outcome("skipped", kind, "budget", {}, f"worst case "
                                              f"{price.worst if price else 'not known'} {unit}; cap {ask.cfg.cap}; "
                                              f"{spent:g} of {MONTHLY_CAP:g} {unit} spent in {month}")
                    if refused is not None or price is None:
                        outcome = refused or Outcome("skipped", public.COST_UNKNOWN, "budget")
                    else:
                        blk = Block(t.facility, t.route, _scheduler(app, t), None, price, entry=entry,
                                    partition=getattr(terms, "queue", None) or ask.partition, witness=witness)
                        approve(app, Approval(t.facility, t.route, price.unit, price.worst, ask.cfg.cap.amount))
                        step, started = "block", True
                        st = await _until_block(api, app, ask, blk, node, ev, raw, sleep, clock, out)
                        if st.status == "provisioning":
                            outcome = _never_up(node.seen, ask, blk)
                        elif st.status != "up":
                            outcome = Outcome("failed", public.runs_answered(st.status), "block", {},
                                              connects._short(st.notice, 600))
                        else:
                            step = "command"
                            sh = await _command(api, app, sleep, clock)
                            raw["command"] = connects._said(sh)
                            canary = api.compute_canary(app)   # read now: a facility stop drops the shape
                            blk.meter_from = api.meter_from(app)
                            node.look(api, app)
                            if not connects._ok(sh):
                                outcome = Outcome("failed", public.runs_failed(sh.phase, sh.exit_code), "command",
                                                  {}, connects._short(sh.notice or sh.stdout))
                            else:
                                ran = True
                                if (cpus := _nproc(sh.stdout)) is not None:
                                    ev["cpus"] = cpus
                                outcome = Outcome("pass", public.runs_unknown("no accounting"), "accounting")
                                if node.seen is not None:   # which path its node takes (never fails the route)
                                    step = "egress"
                                    await node.probe(api, app)
                                if witness is not None:   # its steward, while the block is up (never fails the route)
                                    step = "stewards"
                                    await witness.watch_block(api, app, sleep, clock, out)
            except (asyncio.CancelledError, KeyboardInterrupt) as exc:
                # Ctrl-C: the sweep's task is cancelled (or a KeyboardInterrupt lands here): the block is stopped
                # below, then the route torn down, and the sweep stops after it
                interrupted = True
                task = asyncio.current_task()
                if isinstance(exc, asyncio.CancelledError) and task is not None:
                    task.uncancel()
                outcome = Outcome("skipped", public.INTERRUPTED, "interrupted", {}, f"interrupted during {step}")
            except NoAnswer:   # a call that never returned in its budget: the release and teardown still run
                outcome = (Outcome("failed", public.NOT_UP, "connect", {}, "no answer from hpc-bridge's connect in "
                                   "time") if step == "connect" else
                           Outcome("failed", public.RUNS_NO_ANSWER, step, {}, f"no answer from hpc-bridge at {step}"))
            except Exception as exc:  # noqa: BLE001 - a failure is a result: its kind published, its text kept local
                outcome = Outcome("failed", public.error(exc), step, {"error": public.class_name(exc)},
                                  f"{step}: {type(exc).__name__}: {connects._short(exc)}")

            try:
                if started and blk is not None:   # the release: every block a billed call may have started
                    node.stop_asked = _wall()
                    with witness.recording(api, app) if witness is not None else contextlib.nullcontext():
                        rel, why_rel, held = await connects.shielded(
                            lambda: _stop(api, app, facility, sleep),
                            f"the release of the block on {t.facility} ({t.route})", out)
                    interrupted = interrupted or held
                    if witness is not None:
                        witness.after_stop(api, app)
                    released = _release_said(rel, facility, blk, ev, raw, out)
                    if not released:
                        tail.append(public.teardown_error("release", rel) if isinstance(rel, BaseException) else
                                    public.not_confirmed("release", getattr(rel, "status", None)))
                        raw.setdefault("release", {})["why"] = why_rel
                        if outcome.result == "skipped" and not interrupted:
                            # queued too long and its stop not confirmed: the block may still start and bill — a
                            # failure, never a skip (its job id and cancel command in the warning below)
                            outcome = Outcome("failed", outcome.reason, outcome.step, outcome.evidence,
                                              outcome.detail)
                    blk.hpcb = _hpcb(api, app, rel, blk, facility)
                    if facility or not released:   # a drain as planned is a note; anything else a warning
                        line = _may_bill(t, blk, released=released, steward_ended=bool(
                            witness is not None and witness.block.get("end_accepted")))
                        (notes if facility and released and ran and not interrupted else warnings).append(line)
                    try:
                        if facility and ran and not interrupted and ask.mep_uuid and fp0 is not None:
                            fp1 = await _fingerprint(api, ask.mep_uuid, notes)
                            if fp1 is not None and fp1 != fp0:
                                notes.append("the facility endpoint's metadata changed during the run: no "
                                             "verification block for it this sweep (the proof is of neither state)")
                            elif fp1 is not None:
                                from live.verification import worker_label

                                outcome.verify = {**fp0, "worker": worker_label(canary)}
                        if not facility and released and not interrupted:
                            step = "accounting"
                            acct, why_acct = await read_accounting(api, app, blk, raw, sleep, clock)
                            if witness is not None and ran:   # its job, over the login node, after the block's
                                step = "stewards"             # bill (whose record has the block's end) is read
                                await witness.run_job(api, app, ctx, sleep, clock, out)
                    except (asyncio.CancelledError, KeyboardInterrupt) as exc:
                        interrupted = True
                        task = asyncio.current_task()
                        if isinstance(exc, asyncio.CancelledError) and task is not None:
                            task.uncancel()
                    except Exception as exc:  # noqa: BLE001 - the bill not read: the route fails, its worst case stays
                        blk.bill_error = exc
                        raw["accounting_error"] = f"{type(exc).__name__}: {connects._short(exc, 300)}"
            finally:   # the teardown always runs, whatever happened above
                td, why_td, held = await connects.shielded(lambda: connects._teardown(api, app, sleep),
                                                           f"the {word} of {t.facility} ({t.route})", out)
                interrupted = interrupted or held
    finally:
        revoke(app)
    done, kind, why_td = connects.teardown_said(word, td, why_td, ev, raw)
    if not done:
        tail.append(kind)
        if not facility:
            warnings.append(connects._left_running(t, why_td))
    if interrupted and outcome.result == "pass":
        outcome = Outcome("skipped", public.INTERRUPTED, "interrupted", outcome.evidence,
                          "interrupted after the command", verify=None)
        ran = False
    outcome.interrupted = interrupted
    outcome.evidence = {**ev, **outcome.evidence, "step": outcome.step}
    outcome.raw = {**raw, **outcome.raw}
    outcome.notes += notes
    outcome.warnings += warnings
    if blk is not None:
        failed = f"error {type(blk.bill_error).__name__}" if blk.bill_error is not None else ""
        outcome.node = node.result(stopped=released, acct=acct, why=why_acct or failed or (
            "interrupted" if interrupted else ""))
        if outcome.node is not None:
            outcome.notes.append(f"{t.facility} ({t.route}): {node_note(outcome.node)}.")
        elif not facility and "node_error" in raw:
            outcome.notes.append(f"{t.facility} ({t.route}): what its node did could not be read "
                                 f"({raw['node_error'].split(':')[0]}).")
    if witness is not None:
        if node.seen is not None:   # its block's node program is its steward: judged by the same evidence
            witness.node, witness.egress = outcome.node, node.egress
        outcome.stewards = witness.result()
    if blk is None:
        if tail:
            outcome.reason = public.THEN.join([outcome.reason, *tail])
            outcome.result = "failed" if outcome.result == "pass" else outcome.result
        return outcome
    blk.ran, blk.tail = ran, tail
    outcome.later = blk
    if not ran:
        outcome.reason = public.THEN.join([outcome.reason, *tail])
        if blk.job:
            outcome.detail = f"{outcome.detail} (job {blk.job})".strip()
    if facility and ran and ask.later:
        return outcome   # its accounting is read over the facility's personal route, after it (`reconcile_later`)
    why = why_acct or ("interrupted" if interrupted else "no login route" if facility else "")
    return settle(outcome, acct, why, ctx.ledger)


def _release_said(st: Any, facility: bool, blk: Block, ev: dict[str, Any], raw: dict[str, Any],
                  out: Callable[[str], None]) -> bool:
    """Whether the block's release did what it can: a personal route's stop `down` (its cancel confirmed), a facility
    route's `draining` (final; it bills until the facility's idle release). A job id it names, when none was, is kept
    and said."""
    if isinstance(st, BaseException) or st is None:
        ev["release"] = "error" if isinstance(st, BaseException) else public.OTHER
        return False
    job = getattr(st, "block_job_id", None)
    if not blk.job:
        note_job(blk, job, out)
    ev["release"] = _status(st.status)
    raw["release"] = {"status": st.status, "notice": st.notice, "job": job,
                      "spend_stopped": getattr(st, "spend_stopped", None)}
    return st.status == "down" or (facility and st.status == "draining")


def _hpcb(api: Any, app: Any, st: Any, blk: Block, facility: bool) -> float | None:
    """hpc-bridge's own figure for the block, in its price's unit: the session's spend on the stop's answer (its
    ledger's, to the release — on a facility route to the latest end the stop named for the block it left, which the
    stop has already banked into the session's spend) — as it is where it counts in that unit (or in the billing units
    an SU is), and in node-hours priced at the terms' own rate. None when it is in another, or hpc-bridge named no end
    for a facility block it left (its figure then stops at the stop). Nothing is added to it: the runner had added that
    facility tail a second time (sweeps of 2026-12-12 and -13: Anvil's meter 13 times its bill, Delta's 4.3 times)."""
    if st is None or isinstance(st, BaseException):
        return None
    try:
        value, unit = api.session_spend(app, st)
    except Exception:  # noqa: BLE001 - no figure: the reconciliation says so
        return None
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value) or value < 0:
        return None
    if facility and not api.left_end_named(app, blk.job):
        return None
    if unit == blk.price.unit or (unit, blk.price.unit) == ("billing units", "SU"):
        return float(value)
    return blk.price.from_node_hours(float(value)) if unit == "node-hours" else None


async def reconcile_later(api: Any, t: Target, pending: list[Outcome], ctx: Ctx, *,
                          sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
                          clock: Callable[[], float] = time.monotonic,
                          out: Callable[[str], None] = print) -> tuple[list[Outcome], list[str], bool]:
    """A facility's facility-route blocks (`pending`: outcomes whose block waits, `o.later`), read by job id over
    the same facility's personal route `t` (a facility endpoint has no login shape): its login node brought up, each
    job's accounting read once it has left the queue (RECONCILE_WAIT_S for all), torn down; each block settled.
    Returns (the settled outcomes, warnings, whether it was interrupted)."""
    results: list[tuple[Acct | None, str]] = []
    warnings: list[str] = []
    interrupted = False
    raw: dict[str, Any] = {"over": {"facility": t.facility, "route": t.route}}
    if not any(isinstance(o.later, Block) and o.later.job for o in pending):
        return [settle(o, None, "no job id", ctx.ledger) for o in pending], warnings, False
    app = api.new_app()
    deadline = time.monotonic() + connects.CONNECT_WAIT_S
    td: Any = None
    why_td = ""
    with connects._endpoint_name(t.endpoint_name if t.kind == "brought" else None):
        try:
            res = await connects.bring_up(api, app, t, raw, sleep=sleep, clock=clock, deadline=deadline, fresh=False)
            if connects._classify(res) is not None:
                results = [(None, "no login route")] * len(pending)
            else:
                t0 = clock()
                for o in pending:
                    blk = o.later
                    left = max(0.0, RECONCILE_WAIT_S - (clock() - t0))
                    results.append(await read_accounting(api, app, blk, raw, sleep, clock, wait_s=left))
                    if blk.witness is not None and blk.ran:   # a stewards sweep: the block's End, over the same
                        await blk.witness.read_end(api, app, blk, sleep, clock)   # login node
                        o.stewards = blk.witness.result()
        except (asyncio.CancelledError, KeyboardInterrupt) as exc:
            interrupted = True
            task = asyncio.current_task()
            if isinstance(exc, asyncio.CancelledError) and task is not None:
                task.uncancel()
        except NoAnswer:   # a call that never answered in its budget: not read (unknown)
            raw["error"] = "no answer in time"
        except Exception as exc:  # noqa: BLE001 - an error: each block not read yet fails, `runs: bill not read`
            raw["error"] = f"{type(exc).__name__}: {connects._short(exc, 300)}"
            for o in pending[len(results):]:
                if isinstance(o.later, Block):
                    o.later.bill_error = exc
        results += [(None, "interrupted" if interrupted else "accounting failed")] * (len(pending) - len(results))
        td, why_td, held = await connects.shielded(lambda: connects._teardown(api, app, sleep),
                                                   f"the teardown of {t.facility} ({t.route}), after reading the "
                                                   "accounting", out)
        interrupted = interrupted or held
    done, _kind, why_td = connects.teardown_said("teardown", td, why_td, {}, raw)
    if not done:
        warnings.append(connects._left_running(t, why_td))
    settled = []
    for o, (acct, why) in zip(pending, results, strict=True):
        o.raw["read_over"] = raw
        settled.append(settle(o, acct, why, ctx.ledger))
    return settled, warnings, interrupted
