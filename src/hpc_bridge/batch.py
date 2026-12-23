"""Batch phase 1 (vault `Planned/Batch and swarm execution.md` §10): many independent tasks fanned out and collected
through the session's ONE confirmed compute block, instead of an agent looping run_shell.

- **The block** the rows ride is a backend's (`session_block`, behind `pool_backend.RowBackend`): what may go out now,
  how a row is sent and read, what became of one with no answer. It answers; every settlement and every pause is made
  here. Nothing is retried or refilled on a mere presumption of loss, so the window never overfills the interchange.
- **No new spend semantics.** The batch rides the block the user confirmed (ensure_endpoint_up's floor, or
  run_batch(confirm_spend=True), the same floor). A block that ends, a reap, a stop or a server restart pauses the
  batch at needs_confirmation; only run_batch(batch_id=…, confirm_spend=True) resumes it. A plain status never does.
- **The ledger** (hpc_bridge.ledger) is the record: the rows, every attempt, its Globus task id and settlement, the
  lease (one admitter and collector per batch), the retired configs.
- **One row** — its template, the wrapper it runs on its worker and its one result line — is `row_engine`'s, shared
  with campaign pools (`pool`).
- **Settling.** A result wins whenever it arrives. On an SSH endpoint `lost` needs evidence (a ManagerLost/WorkerLost
  result, or the scheduler saying the block's job ended); on a MEP `presumed_lost` is a clock that starts at evidence
  a block started, keeps its window slot and is never retried. Retries only for idempotent batches, and only on
  evidence. Any submit error leaves its row `submit_unknown`: reconciled against the batch's own task group before an
  idempotent row is sent again; a non-idempotent one never is.
"""
from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
import re
import secrets
import sys
import time
from typing import Any

from . import envs as env_mod  # block environments (`envs` is a local name below: the ledger's envelopes)
from . import ledger_session, live_work, resources, row_engine, runner, session_block, session_shell, warmth
from . import sizing as sz
from .config import _parse_hhmmss
from .context import (
    AppCtx,
    facility_caps,
    facility_key,
    fixed_workers,
)
from .ledger import (
    HOLDING,
    TERMINAL,
    Ledger,
    LedgerBusy,
    LedgerError,
    NotLeaseHolder,
    Owner,
    RetiredConfig,
)
from .models import (
    BatchCounts,
    BatchSizing,
    BatchStatus,
    BatchTaskResult,
    BlockFacts,
    CancelResult,
    EndpointStatus,
    SizingProposal,
)
from .pool_backend import Pause, Queue, RowRef, Sent, SliceFacts, Verdict, Wait, uec_hash
from .sched_channel import detached_context

PRESUME_GRACE_S = 600.0                # a MEP task presumed lost: block evidence + task_walltime_s + this
MAX_WAIT_S = 60.0
# A row in flight reaches its worker this long after its admission at most: the submit, the service, the interchange
# (the window admits a row only into a free slot) — independent of the configurable admission margin
# (row_engine.MARGIN_S).
DELIVERY_S = 60.0
# How long past its admission a gone server's row in flight can hold a worker of the block: task_walltime_s + this
# (ledger `_on_block`; ledger.HOLD_MARGIN_S is the same value, a test ties them)
HOLD_MARGIN_S = row_engine.WRAPPER_TAIL_S + DELIVERY_S
TICK_S = 2.0
IDLE_TICK_S = 10.0
REST_EVERY_S = 10.0                    # after a restart: how often in-flight rows are pulled by REST
CALL_BUDGET_S = 100.0                  # one status / cancel call's passes, past its wait_s (under every client timeout)
# The states a batch is in when a reap of its block pauses it at needs_confirmation, naming the reap
PAUSABLE_STATES = ("admitting", "needs_confirmation", "needs_sizing")
SLOT_BUSY_BACKOFF_S = 15.0             # a row a busy slot sent back waits this long × the block's busy streak
SLOT_BUSY_PAUSE = 3                    # consecutive busy rows on the block: the batch pauses, naming why

_ID = re.compile(r"^batch-[0-9a-f]{12}$")


def _now() -> float:
    return time.time()


# ---- pure rules ------------------------------------------------------------------------------------------------------

def presumed_lost(*, admitted_at: float, block_seen_at: float | None, task_walltime_s: float, now: float,
                  grace_s: float = PRESUME_GRACE_S) -> bool:
    """MEP only: a task out with no result is presumed lost once task_walltime_s + the grace have passed since BOTH
    its admission and the first evidence a block started — never counted from the submit alone."""
    if block_seen_at is None:
        return False
    return now - max(admitted_at, block_seen_at) > task_walltime_s + grace_s


# ---- this process's part of a batch ----------------------------------------------------------------------------------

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
    led = ledger_session.ledger_of(app)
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
            if ledger_session.ledger_of(app).batch(bid)["state"] == "admitting":
                pause(app, bid, reason)
                out.append(bid)
        except LedgerBusy:
            raise   # never a skipped pause: nothing may be released while a batch still admits (RV4 F3)
        except LedgerError:
            continue
    return out


# ---- the run_batch / status / cancel seams ---------------------------------------------------------------------------


def refused(reason: str, *, bid: str | None = None, notice: str | None = None) -> BatchStatus:
    return BatchStatus(batch_id=bid, phase="refused", reason=reason,
                       notice=f"Nothing was recorded or started: {reason}" + (f" {notice}" if notice else ""))


# ---- batch row sizing: the arguments, the facts, the size ------------------------------------------------------------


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


async def run_batch(app: AppCtx, *, ensure_up: session_block.EnsureUp, command: str | None = None,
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
        shape_ = session_block.partition_shape(app)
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
    # Exactly it: on this facility, endpoint, partition and account too (`session_block.quote_key`, review round 3)
    unseen = derived is not None and confirm_spend and session_block.quote_key(app, derived) not in app.batch_quoted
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
                app.batch_quoted.add(session_block.quote_key(app, derived))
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
    measure = session_block.measure_of(app, rt)
    if (why := session_block.multi_node(rt, measure)) is not None:
        return refused(why, notice=session_block.MULTI_NODE_NOTE)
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
    led = ledger_session.ledger_of(app)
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
    block = session_block.for_batch(app, bid, rt, ensure_up)
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall, capacity=block.window(), results_dir=rd,
                  idempotent=idempotent, endpoint_id=app.state.endpoint_id, uec_hash=uec_hash(rt),
                  session_id=session_id, owner=owner, facility=facility_key(app),   # (the envelopes' key)
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], now=_now(),
                  cores=sized.cores, memory_mb=memory_mb, gpus=sized.gpus, concurrency=sized.concurrency,
                  pin=sized.pin, pilot=pilot, sized=asked is not None or bool(pilot), sizing_defaulted=defaulted,
                  env=env_record)
    if job := block.facts().job:   # what its first check saw, on the record (a restart's presumption counts from it)
        led.add_block_seen(bid, job)
    q = app.batches[bid] = Queue(bid, block)
    async with app.lock:
        admitted = _admit_locked(app, q)
    _start_loop(app, q)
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
    led = ledger_session.ledger_of(app)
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


async def _resume(app: AppCtx, bid: str, *, ensure_up: session_block.EnsureUp, confirm_spend: bool,
                  resize: dict[str, Any] | None = None) -> BatchStatus:
    if not _ID.match(bid):
        return refused(f"{bid!r} is not a batch id (batch-<12 hex>)", bid=bid)
    led = ledger_session.ledger_of(app)
    if not led.has_batch(bid):
        return refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: a campaign's batch resumes with its campaign
        from . import pool

        return await pool.resume_batch(app, bid, confirm_spend=confirm_spend)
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
        m = session_block.measure_of(app, pre, old.backend if old is not None else None)
        if m is not None and pre is not None:
            if (why := session_block.multi_node(pre, m)) is not None:
                return refused(why, bid=bid, notice=session_block.MULTI_NODE_NOTE)
            f = sz.fit(m, merged)
            if f.why_not:
                return refused(f.why_not, bid=bid, notice=sz.would_need(merged))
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
        size_call = sz.resize_call(bid, int(b.get("gpus") or 0))
        both = (f"its size first, {size_call} — the answer quotes the block it needs — then the user's yes for that "
                f"block: run_batch(batch_id='{bid}', confirm_spend=True)" if unconfirmed else size_call)
        out.notice = (f"{bid} waits for its rows' size ({b['pause_reason']}): {both}. " + (out.notice or "")).strip()
        return out
    # its block gone (no block confirmed in this session: a server restart, a stop), a batch whose rows the user sized
    # asks for the block derived from them again, as size first did — never the session's default (review G2)
    again = session_block.rederive(app, b, pre)
    derived, sized_as = again if again is not None else (None, None)
    quoted = derived is not None and session_block.quote_key(app, derived) in app.batch_quoted
    asked_yes = not confirm_spend and b["state"] == "needs_confirmation" and not resumes
    if derived is not None and sized_as is not None and (asked_yes or (confirm_spend and not quoted)):
        # the yes is asked for THAT block: its terms first, and a yes starts only a block an answer of this process
        # showed (review round 1: after a restart, a new size and the yes in one call had started a 65-CPU block
        # nobody saw) — a yes for another, or for none shown, is answered with the terms
        st0 = await ensure_up(app, False, size=derived)
        if st0.block is None or not sz.is_derived(st0.block, derived):
            return refused("the block derived from the batch's rows cannot be asked for here", bid=bid,
                            notice=st0.notice)
        app.batch_quoted.add(session_block.quote_key(app, derived))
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
    if derived is not None and st.status in ("needs_confirmation", "needs_account") and not sz.is_derived(st.block,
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
                      f"{sz.resize_call(bid, int(b.get('gpus') or 0))}. " + (out.notice or "")).strip()
        return out
    h = uec_hash(rt)
    if confirm_spend:
        led.unretire(app.state.endpoint_id, h)   # the user's yes is consent to this block's config again
    old = app.batches.get(bid)
    block = session_block.for_batch(app, bid, rt, ensure_up, old.backend if old is not None else None)
    if old is not None and old.backend is block:
        q = old
    else:
        q = Queue(bid, block)
        if old is not None:   # results of tasks sent on the old block still settle through their own futures
            q.sent = old.sent
            q.adopted = old.adopted   # rows a dead server queued are still reconciled after the resume
            if old.loop is not None and not old.loop.done():
                old.loop.cancel()
        app.batches[bid] = q
    led.update_batch(bid, state="admitting", pause_reason=None, uec_hash=h, endpoint_id=app.state.endpoint_id,
                     cancel_requested=None, needs_yes=None)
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
        admitted = _admit_locked(app, q)
    _start_loop(app, q)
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
        led = ledger_session.ledger_of(app)
    except LedgerError as exc:
        return refused(str(exc), bid=bid)
    if not led.has_batch(bid):
        return refused(f"no batch {bid} in the ledger", bid=bid)
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: its campaign's pool runs it (hpc_bridge.pool)
        from . import pool

        return await pool.status_batch(app, bid, detail=detail, offset=offset, limit=limit, wait_s=wait_s)
    q = app.batches.get(bid)
    if q is None:
        q = _adopt(app, bid)
    if q is not None:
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
        ours = app.batches.get(bid) is q
        if ours:
            _start_loop(app, q)   # the steps a tool call leaves (a switch, a block check) are the loop's
            if wait > 0 and not busy:
                busy = await _wait_for_change(app, q, wait, deadline, before)
        out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
        if busy:
            out.notice = (out.notice or "") + _BUSY_NOTE
        return out
    out = _status_of(app, bid, detail=detail, offset=offset, limit=limit)
    if led.batch(bid)["state"] in live_work.ACTIVE_STATES and (why := live_work.runs_elsewhere(app, bid)) is not None:
        out.notice = f"{out.notice or ''} This is its record; nothing was collected: {why}.".strip()
    return out


def change_key(led: Ledger, bid: str) -> tuple[Any, ...]:
    """What status(wait_s) waits to see change: the phase (a pause, a drain, the batch's end), and the rows that need
    the agent — failed, lost (or presumed so), of unknown fate. A row that completes, or one admitted, does not end
    the wait: the demo of 2026-11-03 spent one status call, and one agent turn, per row of a 20-row batch."""
    c = led.counts(bid)
    return (led.batch(bid)["state"], *(c.get(k, 0) for k in ("failed", "lost", "presumed_lost", "submit_unknown")))


def _settled(led: Ledger, q: Queue) -> bool:
    """Nothing more can happen without the user: the batch admits nothing (done, cancelled, paused or drained) and
    nothing of it is out (review round 1: a drained or aborted batch's last rows settle `done` / `cancelled`, which
    `change_key` does not watch, so its wait slept to the end)."""
    bid = q.id
    return led.batch(bid)["state"] != "admitting" and not _out_now(led.counts(bid)) and not q.sent


async def _wait_for_change(app: AppCtx, q: Queue, wait: float, deadline: float,
                           before: tuple[Any, ...] | None = None) -> bool:
    """Until the phase changes or a row needs the agent (`change_key`, against `before`: the batch as the call found
    it), or nothing more can happen (`_settled`), or `wait` is up — rows that complete cleanly are reported, never
    waited on. The background loop does the passes when it runs; otherwise this call does, as the loop would. Returns
    whether a pass was found busy (the answer says so)."""
    led = ledger_session.ledger_of(app)
    bid = q.id
    if before is None:
        before = change_key(led, bid)
    if change_key(led, bid) != before or _settled(led, q):
        return False
    end = time.monotonic() + wait
    while (left := end - time.monotonic()) > 0 and app.batches.get(bid) is q:
        looping = q.loop is not None and not q.loop.done()
        q.wake.clear()
        try:
            await asyncio.wait_for(q.wake.wait(), timeout=min(left, 0.5 if looping else TICK_S))
        except TimeoutError:
            pass
        if not looping:
            try:
                await tick(app, bid, deadline=deadline)
            except PassBusy:
                return True
        if change_key(led, bid) != before or _settled(led, q):
            return False
    return False


def _adopt(app: AppCtx, bid: str) -> Queue | None:
    """A batch this process does not run: take its lease when the holder is gone (a stale heartbeat, a dead pid on
    this host) — to collect, never to admit: a batch that was admitting asks again (spend lived in that process). None:
    another server holds it, or it is another facility's to run (`live_work.runs_elsewhere`)."""
    if live_work.runs_elsewhere(app, bid) is not None:
        return None
    led = ledger_session.ledger_of(app)
    lease = led.take_lease(bid, ledger_session.owner_of(app), now=_now())
    if not lease.ok:
        return None
    b = led.batch(bid)
    q = app.batches[bid] = Queue(bid, session_block.SessionBlock(bid, None), adopted=True)
    if b["state"] in ("admitting", "needs_sizing"):
        # one waiting for its size owes the yes as well (`pause` keeps it at needs_sizing): a resize alone never
        # resumes it on whatever block this process has confirmed for other work (review R2-I)
        pause(app, bid, f"the hpc-bridge server that ran {bid} stopped (a restart): its spend confirmation lived in "
                        "that process, so admission resumes only on the user's yes")
    _start_loop(app, q)   # what the dead server sent is collected (or presumed) without a tool call
    return q


async def cancel(app: AppCtx, bid: str, *, mode: str = "drain") -> CancelResult:
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(bid), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    if not isinstance(bid, str) or not _ID.match(bid):
        return CancelResult(id=str(bid), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{bid!r} is no batch id (batch-<12 hex>)")
    led = ledger_session.ledger_of(app)
    if not led.has_batch(bid):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"no batch {bid} in the ledger")
    if led.batch(bid).get("campaign_id"):   # batch phase 3a: that batch alone, in its campaign
        from . import pool

        return await pool.cancel_batch(app, bid, mode)
    q = app.batches.get(bid) or _adopt(app, bid)
    b = led.batch(bid)
    if q is None and (why := live_work.runs_elsewhere(app, bid)) is not None and not _runs_in_another_server(app, b):
        return CancelResult(id=bid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"Refused, nothing was changed: {why}.")
    if q is None:   # another live server holds it: ask it (any process may — a cancel only lowers spend)
        led.update_batch(bid, cancel_requested=mode)
        c = _counts(led, bid)
        return CancelResult(id=bid, status="draining" if _out_now(c) else "down", mode=mode,  # type: ignore[arg-type]
                            in_flight=_out_now(c),
                            notice=f"{bid} is held by another hpc-bridge server ({b['owner_host']} pid "
                                   f"{b['owner_pid']}); the {mode} was recorded in the ledger and that server applies "
                                   "it at its next pass.")
    deadline = time.monotonic() + CALL_BUDGET_S
    dropped, marker = await _apply_cancel(app, q, mode, deadline=deadline)
    busy = False
    try:
        await tick(app, bid, deadline=deadline, lock_wait_s=min(CALL_BUDGET_S, LOCK_WAIT_S))
    except PassBusy:
        busy = True
    _start_loop(app, q)
    c = _counts(led, bid)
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


def _runs_in_another_server(app: AppCtx, b: dict[str, Any]) -> bool:
    """Whether the batch's lease is a live server's other than this one."""
    host, pid, started = str(b.get("owner_host") or ""), int(b.get("owner_pid") or 0), b.get("owner_start")
    return (not ledger_session.owner_of(app).same_as(host, pid, started)
            and ledger_session.ledger_of(app).holder_alive(Owner(host, pid, started)))


async def _apply_cancel(app: AppCtx, q: Queue, mode: str, *, deadline: float | None = None) -> tuple[int, str | None]:
    """Apply a drain or an abort. Returns (backlog rows dropped, why the CANCELLED marker was not written — None when
    it was, or when nothing was out to need it)."""
    led = ledger_session.ledger_of(app)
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
    if _out_now(_counts(led, bid)) or q.sent:
        return dropped, await q.backend.stop_rows(app, q, row_engine.batch_dir(str(b["results_dir"]), bid), deadline)
    return dropped, None


# ---- one pass: collect, settle, admit -------------------------------------------------------------------------------

def _start_loop(app: AppCtx, q: Queue) -> None:
    if not app.batch_autoloop or (q.loop is not None and not q.loop.done()):
        return
    # never the starting call's ride list: what the loop reads later is said by no answer
    # (sched_channel.SSH_RIDES, r2 S4)
    q.loop = app.reconciler.start_or_none("batch", _loop(app, q.id), key=q.id, context=detached_context())


async def _loop(app: AppCtx, bid: str) -> None:
    while True:
        q = app.batches.get(bid)
        if q is None:
            return
        try:
            await tick(app, bid)
            b = ledger_session.ledger_of(app).batch(bid)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a pass that fails is logged; the next one tries again
            print(f"hpc-bridge: batch {bid} pass failed: {type(exc).__name__}: {exc}", file=sys.stderr)
            b = {"state": "admitting"}
        idle = not q.sent and b["state"] != "admitting" and not _still_settling(app, q)
        if idle and b["state"] in ("done", "cancelled", "needs_confirmation", "needs_sizing"):
            if b["state"] in ("done", "cancelled"):
                try:
                    q.backend.close()
                except Exception:  # noqa: BLE001
                    pass
            return
        q.wake.clear()
        try:
            await asyncio.wait_for(q.wake.wait(), timeout=TICK_S if q.sent else IDLE_TICK_S)
        except TimeoutError:
            pass


def _still_settling(app: AppCtx, q: Queue) -> bool:
    """Something of the batch may still settle without this process's futures — a row in flight it did not send (a
    restart), a submit of unknown fate — or the reaped block's user endpoint is still watched: the loop keeps going."""
    if q.backend.facts().watching:
        return True
    try:
        led = ledger_session.ledger_of(app)
        c = _counts(led, q.id)
        holding = bool(facility_caps(app).personal_route and led.unknown_holding(q.id))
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
    q = app.batches.get(bid)
    if q is None:
        return 0
    if deadline is None:
        async with q.passing:
            return await _tick(app, bid, q, None)
    try:
        await asyncio.wait_for(q.passing.acquire(),
                               timeout=max(0.0, min(lock_wait_s, deadline - time.monotonic())))
    except TimeoutError:
        raise PassBusy(bid) from None
    try:
        return await _tick(app, bid, q, deadline)
    finally:
        q.passing.release()


_BUSY_NOTE = (" A pass of this batch's background loop is still running (a block being confirmed, or a slow lookup), "
              "so this answer is the ledger's view as of now.")


def _room(deadline: float | None, need_s: float) -> bool:
    return deadline is None or deadline - time.monotonic() >= need_s


async def _no_login(app: AppCtx) -> bool:
    """No Globus login is stored (`login_flow.login_required`, a local read; no flow: no gating)."""
    return app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required)


async def _tick(app: AppCtx, bid: str, q: Queue, deadline: float | None = None) -> int:
    led = ledger_session.ledger_of(app)
    if not led.heartbeat(bid, ledger_session.owner_of(app)):
        live_work.let_go(app, bid)   # another process took the lease: this one reads, never admits
        return 0
    b = led.batch(bid)
    if b.get("cancel_requested"):
        await _apply_cancel(app, q, str(b["cancel_requested"]), deadline=deadline)
    _collect(app, q)
    if _room(deadline, 20):
        await _rest_pull(app, q)
        await _reconcile_unsent(app, q)
        await _reconcile(app, q)
    _presume(app, q)
    if _room(deadline, 40):
        await _look(app, q)
    if deadline is None and await _no_login(app):
        # the background loop's, with no Globus login stored (it left while the batch ran): its next block and its
        # block check would reach Globus, and a login armed from here would open a browser with nobody asking — the
        # batch pauses instead, saying how to go on (what is out is still collected above)
        if led.batch(bid)["state"] == "admitting":
            pause(app, bid, "no Globus login is stored on this machine (it left while the batch ran): call "
                            "authenticate() and give the user its link, then resume the batch")
    elif deadline is None:   # the background loop's alone: a switch confirms a block and may take minutes
        await _maybe_switch(app, q)
        if (why := await q.backend.ready(app, q, led.batch(bid))) is not None:
            pause(app, bid, why.why)
    async with app.lock:
        n = _admit_locked(app, q)
    _maybe_done(app, q)
    q.backend.passed(app, q)
    q.wake.set()
    return n


def _admit_locked(app: AppCtx, q: Queue) -> int:
    """Admit what may go now (callers hold app.lock: a stop, a switch, a teardown cannot interleave)."""
    led = ledger_session.ledger_of(app)
    bid = q.id
    b = led.batch(bid)
    if b["state"] != "admitting":
        return 0
    room = q.backend.room(app, q, b)
    if room.record:
        led.update_batch(bid, **room.record)
        b = led.batch(bid)   # the rows sent below carry the record as it stands now: its env's arch included (SS3)
    q.waiting = room.why if isinstance(room, Wait) else None
    if isinstance(room, Pause):
        if room.sizing:
            pause_sizing(app, bid, room.why, proposal=room.proposal)
        else:
            pause(app, bid, room.why)
        return 0
    if isinstance(room, Wait):
        return 0
    if room.window != int(b["capacity"] or 0):
        led.update_batch(bid, capacity=room.window)
    row_engine.wrapper_code()   # read before a row is reserved: a missing file raises with nothing changed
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
    # refused slots its own window had room for: name the batches holding the block's, and the remedy
    q.held_by = _held_by_note(led, rows.holders, ssh=facility_caps(app).personal_route)
    if q.held_by and not _held(led.counts(bid)):
        q.waiting = q.held_by
    names = {"index"}
    for row in led.tasks(bid):
        r = json.loads(row["row_json"])
        names |= set(r) if isinstance(r, dict) else {"row"}
    session = session_shell.Session(str(b["session_id"] or "default"), app.scratch_root)
    sent = 0
    for t in rows:
        if _send(app, q, b, t.index, t.attempt, t.row, names, session, facts, slot=room.slot):
            sent += 1
    return sent


def pause_sizing(app: AppCtx, bid: str, reason: str, *, proposal: sz.Proposal | None = None) -> None:
    """Admission stops at needs_sizing: the rows' size is the user's to give (run_batch(batch_id=…, cores=…, …)); rows
    out run to their end. No spend is involved: the block stays the confirmed one — unless the batch already waited for
    the user's yes (paused, adopted after a restart): that is owed still (`needs_yes`). The size owed is the ledger's
    (`size_owed`), cleared only by a resize."""
    led = ledger_session.ledger_of(app)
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


def _held_by_note(led: Ledger, holders: dict[str, int], *, ssh: bool) -> str | None:
    """Which other batches hold the block's shared window while this batch is refused slots (`reserve`'s own count,
    `Reserved.holders`), and what frees them — never silently. A row in flight frees its slot as it settles, and
    cancel(abort) ends it; a row of unknown fate holds until evidence, which no cancel gives: on SSH, a stop or reap
    that retires its config once its user endpoint has exited (`SessionBlock.look`); on a facility endpoint only its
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


def _send(app: AppCtx, q: Queue, b: dict[str, Any], index: int, attempt: int, row: Any, names: set[str],
          session: session_shell.Session, facts: SliceFacts, *, slot: row_engine.Slot | None = None) -> bool:
    led = ledger_session.ledger_of(app)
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
    try:
        sent = q.backend.send(app, q, (RowRef(bid, index, attempt),), script, _key(index, attempt))
    except Exception as exc:  # noqa: BLE001 - it was never sent (`RowBackend.send`)
        led.settle(bid, index, attempt, "backlog", only_from=("in_flight",))
        print(f"hpc-bridge: batch {bid} row {index} was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
        return False
    q.sent[sent.key] = sent
    tid = getattr(sent.handle, "task_id", None)
    known: dict[str, Any] = {"task_id": str(tid)} if tid else {}
    led.settle(bid, index, attempt, "in_flight", only_from=("in_flight",), sent_job=facts.job,
               sent_uec=q.backend.config_hash(), **known)
    try:
        loop, wake = asyncio.get_running_loop(), q.wake
        sent.handle.add_done_callback(lambda _f: loop.call_soon_threadsafe(wake.set))
    except RuntimeError:
        pass
    c = _counts(led, bid)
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
    led = ledger_session.ledger_of(app)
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


def _key(index: int, attempt: int) -> str:
    """`Queue.sent`'s key for the task of one row's attempt."""
    return f"{index}.{attempt}"


def _out(q: Queue) -> set[tuple[int, int]]:
    """The rows' attempts this process holds a handle for."""
    return {(r.idx, r.attempt) for sent in q.sent.values() for r in sent.rows}


def _drop(app: AppCtx, q: Queue, sent: Sent) -> None:
    q.sent.pop(sent.key, None)
    q.backend.dropped(app, sent)


def _collect(app: AppCtx, q: Queue) -> None:
    led = ledger_session.ledger_of(app)
    for tg in q.backend.facts().groups:
        if tg not in q.groups:
            # on the record as soon as the service minted it: every runner's (reconciliation reads them all, and a
            # server that restarts too)
            led.add_task_group(q.id, tg)
            q.groups.add(tg)
    for sent in list(q.sent.values()):
        _bid, index, attempt = sent.rows[0]
        tid = getattr(sent.handle, "task_id", None)
        if tid:
            t = led.task(q.id, index)
            if t is not None and t.get("attempt") == attempt and not t.get("task_id"):
                led.set_task_id(q.id, index, attempt, str(tid))
        if not sent.handle.done():
            continue
        _drop(app, q, sent)
        if sent.handle.cancelled():
            led.settle(q.id, index, attempt, "backlog", only_from=("in_flight",))
            continue
        exc = sent.handle.exception()
        if exc is None:
            _settle_result(app, q, index, attempt, sent.handle.result(), sent)
            continue
        if not tid:   # the submit itself failed: the POST may still have reached the service (S4)
            led.settle(q.id, index, attempt, "submit_unknown", only_from=("in_flight",),
                       evidence=f"the submit failed: {f'{type(exc).__name__}: {exc}'[:300]}", unknown_since=_now(),
                       unheld=None)
            ledger_session.event(q.id, "batch.settle", index, attempt, "submit_unknown")
            continue
        failed = q.backend.failure(exc)
        if failed is None:   # the channel's failure, not the task's: `_rest_pull` finds its result, now
            q.last_recover = 0.0
            continue
        _settle_failure(app, q, index, attempt, failed.error or "", lost=failed.lost)


def _settle_failure(app: AppCtx, q: Queue, index: int, attempt: int, text: str, *, lost: bool) -> None:
    """The service said the task failed. `lost`: its word names a worker or a manager that died."""
    led = ledger_session.ledger_of(app)
    bid = q.id
    holding = list(HOLDING)
    if lost:
        if led.batch(bid)["idempotent"]:
            led.settle(bid, index, attempt, "backlog", only_from=holding,
                       evidence=f"retry on evidence: {text[:300]}")
            ledger_session.event(bid, "batch.settle", index, attempt, "retry")
        else:
            led.settle(bid, index, attempt, "lost", only_from=holding, settled_by="evidence: " + text[:200],
                       evidence=text[:1000])
            ledger_session.event(bid, "batch.settle", index, attempt, "lost")
        return
    led.settle(bid, index, attempt, "failed", only_from=holding, settled_by="result", tail=text[-4000:],
               evidence=text[:1000])
    ledger_session.event(bid, "batch.settle", index, attempt, "failed")


def _settle_result(app: AppCtx, q: Queue, index: int, attempt: int, res: Any, sent: Sent | None = None) -> None:
    """A row's result. `sent`: the task it answers, as this process sent it (None: pulled by REST, or after a restart —
    which block it ran on is not known here, so it vouches for none)."""
    led = ledger_session.ledger_of(app)
    bid = q.id
    holding = list(HOLDING)
    answer = q.backend.read(app, q, sent, res)
    if answer.refused is not None:   # it reached ANOTHER block than the one it went out on and ran nothing
        led.settle(bid, index, attempt, "backlog", only_from=holding, evidence=answer.refused)
        if answer.pause is not None:
            pause(app, bid, answer.pause.why)
        else:
            ledger_session.event(bid, "batch.settle", index, attempt, "backlog",
                                 reason="refused on a block it was not sent to")
        return
    rc, out, err = answer.shell or (None, "", "")
    if not answer.reports:
        led.settle(bid, index, attempt, "failed", only_from=holding, rc=rc, settled_by="result",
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
    ledger_session.event(bid, "batch.settle", index, attempt, state, rc=rep.rc, job_id=rep.job,
                         remaining_s=rep.remaining_s)
    if pilot_kill:
        _pilot_killed(app, q, index, b, rep)
    elif default_kill and "memory_gb" in json.loads(b.get("sizing_defaulted") or "[]"):
        _default_memory_killed(app, q, index, b, rep)   # the batch's memory is still a default: ask for a size


def _slot_busy(app: AppCtx, q: Queue, index: int, attempt: int) -> None:
    """The row found no free slot on its node and ran nothing: back to the backlog, after a backoff that grows with the
    block's busy streak (never a spin); the third in a row pauses the batch, saying why — a slot the server does not
    know of is held (a row an earlier server left, a process left running)."""
    led = ledger_session.ledger_of(app)
    bid = q.id
    q.busy_streak += 1
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
               evidence="no free slot on its node within the claim wait: it ran nothing",
               not_before=_now() + SLOT_BUSY_BACKOFF_S * q.busy_streak)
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
    led = ledger_session.ledger_of(app)
    bid = q.id
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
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
    ledger_session.ledger_of(app).update_batch(bid, **record)
    pause(app, bid, words)


def _lock_dir_refused(app: AppCtx, q: Queue, index: int, attempt: int, rep: row_engine.TaskReport) -> None:
    """The row's node refused its slot lock directory (`why: lock_dir`: it could not be made — a full or read-only
    /tmp — or it is not this user's private one): it ran nothing, so it goes back to the backlog, never failed; and the
    batch pauses naming the directory and the cause, as a busy slot's pause does — every row sent to that node would be
    refused the same way until someone fixes it (review R2-C). The same for a node whose TMPDIR cannot hold the row's
    output pipes (`why: tmpdir`: a `mktemp -d` or `mkfifo` that failed — review round 2)."""
    led = ledger_session.ledger_of(app)
    bid = q.id
    what = "its output pipes in the node's TMPDIR" if rep.why == "tmpdir" else "its node's slot lock directory"
    led.settle(bid, index, attempt, "backlog", only_from=list(HOLDING),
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
    led = ledger_session.ledger_of(app)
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


def _maybe_done(app: AppCtx, q: Queue) -> None:
    led = ledger_session.ledger_of(app)
    c = _counts(led, q.id)
    if c.get("backlog", 0) == 0 and _held(c) == 0 and not q.sent:
        b = led.batch(q.id)
        if b["state"] not in ("done", "cancelled"):
            if b.get("pilot") and not b.get("proposal"):   # a pilot of every row: its size, on the done answer
                _pilot_done_proposal(app, q, b)
            led.update_batch(q.id, state="done", pause_reason=None)
            led.event(q.id, "batch.done", c)


def lookup_client(app: AppCtx, q: Queue | None = None) -> Any:
    own = getattr(q.backend, "runner", None) if q is not None else None
    for r in (own, *(getattr(app.shapes.get(n), "runner", None) for n in ("login", "compute"))):
        client = getattr(r, "task_client", lambda: None)() if r is not None else None
        if client is not None:
            return client
    return None


async def _rest_pull(app: AppCtx, q: Queue) -> None:
    """Rows in flight whose future this process does not hold (a restart): pulled by REST, results first."""
    led = ledger_session.ledger_of(app)
    held = {i for i, _a in _out(q)}
    rows = [t for t in led.tasks(q.id, states=HOLDING) if t.get("task_id") and t["idx"] not in held]
    if not rows or (q.last_recover and _now() - q.last_recover < REST_EVERY_S):
        return
    client = lookup_client(app, q)
    if client is None:
        return
    q.last_recover = _now()
    try:
        got = await asyncio.to_thread(row_engine.collect_rest, client, [str(t["task_id"]) for t in rows])
    except Exception as exc:  # noqa: BLE001 - the service unreachable: try again next pass
        print(f"hpc-bridge: batch {q.id}: REST pull failed ({exc})", file=sys.stderr)
        return
    for t in rows:
        r = got.get(str(t["task_id"]))
        if r is None or r.state == "pending":
            continue
        if r.state == "failed":
            _settle_failure(app, q, int(t["idx"]), int(t["attempt"]), r.error,
                            lost=bool(runner.LOST_WORKER.search(r.error)))
        else:
            _settle_result(app, q, int(t["idx"]), int(t["attempt"]), r.result)


async def collect_now(app: AppCtx, bid: str) -> None:
    """What came back of a batch this process runs, into the ledger (`task_polls.Collect`: poll_task by a row's id)."""
    q = app.batches.get(bid)
    if q is not None:
        _collect(app, q)
        await _rest_pull(app, q)


async def _reconcile_unsent(app: AppCtx, q: Queue) -> None:
    """After a restart: a row the dead server admitted whose task id it never recorded (it died between its queueing and
    the service's answer). The batch's task group says what was sent: a task in it the ledger does not know, once it
    answers, settles the row its HPCB_RESULT names; while one is still pending nothing is decided; once every task of
    the recorded groups is accounted for, an idempotent row still without one goes back to the backlog. A
    non-idempotent one never does on absence alone, as `_reconcile` rules (code review C4): a runner rebuilt before the
    server died mints a group at its first submit, recorded only at its next pass, so the row's task may be in a group
    no record names. Its fate cannot be learnt — no task id to pull, no group naming it — so it is settled lost, saying
    so: kept in flight it was presumed lost, held its slot, and the batch never finished (code review, round 2)."""
    if not q.adopted:
        return
    led = ledger_session.ledger_of(app)
    mine = _out(q)   # this process's own sends: their ids come with the service's answer
    unsent = [t for t in led.tasks(q.id, states=("in_flight",))
              if not t.get("task_id") and (int(t["idx"]), int(t["attempt"])) not in mine]
    groups = led.task_groups(q.id)
    client = lookup_client(app, q)
    # no group on the record (the server died before the service's first answer): nothing can be reconciled — those
    # rows are presumed in time instead (`_presume`)
    if not unsent or not groups or client is None or (q.last_unsent and _now() - q.last_unsent < REST_EVERY_S):
        return
    q.last_unsent = _now()
    ids = await row_engine.group_tasks(client, q.id, groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for t in led.tasks(q.id) if t.get("task_id")}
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
        row = led.task(q.id, rep.index)
        if row is not None and row["state"] == "in_flight" and int(row["attempt"]) == rep.attempt:
            led.set_task_id(q.id, rep.index, rep.attempt, tid)
            _settle_result(app, q, rep.index, rep.attempt, res.result)
    if pending:
        return
    idempotent = bool(led.batch(q.id)["idempotent"])
    for t in led.tasks(q.id, states=("in_flight",)):
        if t.get("task_id") or (int(t["idx"]), int(t["attempt"])) in mine:
            continue
        if idempotent:
            led.settle(q.id, int(t["idx"]), int(t["attempt"]), "backlog", only_from=("in_flight",),
                       evidence="never sent, as far as the record can tell: the server that queued it died first, and "
                                "its recorded task groups list nothing for it; sent again (idempotent)")
            ledger_session.event(q.id, "batch.settle", int(t["idx"]), int(t["attempt"]), "never_sent")
            continue
        why = ("its fate is unknown: the server that sent it died before recording its task, and the recorded task "
               "groups list nothing for it — it may have run in a group no record names. Not sent again: the batch is "
               "not idempotent")
        led.settle(q.id, int(t["idx"]), int(t["attempt"]), "lost", only_from=("in_flight",),
                   settled_by=f"evidence: {why}", evidence=why)
        ledger_session.event(q.id, "batch.settle", int(t["idx"]), int(t["attempt"]), "lost")


async def _reconcile(app: AppCtx, q: Queue) -> None:
    """submit_unknown rows: the batch's task group, asked for every task in it. A task the ledger does not know is
    pulled and, once it has a result, settles the row its HPCB_RESULT names; while one is still pending, nothing is
    sent again. With none left, an idempotent row goes back to the backlog (a new attempt); a non-idempotent one
    never does — it keeps its slot until the user cancels."""
    led = ledger_session.ledger_of(app)
    unknown = led.tasks(q.id, states=("submit_unknown",))
    if not unknown:
        return
    groups = led.task_groups(q.id)
    client = lookup_client(app, q)
    if not groups or client is None:
        return
    ids = await row_engine.group_tasks(client, q.id, groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for t in led.tasks(q.id) if t.get("task_id")}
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
            row = led.task(q.id, rep.index)
            if row is not None and row["state"] == "submit_unknown" and int(row["attempt"]) == rep.attempt:
                led.settle(q.id, rep.index, rep.attempt, "submit_unknown", task_id=tid,
                           unheld="its copy's result came back (the batch's task group)")
                _settle_result(app, q, rep.index, rep.attempt, res.result)
    if pending or not led.batch(q.id)["idempotent"]:
        return   # a non-idempotent row is never sent again, nor called lost on absence: the failed POST may have
        # queued its task in a group of its own, which no runner ever learnt
    for t in led.tasks(q.id, states=("submit_unknown",)):
        # idempotent: sent again. Its first copy may still be queued in a group we never learnt, so the row keeps
        # holding the stop (`unknown_since`) until evidence clears it
        led.settle(q.id, int(t["idx"]), int(t["attempt"]), "backlog", only_from=("submit_unknown",),
                   evidence="reconciled: no task of ours in the batch's known task groups answers for it; sent again "
                            "(idempotent)")


def _presume(app: AppCtx, q: Queue) -> None:
    """A task out past its clock (block evidence + task_walltime_s + the grace) is presumed lost — never retried, it
    only unblocks a stop or a cancel; a later result still wins. On a MEP every row out (no evidence channel exists
    there); on SSH only a row this process holds no future for (a dead server sent it: its evidence may never come).
    Never a submit of unknown fate: its task may be queued where no clock of ours can see it (`Verdict.unheld`). The
    block evidence is this process's, else the ledger's (a block seen before the restart: any admission needed one).

    Its slot (Ledger.reserve): on SSH it follows the server that SENT it — held while that sender runs and the row was
    sent to the block in front; a gone sender's row, past task_walltime_s + HOLD_MARGIN_S since its admission, holds
    nothing (its wrapper has ended), whoever holds the lease now. On a facility endpoint it holds its slot for the
    batch's own window whoever sent it, as before the sender was recorded: a late delivery there can still run."""
    led = ledger_session.ledger_of(app)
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
                                                          "was seen; it keeps its slot and is never retried")
            ledger_session.event(q.id, "batch.settle", int(t["idx"]), int(t["attempt"]), "presumed_lost")


async def _look(app: AppCtx, q: Queue) -> None:
    """What the slice's own evidence says of the rows out, each verdict settled as it comes."""
    async for v in q.backend.look(app, q, ledger_session.ledger_of(app).batch(q.id)):
        _settle_verdict(app, q, v)


def _settle_verdict(app: AppCtx, q: Queue, v: Verdict) -> None:
    """Rows with no result that never will have one: sent again where the batch is idempotent, else lost. Rows of
    unknown fate whose block ended keep their state and hold a stop no longer (`v.unheld`)."""
    led = ledger_session.ledger_of(app)
    idempotent = bool(led.batch(q.id)["idempotent"])
    for row in v.rows:
        if v.unheld:
            state = str((led.task(q.id, row.idx) or {}).get("state") or "submit_unknown")
            led.settle(q.id, row.idx, row.attempt, state, unheld=v.why)
            ledger_session.event(q.id, "batch.unheld", row.idx, row.attempt, state, reason=v.why)
            continue
        for sent in [x for x in q.sent.values() if row in x.rows]:
            _drop(app, q, sent)
        if idempotent:
            led.settle(q.id, row.idx, row.attempt, "backlog", only_from=list(HOLDING),
                       evidence=f"retry on evidence: {v.why}")
        else:
            led.settle(q.id, row.idx, row.attempt, "lost", only_from=list(HOLDING), settled_by=f"evidence: {v.why}",
                       evidence=v.why)
        ledger_session.event(q.id, "batch.settle", row.idx, row.attempt, "lost", reason=v.why)
    if v.pause is not None and led.batch(q.id)["state"] in PAUSABLE_STATES:
        pause(app, q.id, v.pause.why)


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


def _measure(app: AppCtx, q: Queue | None) -> sz.BlockMeasure | None:
    """The block as measured, for an answer: the batch's own, else (another server runs it) the session's."""
    return q.backend.measure(app) if q is not None else session_block.measure_of(app, app.shapes.get("compute"))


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


def _status_of(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50) -> BatchStatus:
    led = ledger_session.ledger_of(app)
    b = led.batch(bid)
    c = led.counts(bid)
    q = app.batches.get(bid)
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
    elif _held(c) == 0 and c.get("done", 0) + c.get("failed", 0) == 0 and q is not None and q.waiting:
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
    reason = gone or (b.get("pause_reason") if phase in ("needs_confirmation", "needs_sizing", "cancelled") else (
        q.waiting if q is not None and phase == "waiting" else None))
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
    text += _over_note(led, bid, b) + gpu_note(app, q, b)
    if phase == "done" and b.get("pilot") and (p := _proposal_of(b)) is not None:
        cores = f"{p.cores} CPU(s)" if p.cores is not None else "no CPU count (no row's CPU-seconds could be read)"
        text += (f" Its rows' use suggests {cores} and {p.memory_gb:g} GB per row (`proposal`; {p.concurrency} at once "
                 "on this block): a size for the next batch.")
    if owner:
        text += f" Another hpc-bridge server holds this batch ({owner}): this is a read of the ledger."
    if c.get("failed") and detail == "summary":
        text += f" status('{bid}', detail='failed') lists the failed rows with their exit codes."
    if q is not None and q.held_by and state == "admitting" and c.get("backlog", 0):
        text += q.held_by
    if q is not None and q.waiting and phase == "admitting" and c.get("backlog", 0) and not q.held_by:
        text += f" Not admitting now: {q.waiting}."
    text += _home_warning(b.get("results_dir"))
    return BatchStatus(
        batch_id=bid, phase=phase, tasks=total, chunk=int(b.get("chunk") or 1), capacity=int(b["capacity"] or 1),
        counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
        results=[task_result(t, b) for t in rows], offset=offset, next_offset=nxt,
        sizing=_sizing_of(app, q, b), proposal=_proposal_of(b),
        results_dir=row_engine.batch_dir(str(b["results_dir"]), bid) if b.get("results_dir") else None,
        blocks_seen=json.loads(b.get("blocks_seen") or "[]"), owner=owner, reason=reason, notice=text,
        env=env_mod.info_of_record(app, rec))
