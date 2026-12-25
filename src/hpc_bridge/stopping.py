"""Stopping: stop_endpoint and teardown_endpoint, from the question asked first to the release confirmed (split from
server.py, consolidation Stage 7)."""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import re
import sqlite3
import sys
import time
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any, Literal, NamedTuple, assert_never

from . import (
    bring_up,
    calls,
    commands,
    config,
    cost,
    counterpart_driver,
    earlier,
    footprint,
    governance,
    ledger_session,
    live_work,
    resources,
    sched_channel,
    sched_jobs,
    scheduler_ops,
    spend_view,
    stewards,
    swarm_sched,
    warmth,
    work_queue,
)
from .agents import IMPLICIT, Agent
from .block_runner import BlockDriver, Released
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    LeftBlock,
    SentCheck,
    ShapeRuntime,
    ask_preauth,
    call_words,
    facility_caps,
    facility_key,
    facility_meta,
    facility_ssh,
    facility_uep,
    scheduler_of,
)
from .facility.base import meta_of, ssh_of
from .ledger import LedgerBusy, LedgerError, NoLedgerHere
from .ledger import _busy as _ledger_busy
from .login import NO_LOGIN, LoginNeededError
from .models import (
    CancelResult,
    EndpointStatus,
    LoginFootprint,
)
from .notices.connect import _explain_provision_error, _needs_preauth_result
from .notices.earlier import _earlier_teardown_unbound, _earlier_unread_stop
from .notices.phrases import (
    _idle_window_text,
    _scheduler_cmds,
    _skipped_end,
    _wall_clock,
)
from .notices.stop import (
    _STOP_ONLINE,
    _check_pending_notice,
    _check_words,
    _failed_release_notice,
    _ledger_unread_notice,
    _newer_block_notice,
    _no_cancel_notice,
    _stop_down_notice,
)
from .sched_adapter import adapter_for
from .terms import (
    queue_word,
)
from .warmth import (
    _drop_all_shapes,
    _endpoint_gone,
    _left_block_state,
    _left_job,
    _left_spend_stopped,
)


async def _stop_mep(app: AppCtx, eid: str | None) -> EndpointStatus:
    """Stop on a facility-run multi-user endpoint: **draining-only, never 'down' — and NO cancel is issued**.

    We own neither the manager nor a login channel, and the Globus SDK offers no foreign-endpoint
    cancel (ComputeFuture.cancel is pre-run only; stop/delete_endpoint act on OUR registration). A block cancelling
    itself (a last task running `scancel $SLURM_JOB_ID`) was rejected (#178): the task stays outstanding until the
    manager notices the worker is gone, so parsl starts a replacement block, which then idles out its window — and it
    could kill a sibling session's block. So the honest thing (#24, #178) is: stop submitting, drop the shape so no
    further work lands on the block, and SAY what is left billing — the block's scheduler job (resolved in this
    locked step, before the shape goes: `warmth._leave_block`), the latest it can bill until, and the user's own
    command to end it now — remembering it (`app.left_blocks`) so a second stop, or a stop after a reconnect, still
    names it. `draining` here is TERMINAL: re-polling stop will never yield `down`. `eid` None: nothing is bound any
    more (a detach), but blocks it left may still bill.

    A steward in the block (hpc_bridge.stewards; vault Planned/Stewards.md §9, step 5) is the one cancel there is:
    with stewards on, once nothing of ours can still be queued on the block's user endpoint (`_facility_drained`: a
    queued task makes a replacement block, A4), `end()` goes to its current steward — off the lock, after the shape is
    dropped, within stewards.STOP_READ_S + STOP_END_S. An `end()` accepted is the block's own cancel (on Slurm a plain
    scancel kills at once, so its answer is the first-hand word): the answer names that block as cancelled by its
    steward, in place of the user's own command, and only that block. The answer stays `draining`, never `down` (§13
    Q4: what a steward says never closes anything). No steward, or no drain: the answer of today, word for word."""
    refs: list[str] = []
    async with app.lock:  # look and drop in ONE step: no dispatch can be counted in between
        lost, current = "", None
        work_queue.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
        if eid is not None:
            if busy := calls._busy_block_refusal(app, eid):  # our work holds the block, and nothing here can end it
                return busy
            live_work.retire_all(app, app.shapes.get(DEFAULT_SHAPE), "stop_endpoint left this block to drain")
            lost = calls._lost_note(app, op="stop")
            rt = app.shapes.get(DEFAULT_SHAPE)
            current = warmth._leave_block(app, DEFAULT_SHAPE, rt, how="stop") if rt is not None else None
            if app.stewards and rt is not None and _facility_drained(app, eid, current, lost):
                ref = stewards.facility_box(app, eid, rt.user_endpoint_config)
                refs += [ref] if ref is not None else []
            # marked before the lock goes: a confirmation while end() is out takes another key (another user
            # endpoint), so no check of it is ever answered by the block being ended (stewards.facility_reattach)
            stewards.mark_ending(app, refs)
            warmth._drop_compute_shape_locked(app)  # its spend stays in the session total (app.released_spend)
            app.compute_stops += 1
        out = _mep_stop_answer(app, eid, current, lost)
    if not refs:
        return out
    ended: dict[str, tuple[str, float]] = {}
    try:
        ended = await stewards.end_facility(app, refs, budget_s=stewards.STOP_READ_S + stewards.STOP_END_S)
    finally:
        stewards.ended_marks(app, refs, accepted=bool(ended))
    if not ended:
        return out
    async with app.lock:
        return _mep_stop_answer(app, eid, current, lost, ended=ended)


def _mep_stop_answer(app: AppCtx, eid: str | None, current: LeftBlock | None, lost: str, *,
                     ended: dict[str, tuple[str, float]] | None = None) -> EndpointStatus:
    """`_stop_mep`'s answer (`draining`, final): what is left billing, and — `ended` — the jobs a steward's `end()` was
    accepted for. Callers hold app.lock."""
    out = _left_blocks_status(app, eid, current, lost, op="stop", ended=ended)
    if (unknown_batch := live_work.unknown_note(app)) is not None:  # a batch submit the service may have queued
        out.notice = f"{out.notice or ''} Also: {unknown_batch}.".strip()
    return out


def _facility_drained(app: AppCtx, eid: str, current: LeftBlock | None, lost: str) -> bool:
    """Nothing of ours can still be queued on the facility block this stop leaves, by what this process knows (our own
    work on it refused the stop before this): the block left is a block (not a check of ours still queued, not a submit
    that may have queued a job, #212), with no check of ours queued beside it, nor beside any block left earlier on the
    endpoint; no task presumed lost (`lost`: one may only be queued); no batch submit of unknown fate; and the block's
    lay-down task answered (stewards.lay_down_done). The drain a steward's `end()` waits for: a queued task makes a
    replacement block within a minute (A4). Callers hold app.lock."""
    if current is None or current.kind != "block" or current.check_queued or current.held or lost:
        return False
    if live_work.unknown_note(app) is not None:
        return False
    if any(b.kind != "block" or b.check_queued or b.held for b in warmth._prune_left(app) if b.endpoint_id == eid):
        return False
    return stewards.lay_down_done(app, eid, current.job)


def _left_blocks_here(app: AppCtx, eid: str | None, current: LeftBlock | None) -> list[LeftBlock]:
    """The blocks a facility stop or detach reports: this call's own first, then the ones earlier stops, detaches,
    reconnects and switches left on the same endpoint (every one, with nothing bound), newest first — those that can
    still be running (`warmth._prune_left`)."""
    rest = [b for b in reversed(warmth._prune_left(app)) if b is not current and (eid is None or b.endpoint_id == eid)]
    return ([current] if current is not None else []) + rest


def _left_blocks_status(app: AppCtx, eid: str | None, current: LeftBlock | None, lost: str, *,
                        op: Literal["stop", "detach"],
                        ended: dict[str, tuple[str, float]] | None = None) -> EndpointStatus:
    """The answer of a facility-endpoint stop (`draining`, final) or detach (`down` — for OUR state only): no cancel was
    issued by hpc-bridge, and the notice and fields say what is left billing (#178) — `ended`: the jobs a steward's
    `end()` was accepted for, named so. Callers hold app.lock."""
    now = time.monotonic()
    blocks = _left_blocks_here(app, eid, current)
    return EndpointStatus(
        status="draining" if op == "stop" else "down",
        block_state=_left_block_state(blocks, now),  # its presumed state: never 'cold' while it may run
        endpoint_id=eid,
        block_job_id=_left_job(blocks, now),
        spend_stopped=_left_spend_stopped(blocks, now),
        notice=_no_cancel_notice(app, blocks, now, current=current, lost=lost, op=op, ended=ended),
    )


# A stop's ONE budget, under the 300 s a client gives a tool call (review r3; the branch's review rounds 2 and 3). Its
# steps run in order — the ask's reads, the swarms and campaigns it ends or keeps, our Jobs-mode jobs, the block
# release, the read after it — each within the budget, and each later step keeps a share no earlier one can take
# (`_stop_by`). Round 2: the ask's reads had run outside it. Round 3: a slow campaign abort had used the time the
# Jobs-mode step read and cancelled in, so the job's scancel was never sent, and the swarms' and campaigns' ends had
# no bound at all. Round 4: a stop with nothing bound counted its budget from before its setup (STOP_COLD_SETUP_S).
# What a step did not reach in time is named as not ended, with how to end it (never `down`).
STOP_BUDGET_S = 280.0
STOP_PRE_S = 60.0             # the ask's reads, from the stop's start
STOP_JOBS_S = 60.0            # the Jobs-mode step, from its own start: its reads, an adoption, the cancel…
STOP_JOBS_SHARE_S = 40.0      # …of which it keeps at least this, whatever the swarms and campaigns took before it
STOP_RELEASE_SHARE_S = 60.0   # the block release keeps at least this (and takes at most config.STOP_CALL_BUDGET_S)
STOP_AFTER_SHARE_S = 20.0     # the read after the release keeps at least this…
STOP_AFTER_S = 40.0           # …and takes at most this
# A stop with nothing bound: the session's lock, then every recorded endpoint's setup (its facility, its login, a read
# of another machine's records) side by side, at most this from its start — its budget starts after it
# (earlier.stop_cold), so the call ends within this plus STOP_BUDGET_S, under the client's 300 s
STOP_COLD_SETUP_S = 15.0
_STOP_STEPS = ("ends", "jobs", "release", "after")   # after the ask, in order


def _stop_by(t0: float, step: str) -> float:
    """When `step` of the stop that started at `t0` must be done: the end of its one budget, less the shares that the
    steps after it keep (`_STOP_STEPS`)."""
    shares = {"jobs": STOP_JOBS_SHARE_S, "release": STOP_RELEASE_SHARE_S, "after": STOP_AFTER_SHARE_S}
    return t0 + STOP_BUDGET_S - sum(shares[s] for s in _STOP_STEPS[_STOP_STEPS.index(step) + 1:])


def _swarm_question(app: AppCtx, rows: list[dict], op: str, agent: Agent) -> EndpointStatus:
    """A stop or teardown while a swarm's job can bill: it asks and changes nothing (swarm phase 3, D15), naming each
    swarm's facility, and a swarm that is not the caller's (`swarm_sched.callers`) as another session's."""
    named = ", ".join(f"{r['id']} (job {(_swarm_native(app, r) or 'being submitted')} on {r.get('facility')}"
                      + ("" if swarm_sched.callers(agent, r) else
                         f"; another hpc-bridge session's, coordinator {swarm_sched._coordinator(r) or '?'}") + ")"
                      for r in rows)
    keep = ("keeps it running to its deadline (draining, never down)" if op == "stop" else
            "tears the endpoint down and leaves the swarm's job running with no lifecycle channel from here: only its "
            "counterparts' end() and their dead-man switch end it, at the latest its walltime")
    mine = [r["id"] for r in rows if agent.name and swarm_sched._coordinator(r) == agent.name]   # cancel_swarm's gate
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                        swarms=[swarm_sched.info_of(r) for r in rows], notice=(
        f"{op}_endpoint needs the user's choice first: a swarm's job can still bill — {named}. Ask the user, then call "
        f"{op}_endpoint(swarms=\"cancel\") to end it (qdel of its job; down only once the scheduler lists it no more) "
        f"or {op}_endpoint(swarms=\"keep\"), which {keep}. "
        + "".join(f"As its coordinator you can also end {s} alone: cancel(\"{s}\"). " for s in mine)
        + "Nothing was changed."))
    st._asks = ("swarms",)
    return st


def _swarm_native(app: AppCtx, row: dict) -> str | None:
    led = ledger_session.ledger_of(app)
    j = led.job(row["job_id"]) if row.get("job_id") and row["job_id"] != "submitting" else None
    return str(j["native_id"]) if j and j.get("native_id") else None


async def _swarms_for_stop(app: AppCtx, swarms: str | None, op: str, agent: Agent, *, rows: list[dict] | None = None,
                           deadline: float | None = None, act: _Act | None = None
                           ) -> tuple[EndpointStatus | None, list[dict], list[dict], list[dict]]:
    """(the question to answer, or None; the swarms kept; the swarms cancelled; the swarms it did not reach) for a stop
    or teardown: the swarms on the endpoint it stops and the caller's own (`swarm_sched.for_stop`), never another
    session's elsewhere — or `rows`, the cold stop's (`_cold_swarms`). `deadline`: a stop's for its swarms (`_stop_by`:
    one whose end is not done by then is not reached — the branch's review round 3: the ends had no bound), or a
    teardown's one deadline for what it does before its claim (its read until each job is gone stops there: the answer
    says what is still listed, `_after_swarms`). `act`: a teardown's, which ends no further swarm once the session was
    re-bound — those are not reached, and its refusal names them (`_teardown_rebound`; review round 3)."""
    rows = swarm_sched.for_stop(app, agent) if rows is None else rows
    if not rows:
        return None, [], [], []
    if swarms not in ("cancel", "keep"):
        return _swarm_question(app, rows, op, agent), [], [], []
    if swarms == "keep":
        return None, rows, [], []
    ended: list[dict] = []
    short: list[dict] = []
    why = f"{op}_endpoint(swarms=\"cancel\")"
    for r in rows:   # a teardown reads until each job is gone (bounded): once deleted, its endpoint reads nothing
        if act is not None and act.moved(app):
            short.append(r)   # re-bound meanwhile: the teardown does nothing more (`_teardown_rebound`)
            continue
        if op == "teardown":
            ended.append(r)
            room = None if deadline is None else max(0.5, deadline - time.monotonic())
            try:
                await asyncio.wait_for(swarm_sched.until_gone(app, r["id"], why), room)
            except TimeoutError:
                pass   # still listed: said so (`_after_swarms`)
            continue
        room = None if deadline is None else deadline - time.monotonic()
        try:
            if room is not None and room <= 0.5:
                raise TimeoutError
            await asyncio.wait_for(swarm_sched.end_job(app, r["id"], why), room)
        except TimeoutError:
            short.append(r)   # not ended in the stop's time: named so (`_after_swarms`)
            continue
        ended.append(r)
    return None, [], ended, short


def _short_swarms(rows: list[dict], agent: Agent, why: str) -> str:
    """The words for swarms a stop or teardown did not end (`why`), each with how it ends."""
    ends = [f'cancel("{r["id"]}")' for r in rows if agent.name and swarm_sched._coordinator(r) == agent.name]
    return (f"Not ended: swarm(s) {', '.join(r['id'] for r in rows)} — {why}; each can still bill: "
            + (f"{' or '.join(ends)} (as its coordinator) or " if ends else "")
            + 'stop_endpoint(swarms="cancel") ends it.')


def _qdel_owed(row: dict, native: str) -> str:
    """The words for a swarm a stop or teardown asked to end whose qdel the scheduler did not take — it failed, or no
    answer of it came back (`swarm_sched.after_end` left it owed; PR #414's review round 1: the answer had said
    "ended"): in the scheduler's own words where this process's last try had them (`swarm_sched.QDEL_SAID`)."""
    q = f"`{adapter_for(swarm_sched._terms(row).scheduler).cancel} {native}`"
    said = swarm_sched.QDEL_SAID.get(row["id"]) or (f"{q} was not taken by the scheduler (it failed, or no answer of "
                                                   "it came back)")
    return (f"Not ended: swarm {row['id']} — {said}, so its job can still bill. hpc-bridge sends it on its next look "
            f"while its endpoint can be reached; else run {q} on the facility. ")


def _submit_undecided(row: dict) -> str:
    """The words for a swarm a stop or teardown asked to end whose submit is not decided yet (`job_id` "submitting":
    no job id has come back from its qsub — its task still on its way, held by Globus Compute's rate limit, or its
    answer lost): no qdel can go without its job's id; the loop reads its qsub's answer when it comes
    (`swarm_sched.settle_claim`), or finds a job of its name (`sweep`), and ends it by its id (PR #414's review round
    2: it had said a qdel "was not taken" when none was sent; round 3: never "its answer was lost" of a task on its
    way). In the scheduler's own commands: sbatch and scancel on Slurm (round 4, W1)."""
    name = f"hpcb-{row['id']}"
    ad = adapter_for(swarm_sched._terms(row).scheduler)
    match ad.name:
        case "pbs":
            look = f"`qselect -N {name}`"
        case "slurm":
            look = f"`squeue -h -n {name} -o %i`"
        case _:
            assert_never(ad.name)
    sub, kill = ad.submit, ad.cancel
    return (f"Not ended: swarm {row['id']} — its submit is not decided yet (no job id has come back from its {sub}: "
            f"still on its way, or lost), so a job of it may be queued or running, billing; no {kill} can be sent "
            f"without its id. hpc-bridge reads its {sub}'s answer, or looks for a job named `{name}`, on each look and "
            f"ends it by its id while its endpoint can be reached; else look that name up on the facility ({look}) and "
            f"`{kill}` what it lists. ")


def _after_swarms(app: AppCtx, st: EndpointStatus, kept: list[dict], cancelled: list[dict],
                  short: list[dict] | None = None, agent: Agent = IMPLICIT) -> EndpointStatus:
    led = ledger_session.ledger_of(app)

    def named(rows: list[dict]) -> list:   # these swarms, and any the answer already names (a refusal's not reached)
        ids = {r["id"] for r in rows}
        return [swarm_sched.info_of(r) for r in rows] + [s for s in st.swarms if s.swarm_id not in ids]

    if kept:
        st.swarms = named(kept)
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        st.notice = (f"Kept running, as asked: swarm(s) {', '.join(r['id'] for r in kept)} — its job bills on to its "
                     "deadline; end it with cancel(\"swm-…\"). " + (st.notice or ""))
    if cancelled:
        rows = [led.swarm(r["id"]) or r for r in cancelled]
        st.swarms = named(rows)
        # never "ended": a submit still undecided (no job id to qdel), or a qdel the scheduler did not take (it
        # failed, or no answer of it came back: still owed)
        not_ended: dict[str, str] = {}
        for r in (r for r in rows if r["state"] != "closed"):
            nid = _swarm_native(app, r)
            if nid is None:
                not_ended[r["id"]] = _submit_undecided(r)
            elif r.get("stop") == "qdel_due":
                not_ended[r["id"]] = _qdel_owed(r, nid)
        sent = [r for r in rows if r["id"] not in not_ended]
        left = [r["id"] for r in sent if r["state"] != "closed"]   # listed after the qdel, or its listing unread
        if (not_ended or left) and st.status == "down":
            st.status, st.spend_stopped = "draining", None
        said = ((f"Swarm(s) {', '.join(r['id'] for r in sent)} ended (qdel of the job)"
                 + (f"; still listed, or not read yet: {', '.join(left)} — call again to confirm. " if left else ". "))
                if sent else "")
        st.notice = said + "".join(not_ended.values()) + (st.notice or "")
    if short:   # not reached in the stop's time: named, never down (the branch's review round 3)
        rows = [led.swarm(r["id"]) or r for r in short]
        st.swarms = named(rows)
        if st.status == "down":
            st.status = "draining"
        st.spend_stopped = False
        st.notice = (_short_swarms(rows, agent, "the stop's time ran out before its end was done") + " "
                     + (st.notice or ""))
    return st


def _after_waiting(st: EndpointStatus, rows: list[dict], agent: Agent, op: str) -> EndpointStatus:
    """The stop's or teardown's answer with the swarms it closed that had no job yet (`swarm_sched.close_waiting`):
    named first — the caller's own as its own — and listed in `swarms`. Nothing of them billed, so the status stands."""
    if not rows:
        return st
    ids = {r["id"] for r in rows}
    st.swarms = [swarm_sched.info_of(r) for r in rows] + [s for s in (st.swarms or []) if s.swarm_id not in ids]
    st.notice = f"{swarm_sched.closed_waiting_words(rows, agent, op)} {st.notice or ''}".strip()
    return st


# The kinds of billing work a stop and a teardown ask about, in the tools' argument order, and what each answer can be:
# THE one list of them (every reader of a kind goes through `_stop_question`). A teardown ends a campaign's pool with
# the endpoint, so it takes only "cancel" for it (it asks again on anything else; stop_endpoint is what keeps one) —
# except where every campaign it asks about is tied to no endpoint: `_takes` then adds "keep". Our
# Jobs-mode jobs outlive the endpoint, so it asks jobs= as the stop does (the user's choice of 2026-12-06, option b):
# "cancel" ends them before the endpoint goes, "keep" leaves them billing
_TAKES: dict[str, dict[str, tuple[str, ...]]] = {
    "stop": {"jobs": ("cancel", "keep"), "campaigns": ("cancel", "keep"), "swarms": ("cancel", "keep")},
    "teardown": {"jobs": ("cancel", "keep"), "campaigns": ("cancel",), "swarms": ("cancel", "keep")},
}


def _takes(op: str, camps: list[dict]) -> dict[str, tuple[str, ...]]:
    """`_TAKES` of a call that asks about these campaigns: a teardown takes "keep" for them too where their blocks
    outlive the endpoint (`work_queue.outlive_endpoint`)."""
    keeps = op == "teardown" and work_queue.outlive_endpoint(camps)
    return {**_TAKES[op], "campaigns": _ANSWERS} if keeps else _TAKES[op]


def _takes_now(app: AppCtx, op: str) -> dict[str, tuple[str, ...]]:
    """`_takes`, of the campaigns the ledger holds now."""
    try:
        return _takes(op, work_queue.split_ends(app, work_queue.live_campaigns(app))[0])
    except (LedgerError, sqlite3.Error):   # the question was read before it: worded with what every call takes
        return _TAKES[op]


_KIND_WORDS = {"jobs": "Jobs-mode jobs", "campaigns": "campaigns", "swarms": "swarms"}
_ANSWERS = ("cancel", "keep")   # every answer either call is given; one a call cannot take is asked again (`_TAKES`)


def _bad_answer(app: AppCtx, op: str, given: dict[str, str | None]) -> EndpointStatus | None:
    """An answer that is neither "cancel" nor "keep", refused by name before anything is read or changed."""
    for kind in _TAKES[op]:
        if (answer := given.get(kind)) not in (None, *_ANSWERS):
            return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                                  notice=f"{kind} must be \"cancel\" or \"keep\", not {answer!r}. Nothing was done.")
    return None


_ONE_CALL = re.compile(r"\b(stop|teardown)_endpoint\(((?:jobs|campaigns|swarms)=(?:\"[a-z]+\"|…))\)")


def _answers_only(words: str, op: str) -> str:
    """A merged question's words with each kind's own call of `op` (`stop_endpoint(jobs="cancel")`) as its answer alone
    (`jobs="cancel"`), so the one call they name is the whole call: an agent that sent the first call named went round
    forever, its other answers dropped (the branch's review round 1). The other tool's call (a teardown's "to keep
    them, stop_endpoint(campaigns=\"keep\")") stays as it is."""
    words = _ONE_CALL.sub(lambda m: m.group(2) if m.group(1) == op else m.group(0), words)
    return re.sub(r"\bthen call (?=(?:jobs|campaigns|swarms)=)", "then answer ", words)


def _whole_call(app: AppCtx, st: EndpointStatus, op: str, given: dict[str, str | None]) -> EndpointStatus:
    """A question that comes back once some answers were given, or that asks about more than one kind, ends naming the
    whole call, in the tool's argument order: every answer given that this call takes, filled in, and each it asks for,
    with the values this call can take (`_takes`). Answers are not kept between calls, and each kind's question names
    only its own argument: an agent that sends just that one is asked the others again, round and round (the 2026-12
    modelling review's verify, VP); one that sends an answer the call cannot take is asked it again (review round 1).
    One that asks about several kinds says so first: nothing is changed until every answer is in. Within it, each
    kind's own call is its answer alone (`_answers_only`): the whole call is the one call named."""
    if st.status != "needs_confirmation":
        return st
    takes = _takes_now(app, op)
    asks = [k for k in st._asks if given.get(k) not in takes.get(k, ())]
    have = {k: v for k, v in given.items() if v in takes.get(k, ()) and k not in asks}
    if not asks:
        return st
    if not (have or len(asks) > 1 or any(given.get(k) is not None for k in asks)):
        return st   # the question as it is names the one answer it needs
    args = [f'{k}="{have[k]}"' if k in have else f"{k}=…" if len(takes[k]) > 1 else f'{k}="{takes[k][0]}"'
            for k in takes if k in have or k in asks]
    each = ', each … "cancel" or "keep"' if any(len(takes[k]) > 1 for k in asks) else ""
    only = [k for k in asks if len(takes[k]) == 1]
    why = (f" A teardown takes only \"cancel\" for {' and '.join(only)}: it ends them with the endpoint (to keep them, "
           "stop_endpoint instead)." if only else "")
    kinds = [_KIND_WORDS[k] for k in takes if k in asks]
    lead = (f"This {op} asks about {', '.join(kinds[:-1])} and {kinds[-1]} at once, and nothing is changed until every "
            "answer is in. " if len(kinds) > 1 else "")
    st.notice = (f"{lead}{_answers_only(st.notice or '', op)} Answers are not kept between calls: once the user has "
                 f"chosen, send every answer in one call — {op}_endpoint({', '.join(args)}){each}.{why}").strip()
    return st


async def _stop_question(app: AppCtx, op: Literal["stop", "teardown"], given: dict[str, str | None],
                         agent: Agent = IMPLICIT, *, swarms: list[dict] | None = None,
                         deadline: float | None = None) -> EndpointStatus | None:
    """The ONE read-only ask a stop or a teardown makes before it changes anything (the stop-path redesign of
    2026-12-06; the modelling review's M4, as its skeptic corrected it): every kind of our billing work still live whose
    answer this call does not carry (`given`; an answer `op` cannot take counts as none: `_takes`), each in its own
    question's words — the swarms (`swarm_sched.for_stop`: the bound endpoint's and the caller's own; `swarms`: the
    cold stop's, which settles them itself), a campaign this server can end here, our Jobs-mode jobs
    (`_jobs_question`) — as ONE question (`earlier.questions`; `_whole_call` ends it with the one call that carries
    every answer), read from ONE list, the ledger's live rows (hpc_bridge.live_work), so no kind is forgotten. A
    compute block is no question of its own, a stop releases it whatever the answer: the question says so
    (`_with_block`). None: nothing asks, and the stop acts on what it was given. A stop had asked one
    kind per call and acted between its questions: a campaign aborted, then the jobs question saying "Nothing was
    changed" (finding D7). The kinds' questions are merged in the tool's argument order (`_TAKES`). `deadline`: the
    stop's, which its reads take from (`STOP_PRE_S`). Raises LedgerError when the ledger is there and could not be
    read: nothing is asked then, and nothing done (`_ledger_unread`)."""
    work = live_work.read(app)
    camps, _drained = work_queue.split_ends(app, work_queue.campaigns_here(app, work))
    takes = _takes(op, camps)
    open_ = {k for k in takes if given.get(k) not in takes[k]}
    qs: dict[str, EndpointStatus] = {}
    rows = swarm_sched.for_stop(app, agent, work) if swarms is None else swarms
    if "swarms" in open_ and rows:
        qs["swarms"] = _swarm_question(app, rows, op, agent)
    if "campaigns" in open_ and camps:
        qs["campaigns"] = work_queue.stop_question(app, camps, op=op)
    if "jobs" in open_ and (q := await _jobs_question(app, op, deadline=deadline)) is not None:
        qs["jobs"] = q
    return _with_block(app, op, earlier.questions([qs[k] for k in takes if k in qs])) if qs else None


def _with_block(app: AppCtx, op: Literal["stop", "teardown"], q: EndpointStatus) -> EndpointStatus:
    """The question `q` with the session's own compute block as it stands: it can bill too, and what the call does to
    it does not wait on any answer. (The questions had all said `cold`, with a block up.)"""
    state = calls._standing_block(app, DEFAULT_SHAPE)
    if state == "cold":
        return q
    q.block_state, q.block_job_id = state, calls._standing_job(app.shapes.get(DEFAULT_SHAPE))
    if facility_caps(app).can_cancel_blocks:
        job = f" (job {q.block_job_id})" if q.block_job_id else ""
        does = "the stop releases it" if op == "stop" else "it ends with the endpoint"
        q.notice = f"{q.notice or ''} The session's own compute block{job} can bill too: {does}, whatever the answers."
    return q


async def _jobs_question(app: AppCtx, op: Literal["stop", "teardown"], *,
                         deadline: float | None = None) -> EndpointStatus | None:
    """The ask's Jobs-mode part, read only (nothing adopted, nothing closed): our jobs that can still bill and the hand
    submits not yet accounted for — a stop's read fresh (one meter read: the question says what each can still bill), a
    teardown's the ledger's view, which awaits nothing before the teardown claims its endpoint (a read before the claim
    was a window a parallel connect_facility could retarget it in: #287's review round 1). A teardown asks only what it
    can end: this facility's jobs, or an approved hand submit still open, while a cancel from here reaches their
    scheduler (`sched_jobs.cancellable`) — another facility's, or any on a facility endpoint, it names and leaves
    billing (`sched_jobs.after_teardown`), with no choice to offer (the branch's review round 1). None: none can bill,
    there is no ledger (a single agent's stop never makes one), or the read failed — asked nothing then, and the stop's
    own read decides: `down` only when it reads nothing of ours billing; what it does read is kept and named, never
    ended unasked (`sched_jobs.after_stop`'s `late`; `sched_jobs.unconfirmed` and `sched_jobs.ledger_unreadable` when it
    cannot read either).
    A stop, too, offers a choice only for what a cancel from here reaches (the branch's review round 2: it offered
    jobs="cancel" for another facility's job, or any on a facility endpoint, and its answer looped on "again until
    down"): the rest is named in the question and after the stop, with how each ends. Its reads take from the stop's
    one `deadline`."""
    if ledger_session.ledger_if_any(app) is None:
        return None

    def room(cap: float) -> float:
        return cap if deadline is None else max(0.5, min(cap, deadline - time.monotonic()))

    hands: list = []
    try:
        if op == "teardown":
            live = await sched_jobs.billing_jobs(app, reconcile=False, fresh=False)
            n = sched_jobs.open_hands(app) if sched_jobs.reachable(app) else 0
            if sched_jobs.cancellable(app, live) or n:
                return sched_jobs.stop_question(app, live, op=op, open_hands=n)
            return None
        hands = await asyncio.wait_for(sched_jobs.hand_results(app, budget_s=min(20.0, room(20.0)), adopt=False),
                                       room(25.0))
        live = await asyncio.wait_for(sched_jobs.billing_jobs(app, reconcile=False), room(40.0))
    except Exception as exc:  # noqa: BLE001 - asked nothing: the stop's own read answers it
        print(f"hpc-bridge: the {op}'s ask could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return None
    if sched_jobs.cancellable(app, live) or any(res.pending or res.running for _h, res in hands):
        return sched_jobs.stop_question(app, live, hands, op=op)
    return None


@calls._fills_spend
@sched_channel.counts_call("stop_endpoint",
                           lambda exc, app, *_a, **_kw: _in_flight_status(app, exc, "Nothing was stopped"))
async def _stop_endpoint(app: AppCtx, jobs: str | None = None, campaigns: str | None = None,
                         swarms: str | None = None, agent: Agent = IMPLICIT, *,
                         then: Callable[[EndpointStatus], Awaitable[EndpointStatus]] | None = None) -> EndpointStatus:
    """stop_endpoint (`_stop_once`); a question it comes back with names the whole call (`_whole_call`). A step that
    reached Globus with no login stored (one that left during the stop) is answered as the stop's own check is. The
    whole call is counted in flight for the re-bind guard (sched_channel.counts_call): busy, nothing done, while a
    connect_facility or a teardown is under way or waiting. A ledger that is there but could not be read ends the stop
    where it was (`_ledger_unread`). `then`: what the tool reads after the stop, for its answer (core.ToolCall). Last,
    with nothing awaited after it: whether another call has the user's yes to a newer block
    (`_beside_a_newer_block`), and what can still bill of a campaign tied to no endpoint
    (`work_queue.beside_untied`, for the facility this stop is about: `_about`)."""
    stops, asked, about = app.compute_stops, app.blocks_asked, _about(app, "stop")
    try:
        st = await _stop_once(app, jobs, campaigns, swarms, agent=agent)
    except LoginNeededError:
        st = await _stop_without_login(app, app.state.endpoint_id)
    except (LedgerError, sqlite3.Error) as exc:
        st = _ledger_unread(app, "stop", exc)
    else:
        await stewards.close_ended(app, budget_s=calls.STEWARD_CLOSE_S)   # what the stop ended: its stewards' mailboxes
        st = _whole_call(app, st, "stop", {"jobs": jobs, "campaigns": campaigns, "swarms": swarms})
    if then is not None:
        st = await then(st)
    return work_queue.beside_untied(app, _beside_a_newer_block(app, st, stops, asked, "stop"), "stop", about)


def _about(app: AppCtx, op: Literal["stop", "teardown"]) -> frozenset[str] | None:
    """The facilities a stop or a teardown speaks for, read as it begins (it may unbind its endpoint): the bound
    endpoint's, or the one whose teardown it only awaits; for a cold stop, those of the records it goes to
    (`earlier.stop_facilities`). None — every facility — where it goes to nothing of its own: what can still bill
    anywhere keeps that answer from `down`, as a Jobs-mode job does (`sched_jobs.stop_without_channel`)."""
    if app.state.endpoint_id is not None or _awaits_teardown(app):
        return frozenset({facility_key(app)})
    return earlier.stop_facilities(app) if op == "stop" else None


def _beside_a_newer_block(app: AppCtx, st: EndpointStatus, stops: int, asked: int,
                          op: Literal["stop", "teardown"]) -> EndpointStatus:
    """The answer `st` of a stop or a teardown, looked at once more as it is given (`stops`, `asked`:
    AppCtx.compute_stops and AppCtx.blocks_asked as it began). Once the compute block is let go of, a confirmed one is a
    newer yes's: recorded already, or on its way with a call (`AppCtx.block_yeses`). It stays, and the answer is never
    `down`: `draining`, spend not stopped, the newer block named before what became of the one this call was for. Nor is
    it `down` once another call has let go of that newer block: `down` needs every block asked for since this call began
    to be cleared, by a release that began after its yes and was confirmed (`AppCtx.blocks_open`). The next call begins
    after all of them, and clears them itself.

    Nothing is awaited here, so nothing changes under it; nor is app.lock waited for: a bring-up can hold it for
    minutes, and the yes it carries is in `block_yeses`."""
    if st.status not in ("down", "draining") or st.reason == "endpoint_changed":
        return st   # nothing was ended, or the session is on another endpoint now: this answer is not about its block
    if st.status == "draining" and app.compute_stops == stops:
        return st   # nothing was let go of: it speaks of the block as it stands
    rt = app.shapes.get(DEFAULT_SHAPE)
    newer = rt is not None and rt.spend_confirmed
    under_way = newer or app.compute_stops in app.block_yeses
    if not under_way and (st.status != "down" or all(n <= asked for n in app.blocks_open)):
        return st
    job = calls._standing_job(rt) if newer else None
    if st.block_state == "cold" and st.block_job_id is None:   # else they are of the block this call left running
        st.block_state, st.block_job_id = calls._standing_block(app, DEFAULT_SHAPE), job
    st.status, st.spend_stopped = "draining", False
    st.notice = f"{_newer_block_notice(op, job, let_go=not under_way)} {st.notice or ''}".strip()
    return st


def _ledger_unread(app: AppCtx, op: Literal["stop", "teardown"], exc: LedgerError | sqlite3.Error) -> EndpointStatus:
    """A stop or a teardown that could not read hpc-bridge's ledger: `draining`, with the block as this process last
    knew it. Which work is ours is not known, so nothing more is released, and it is never `down`. The notice names the
    block's job where it is known, and tells a ledger another process holds (call again soon) from one that cannot be
    read (tell the user)."""
    state = calls._standing_block(app, DEFAULT_SHAPE)
    job = calls._standing_job(app.shapes.get(DEFAULT_SHAPE))
    busy = isinstance(exc, LedgerBusy) or _ledger_busy(exc) is not None
    return EndpointStatus(status="draining", block_state=state, block_job_id=job,
                          endpoint_id=app.state.endpoint_id, spend_stopped=False if state != "cold" else None,
                          notice=_ledger_unread_notice(app, op, exc, busy=busy, job=job))


async def _stop_without_login(app: AppCtx, eid: str | None) -> EndpointStatus:
    """A stop of an endpoint whose blocks it releases over Globus Compute (the login shape's scheduler commands: an SSH
    endpoint, local dev), with no Globus login stored. What needs no Globus is done as ever — admission stops first,
    under the lock (batch phase 1, design §5), our own work on the block still refuses the stop, the batches' block
    config is retired — and the answer says what could not be done, in structure: `draining`, with the block as this
    process last knew it and its job, never `cold` while it may bill (review rounds 1 and 2 of the login gate,
    2026-12-09: a local-dev stop raised the Client builder's LoginNeededError out of the tool; then a stop returned
    before pausing).
    A facility endpoint's stop needs none of this: it is local (`_stop_mep`), and runs as ever."""
    async with app.lock:
        work_queue.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
        if eid is not None and (busy := calls._busy_block_refusal(app, eid)):
            return busy
        rt = app.shapes.get(DEFAULT_SHAPE)
        live_work.retire_all(app, rt, "stop_endpoint was called; the block's release waits for a Globus login")
        state = calls._standing_block(app, DEFAULT_SHAPE)
        job = calls._standing_job(rt)
    where = f"endpoint {eid}" if eid else "this endpoint"
    held = (f"its block{f' (scheduler job {job})' if job else ''} may still be up and billing" if state != "cold"
            else "a block of it may still be up")
    st = _draining(app, eid or "", (
        "The stop could not release anything: no Globus login is stored on this machine (first use, or a stored one "
        "missing a scope an endpoint needs), and the release of this endpoint's blocks runs over Globus Compute. "
        f"Admission is stopped (batches paused), but nothing on {where} was released or cancelled: {held}. Call "
        "authenticate() and give the user its link; once they have logged in, call stop_endpoint again."))
    st.block_state, st.block_job_id = state, job
    st.spend_stopped = False if state != "cold" else None
    return st


async def _stop_once(app: AppCtx, jobs: str | None = None, campaigns: str | None = None,
                     swarms: str | None = None, agent: Agent = IMPLICIT) -> EndpointStatus:
    """One stop: its answers checked; ONE read-only ask first (`_stop_question`: every kind still live with no answer,
    in one question, before anything is ended — with nothing bound, the recorded endpoints' stop asks it of each of
    them first, hpc_bridge.earlier, and of its own swarms, `_cold_swarms`); then the swarms (`swarm_sched.for_stop`:
    the bound endpoint's and the caller's own, wherever they run — with nothing bound and nothing on record, its own
    alone, so never `down` while one of them bills); then the rest (`_stop_endpoint_rest`), which never asks: a kind
    that turned up after the ask, or whose read in it failed, is kept and named (the branch's review round 1: a race
    guard that asked after the stop had acted said "Nothing was changed", D7 again)."""
    # the facility and endpoint this stop is for, snapshotted as it starts (as a teardown's `_Act` does): its question,
    # its swarms, campaigns and jobs, `close_admission` and the release all act on them, or not at all (round 3, 1)
    facility, eid, name = app.facility, app.state.endpoint_id, facility_key(app)
    given = {"jobs": jobs, "campaigns": campaigns, "swarms": swarms}
    if (bad := _bad_answer(app, "stop", given)) is not None:
        return bad
    if (app.state.endpoint_id is not None and facility_caps(app).can_cancel_blocks and app.login_flow is not None
            and await asyncio.to_thread(app.login_flow.login_required)):
        # its release rides Globus Compute: done what needs none, said the rest (a facility endpoint's stop is local
        # and runs as ever; nothing bound: the cold stop names it per record)
        return await _stop_without_login(app, app.state.endpoint_id)
    t0 = time.monotonic()   # ONE budget for the whole stop, its ask's read included (review r3)
    if app.state.endpoint_id is None:
        # Nothing bound (a fresh server's first call, a startup pin before its first block): the blocks the record names
        # — an earlier server's, or this one's left by a re-bind — get THIS stop on a context bound to their endpoint
        # for this call alone (hpc_bridge.earlier): its campaigns, its Jobs-mode choice, its busy refusal; what any
        # would ask is asked first, and nothing changes (review round 1: the block release alone had cancelled another
        # pool unasked). The swarms are this stop's own, settled once: asked
        # with theirs (`also`) even when no endpoint can be reached, ended or kept after (the branch's review round 1:
        # each endpoint's stop had ended the caller's swarm again, and one reached nowhere was never asked about)
        rows = _cold_swarms(app, agent)
        stops = earlier.stop_endpoints(app)   # read before the stop: its release closes their records (PR #413 r5, C1)
        # each endpoint's stop within one budget that starts once the setup is done — the setup itself at most
        # STOP_COLD_SETUP_S (the branch's review round 4: the budget had started before it, so a slow setup left the
        # ask's and the Jobs-mode step's reads no time); the setups run side by side (round 5: one after another, a
        # slow one had left the rest none), and so do the stops
        cold = await earlier.stop_cold(
            app, lambda s, t: _stop_endpoint_rest(s, jobs, campaigns, t0=t),
            ask=lambda s, t: _stop_question(s, "stop", given, agent, swarms=[], deadline=t + STOP_PRE_S),
            login_of=commands._login_runner,
            also=_swarm_question(app, rows, "stop", agent) if rows and swarms is None else None,
            setup_s=STOP_COLD_SETUP_S)
        if cold is not None:
            if cold.status != "needs_confirmation":   # the swarms come last here: the rest of the budget is theirs
                q, kept, cancelled, short = await _swarms_for_stop(app, swarms, "stop", agent, rows=rows,
                                                                   deadline=t0 + STOP_COLD_SETUP_S + STOP_BUDGET_S)
                if q is not None:   # the record could not be read, so nothing was reached: asked before anything else
                    return q
                if kept or cancelled or short:
                    cold = _after_swarms(app, cold, kept, cancelled, short, agent)
                cold = _after_waiting(cold, swarm_sched.close_waiting(app, stops, "stop"), agent, "stop")
            # the session's own detached blocks, too — but never while the answer only ASKS: that stop pauses batches
            # (review round 2: a question had changed state)
            if (cold.status != "needs_confirmation" and facility_caps(app).facility_endpoint
                    and warmth._prune_left(app)):
                cold = earlier.combined([cold, await _stop_mep(app, None)])
            # (its session_spend is the session's: the boundary fills it, `_fills_spend`, not a scratch's)
            return _unused_yes_ended(app, cold, "stop")
    with sched_channel.bound_call(app, facility=facility, endpoint=eid, name=name, given=True):
        if (moved := _stop_moved(app)) is not None:   # bound elsewhere while its login was checked
            return moved
        if (ask := await _stop_question(app, "stop", given, agent, deadline=t0 + STOP_PRE_S)) is not None:
            return ask   # nothing was changed: the one call that carries every answer acts
        if (moved := _stop_moved(app)) is not None:   # bound elsewhere after its question: none of its answers acts
            return moved
        q, kept, cancelled, short = await _swarms_for_stop(app, swarms, "stop", agent, deadline=_stop_by(t0, "ends"))
        if q is not None:
            return q
        if (moved := _stop_moved(app)) is not None:
            return moved
        waiting = swarm_sched.close_waiting(app, {eid} if eid else set(), "stop")   # nothing more starts there
        st = await _stop_endpoint_rest(app, jobs, campaigns, t0=t0)
        st = _after_swarms(app, st, kept, cancelled, short, agent) if (kept or cancelled or short) else st
        st = _after_waiting(st, waiting, agent, "stop")
        return st if eid is not None else _unused_yes_ended(app, st, "stop")


def _unused_yes_ended(app: AppCtx, st: EndpointStatus, op: Literal["stop", "teardown"]) -> EndpointStatus:
    """The answer `st` of a stop or a teardown that found no endpoint up. It ends the user's yes to a block as well,
    whatever else it ended (an earlier server's blocks, one this session left): a yes still waiting
    (`AppCtx.compute_stops`), and one whose bring-up failed — the next block is a new question. A block confirmed all
    the same (its bring-up holds app.lock now, or came through meanwhile) is out of this call's reach, and its answer
    says so (`_beside_a_newer_block`)."""
    if st.status not in ("down", "draining"):   # it asked, or was refused: nothing was ended
        return st
    app.compute_stops += 1
    if not app.lock.locked():
        governance.withdraw_unasked(app, DEFAULT_SHAPE, f"its bring-up failed, and a {op} ended it")
    return st


def _in_flight_status(app: AppCtx, exc: sched_channel.CallInFlight | sched_channel.InFlight,
                      done: str) -> EndpointStatus:
    """`busy`, reason call_in_flight (sched_channel.rebind_guard): another tool call is in the way — a re-bind under way
    or waiting for a stop that starts, a counted call for a teardown — so nothing was done; the notice names that call's
    tool, its age and the most it can still block."""
    words = str(exc) if isinstance(exc, sched_channel.CallInFlight) else sched_channel.in_flight_words(exc)
    return EndpointStatus(status="busy", reason=sched_channel.CALL_IN_FLIGHT,
                          block_state=calls._standing_block(app, DEFAULT_SHAPE), endpoint_id=app.state.endpoint_id,
                          spend_stopped=False, notice=f"{done}: {words}.")


def _stop_moved(app: AppCtx) -> EndpointStatus | None:
    """A stop whose session moved off the facility and endpoint it started on (sched_channel.CALL_ENDPOINT): nothing
    more of it is done — `draining`, spend not confirmed stopped, in the words of what changed
    (sched_channel.endpoint_changed_words: on another facility, never to be repeated there without asking the user) —
    else None."""
    if (exc := sched_channel.call_changed(app)) is None:
        return None
    words = sched_channel.endpoint_changed_words(app, sched_channel.CALL_ENDPOINT.get(),
                                                 done="this stop did nothing more")
    # on the same facility (a rebuild or repair) the shapes stay, and its block may still be up and billing: its real
    # state, and the same stop again (review round 4)
    block = calls._block_word(app, DEFAULT_SHAPE) if exc.same_facility else "cold"
    again = " Call stop_endpoint again." if exc.same_facility else ""
    return EndpointStatus(status="draining", reason="endpoint_changed", block_state=block,
                          endpoint_id=app.state.endpoint_id, spend_stopped=None,
                          notice=f"The stop is not done: {words}. What it was for can still bill.{again}")


async def _stop_endpoint_rest(app: AppCtx, jobs: str | None = None, campaigns: str | None = None, *,
                              t0: float | None = None) -> EndpointStatus:
    """stop_endpoint, an endpoint's campaigns first (batch phase 3a), then Jobs mode (`_stop_endpoint_jobs`).

    A campaign of this endpoint that can still bill (hpc_bridge.work_queue) makes a stop ASK and change nothing:
    `campaigns="cancel"` aborts each (its pool's user endpoint and blocks, only its own) before the usual stop;
    `campaigns="keep"` pauses each (nothing more is admitted after a stop) and the release spares its pool's blocks, so
    what it has out runs on (`draining`, naming it). A separate argument from `jobs`: one may be kept while the other
    ends.

    The stop asks all of these first, in one question (`_stop_question`), and acts only on the call that carries every
    answer: nothing here asks. A kind with no answer here was not in that question — it turned up after it, or its
    read there failed — and is kept as "keep" keeps it, its answer saying so and how to end it (`late`): a question
    asked after the stop has acted said "Nothing was changed" of a stop that had aborted a campaign (the branch's
    review round 1, D7 again). `t0`: when the stop started (one budget, its ask's read included). The campaigns' aborts
    take from the share before the Jobs-mode step (`_stop_by`): one not aborted in it is paused and named as not ended
    (`work_queue.stop_cancel`; the branch's review round 3). What a kept one spares costs no read here
    (`work_queue.keep_scope`; round 4)."""
    t0 = time.monotonic() if t0 is None else t0   # ONE budget for the whole stop (review round 1, item 7)
    camps, fac_camps = work_queue.split_ends(app, work_queue.live_campaigns(app))   # a facility's: drained, no question
    work_queue.stop_keep(app, fac_camps)
    camps_as = campaigns or "late"   # not in the question: kept, and said so
    aborted: list[CancelResult] = []
    if camps and camps_as == "cancel":
        aborted = await work_queue.stop_cancel(app, camps, deadline=_stop_by(t0, "ends"))
    elif camps:
        work_queue.stop_keep(app, camps)
    # the scope rides THIS call's context (a concurrent stop has its own): never shared state (review round 1, item 2);
    # a campaign with no user endpoint yet spares nothing (scheduler_ops: review round 1)
    keep = work_queue.keep_scope(app, camps) if camps and camps_as != "cancel" else None
    scope_set = scheduler_ops.RELEASE_KEEP.set(keep)
    try:
        st = await _stop_endpoint_jobs(app, jobs, t0=t0)
    finally:
        scheduler_ops.RELEASE_KEEP.reset(scope_set)
    if camps:
        st = work_queue.after_stop(st, camps, camps_as, aborted)
    if fac_camps:
        st = work_queue.after_stop_drained(app, st, fac_camps, campaigns)
    return st


def _cold_swarms(app: AppCtx, agent: Agent) -> list[dict]:
    """The swarms a stop with nothing bound settles itself, once: the caller's own, wherever they run, and any
    session's on an endpoint whose blocks it stops (`earlier.stop_endpoints`; the question says whose) — as a bound stop
    settles its endpoint's and the caller's own, never per recorded endpoint (the branch's review round 1: two
    endpoints' stops each ended the caller's swarm)."""
    eids = earlier.stop_endpoints(app)
    return [r for r in live_work.read(app).swarms
            if r.get("endpoint_id") in eids or swarm_sched.callers(agent, r)]


async def _stop_endpoint_jobs(app: AppCtx, jobs: str | None = None, *, t0: float | None = None) -> EndpointStatus:
    """The stop's Jobs-mode step (`_stop_jobs`), every send of it — the reads, the cancel and its listing, the release
    — bound to the endpoint the stop started on (sched_channel.CALL_ENDPOINT, review round 2 of the follow-up PR)."""
    with sched_channel.bound_call(app):
        return await _stop_jobs(app, jobs, t0=t0)


async def _stop_jobs(app: AppCtx, jobs: str | None = None, *, t0: float | None = None) -> EndpointStatus:
    """stop_endpoint, Jobs mode first (batch phase 2a). With no Jobs-mode job of ours that can still bill — any
    session's, a dead server's and a held hand submit included — it is the stop it always was
    (`_stop_endpoint_blocks`). With one, `jobs="cancel"` cancels them and closes their envelope — `down` only once the
    scheduler lists none — and `"keep"` releases only the endpoint's blocks and leaves them running under their
    envelope and deadline (`draining`, never `down`). The stop asked first (`_stop_question`); with no answer here they
    were not in its question — landed after it, or its read failed — and are kept, named (`sched_jobs.after_stop`'s
    `late`): this read decides, and it never asks after the stop has acted (the branch's review round 1). Either way
    nothing is admitted after a stop.

    Its time is its own share of the stop's one budget (`_stop_by`): at most STOP_JOBS_S from its start, never into the
    release's and the last read's shares, and — whatever the swarms and campaigns took before it — at least
    STOP_JOBS_SHARE_S (the branch's review round 3: a slow campaign abort had left it 0.5 s floors, and the job's
    scancel was never sent). The release then takes what is left up to the last read's share, and that read what is
    left of the budget."""
    if jobs not in (None, "cancel", "keep"):
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              notice=f"jobs must be \"cancel\" or \"keep\", not {jobs!r}. Nothing was done.")
    t0 = time.monotonic() if t0 is None else t0   # the caller's start: one budget for the whole stop
    until = min(time.monotonic() + STOP_JOBS_S, _stop_by(t0, "jobs"))

    def left(cap: float) -> float:   # this step's share of the stop's one budget
        return max(0.5, min(cap, until - time.monotonic()))

    async def release() -> EndpointStatus:   # the release: what is left before the last read's share
        if (moved := _stop_moved(app)) is not None:   # never the release of the endpoint bound now (round 3, 7)
            return moved
        return await _stop_endpoint_blocks(app, deadline=_stop_by(t0, "release"))

    # 1. read only: a stop that ASKS changes nothing — no adoption, no admission closed (review r3)
    try:
        hands = await asyncio.wait_for(sched_jobs.hand_results(app, budget_s=min(20.0, left(20.0)), adopt=False),
                                       left(25.0))
        live = await asyncio.wait_for(sched_jobs.billing_jobs(app, reconcile=False), left(40.0))
    except TimeoutError:
        return sched_jobs.unconfirmed(await release(), "what of ours can still bill was not read")
    except NoLedgerHere:   # no ledger can be kept here, so no job of ours was ever submitted: as with none live
        return await release()
    except Exception as exc:  # noqa: BLE001 - the ledger unreadable: the blocks are released, and it is never down
        print(f"hpc-bridge: the stop could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return sched_jobs.ledger_unreadable(await release(), exc)
    choice = jobs or "late"   # not in the stop's question: kept, and said so
    if (moved := _stop_moved(app)) is not None:   # nothing closed, cancelled or kept for the facility bound now
        return moved
    if live and app.state.endpoint_id is None:
        return sched_jobs.stop_without_channel(app, live, choice)
    # 2. it proceeds: admission closes FIRST — a submit_job while the blocks are released is proposed afresh (r2, P5)
    try:
        governance.close_admission(app)
    except Exception as exc:  # noqa: BLE001 - the ledger unreadable: said by the answer's own read
        print(f"hpc-bridge: the stop could not close admission ({type(exc).__name__}: {exc})", file=sys.stderr)
    notes: list[str] = []
    cancel: sched_jobs.StopCancel | None = None
    try:
        if hands:   # what appeared while approved commands ran is adopted — then read again what can bill
            notes = await asyncio.wait_for(sched_jobs.reconcile_pending(app, budget_s=min(20.0, left(20.0))),
                                           left(25.0))
            live = await asyncio.wait_for(sched_jobs.billing_jobs(app, reconcile=False), left(30.0))
    except TimeoutError:
        return sched_jobs.unconfirmed(await release(), "what of ours can still bill was not read again after the "
                                                    "approved commands' jobs were adopted")
    if (moved := _stop_moved(app)) is not None:
        return moved
    if live and choice == "cancel":
        try:
            cancel = await asyncio.wait_for(sched_jobs.cancel_for_stop(app, live), left(25.0))
        except TimeoutError:   # each named, with how it ends: never down (the branch's review rounds 3 and 4)
            return sched_jobs.cancel_cut_short(app, await release(), live)
    elif live:   # kept: what the user kept, or what a cancel from here reaches (the rest is not this stop's)
        sched_jobs.keep_for_stop(app, live if choice == "keep" else sched_jobs.cancellable(app, live))
    st = await release()
    try:   # the ledger is read again before the answer: an admission that raced the stop is never left out of it
        return await sched_jobs.after_stop(
            app, st, choice if live else None, cancel, notes,
            within=max(0.5, min(STOP_AFTER_S, _stop_by(t0, "after") - time.monotonic())))
    except Exception as exc:  # noqa: BLE001
        print(f"hpc-bridge: the stop's Jobs-mode answer failed ({type(exc).__name__}: {exc})", file=sys.stderr)
        return sched_jobs.ledger_unreadable(st, exc)


async def _stop_endpoint_blocks(app: AppCtx, *, deadline: float | None = None) -> EndpointStatus:
    """Release the compute block over the **login endpoint (AMQP)** and LEAVE the manager online for
    reuse. "Stop" means *stop spending*, not destroy the endpoint: the login-node manager is the
    whole point — it persists so the next session reuses it with **zero SSH** ([[Standing up the
    endpoint|SSH-once]], #12). Fully pulling the endpoint down (`gce stop`, the facility's
    `teardown()`) is a separate, rarer operation, not done here. `deadline`: the stop's, for its release (`_stop_by`):
    it takes at most config.STOP_CALL_BUDGET_S, and never past it. The answer carries the release's own `released …`
    line when the scheduler confirmed it (`_released`), whatever else it says — what a kept pool's words rest on (the
    branch's review round 4)."""
    said: list[str] = []
    st = await _release_blocks(app, said, deadline=deadline)
    st._released = said[0] if said else None
    return st


def _seeded_store_kept(app: AppCtx) -> str:
    """A stop with no endpoint bound, where the bound facility's record says hpc-bridge placed the login node's token
    store (a first bring-up that failed after seeding it: #219): kept — a stop keeps what the next connect reuses, as it
    keeps the store of an endpoint that came up — and named, with the call that removes it (`_teardown_seeded_store`).
    Read from the local record only, no SSH; one that cannot be read names nothing."""
    seeded = facility_ssh(app).seeded_store
    try:
        if seeded is None or not seeded():
            return ""
    except OSError:
        return ""
    host = facility_meta(app).alias or "the login node"
    return (f". The Globus token copy hpc-bridge placed on {host} is still there: a stop keeps it for the next "
            "connect_facility; teardown_endpoint removes it")


def _drained(app: AppCtx, checks: list[SentCheck], problem: str | None) -> bool:
    """Nothing of ours may still be queued on the endpoint, by what this process knows without asking the service:
    every task of ours there known resolved (its own future, or a lookup of this session), the record of them trusted,
    no batch submit of unknown fate. (Our own work on the block refused the stop before this.) The drain a steward's
    `end()` waits for: a queued task makes a replacement block within a minute (A4)."""
    return (problem is None and live_work.unknown_note(app) is None
            and all(warmth._locally_resolved(c) or warmth._check_key(c) in app.resolved_checks for c in checks))


def _kept_requests() -> tuple[int, ...]:
    """The block requests this stop's release keeps (scheduler_ops.RELEASE_KEEP: a kept campaign's), whose stewards
    are never sent `end()` either."""
    keep = scheduler_ops.RELEASE_KEEP.get()
    return tuple(keep[1]) if keep is not None else ()


def _steward_share(deadline: float) -> float:
    """What a stop's `end()` to its block stewards may spend (stewards.STOP_READ_S + STOP_END_S at most): never the
    time its release keeps (STOP_RELEASE_SHARE_S before the call's deadline)."""
    return max(0.0, min(stewards.STOP_READ_S + stewards.STOP_END_S,
                        deadline - time.monotonic() - STOP_RELEASE_SHARE_S))


async def _release_blocks(app: AppCtx, said: list[str], *, deadline: float | None) -> EndpointStatus:
    """`_stop_endpoint_blocks`: `said` gets the release's line when the scheduler confirmed it."""
    eid = app.state.endpoint_id
    if eid is None and facility_caps(app).facility_endpoint and warmth._prune_left(app):
        return await _stop_mep(app, None)  # detached, but a block it left may still bill: name it again (#178)
    if eid is None:
        return EndpointStatus(status="down", block_state="cold", notice="no endpoint was up" + _seeded_store_kept(app))
    if not facility_caps(app).can_cancel_blocks:  # a facility MEP: no release channel exists — drain honestly
        return await _stop_mep(app, eid)
    # The whole call is bounded (config.STOP_CALL_BUDGET_S): under the tool timeouts of the clients that drive it —
    # the waits for the lock, the releases, the lookups and the liveness check included.
    call_deadline = time.monotonic() + config.STOP_CALL_BUDGET_S
    call_deadline = call_deadline if deadline is None else min(call_deadline, deadline)
    # Our own work on the block refuses the stop at once — before any wait on the record below (a slow home directory
    # must not let a command still in its sync-wait turn into a handle first, nor delay the answer that names it).
    if not await _acquire_within(app, call_deadline):
        return _lock_busy_status(app, eid, released=None)
    try:
        # admission stops FIRST, under the lock, before anything is looked at or released (batch phase 1, design §5)
        work_queue.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
        if busy := calls._busy_block_refusal(app, eid):
            return busy
        live_work.retire_all(app, app.shapes.get(DEFAULT_SHAPE), "stop_endpoint released this block")
    finally:
        app.lock.release()
    ended = await _end_node_jobs(app, eid, call_deadline)
    if ended is not None:
        said += [ended._released] if ended._released else []
        if ended.status != "down" or not await _pilots_left(app, eid, call_deadline):
            if ended.status == "down":   # a server that ended may have left a reservation beside them, never submitted
                governance.end_gone_blocks(app, eid)
            return _beside_others(app, eid, ended)
    st = await _release_pilots(app, eid, said, call_deadline)
    if ended is not None:
        st.notice = f"{ended._released}. {st.notice}"
    return _beside_others(app, eid, st)


def _beside_others(app: AppCtx, eid: str, st: EndpointStatus) -> EndpointStatus:
    """A stop's answer, with the node jobs of other sessions that still run on this endpoint: each is its own session's
    to stop, so it is named and left alone, and the answer is never `down` beside one."""
    others = counterpart_driver.standing(app, eid).others
    if not others:
        return st
    jobs = ", ".join(str(j.get("native_id") or "(its id is not known yet)") for j in others)
    st.notice = ((st.notice or "") + f" Another hpc-bridge session that still runs has a block on this endpoint, job "
                 f"{jobs}: it was left alone and still bills until that session's stop_endpoint.")
    if st.status == "down":
        st.status, st.spend_stopped = "draining", False
        st.block_job_id = next((str(j["native_id"]) for j in others if j.get("native_id")), None)
    return st


async def _end_node_jobs(app: AppCtx, eid: str, call_deadline: float) -> EndpointStatus | None:
    """The stop of a session's block that is a node job (`counterpart_driver`): one cancel, and the scheduler's listing
    says it is gone. Nothing starts another for a command that was on it, so nothing else is waited for. The answer is
    of these jobs alone: `down` once the scheduler lists none of them. None: there is none on this endpoint."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    driver = rt.block.driver if rt is not None else None
    drivers = [driver, *app.leaving]   # (one let go of may still be on its way to its job)
    rows = counterpart_driver.standing(app, eid, drivers).ours
    if driver is None and not rows:
        return None
    if out := await counterpart_driver.still_running(app, rows):   # (this server's own refused the stop before this)
        tasks, jobs = (", ".join(dict.fromkeys(words)) for words in zip(*out, strict=True))
        return EndpointStatus(
            status="up", block_state="warm" if rt is not None else "cold", endpoint_id=eid,
            block_job_id=out[0][1], spend_stopped=False,
            notice=(f"can't stop yet: task(s) {tasks}, sent by an earlier hpc-bridge session, are still running on job "
                    f"{jobs}, and ending the job would end them part of the way. poll_task them to completion, then "
                    "call stop_endpoint. To abandon that work and remove everything, teardown_endpoint."))
    if busy := calls._busy_block_refusal(app, eid):   # sent while the nodes were asked, and it would end with the job
        return busy
    asked = app.blocks_asked   # the blocks the release below speaks of: a later yes's is none of them
    with counterpart_driver.ending(app, driver):   # (nothing is waited for between that look and the driver's let_go)
        freed = await counterpart_driver.release(
            app, rows, drivers, within_s=min(counterpart_driver.RELEASE_S,
                                             max(1.0, call_deadline - time.monotonic() - _NODE_JOB_RESERVE_S)))
        natives = _native_ids(app, freed)
        late = counterpart_driver.reached_late(app, driver) if natives or freed.left else ""
        detail = f"released {' '.join(natives) or 'none'}"
        before = earlier.released_note(app, eid, detail)
        earlier.end_rows(app, eid, freed.ended, "stop")
        if not await _acquire_within(app, call_deadline):
            return _lock_busy_status(app, eid, released=detail if not freed.left else None)
        try:
            later = _let_node_block_go(app, eid, driver, freed)
        finally:
            app.lock.release()
    if freed.left:
        if await _gone_within(app, call_deadline):
            check, cancel = sched_jobs.by_hand(freed.left[0], scheduler_of(app))
            return _draining(app, eid, _unconfirmed_notice(
                "node_job_offline", jobs=", ".join(freed.left), check=check, cancel=cancel) + late)
        return _draining(app, eid, _unconfirmed_notice("node_job", jobs=", ".join(freed.left), why=freed.why) + late)
    cost.all_gone(app, eid, asked=asked)
    if later:
        return _draining(app, eid, _unconfirmed_notice("asked_since", detail=detail) + late)
    if natives:
        words = f"the block's job was cancelled, and the scheduler lists it no more ({detail})."
    elif driver is not None and driver.native is not None:
        words = f"the block's job {driver.native} had already ended: there was nothing to cancel."
    else:
        words = "the block's job was not submitted: there was nothing to cancel."
    st = EndpointStatus(status="down", block_state="cold", endpoint_id=eid, spend_stopped=True,
                        notice=f"{words}{late}{_STOP_ONLINE}{before}")
    st._released = detail
    return st


def _native_ids(app: AppCtx, freed: Released) -> list[str]:
    """The scheduler's ids of the jobs a release ended (one never submitted has none)."""
    led = ledger_session.ledger_of(app)
    return [str(j["native_id"]) for i in freed.ended if (j := led.job(i)) is not None and j.get("native_id")]


def _let_node_block_go(app: AppCtx, eid: str, driver: BlockDriver | None, freed: Released) -> bool:
    """After a release of node jobs: the session's block that was one of them is let go of, its clock with it. True: a
    later yes has asked for another block meanwhile, which stands. One the scheduler still lists is for the next
    question to name (`earlier`), which reads what is left here afresh. Under app.lock."""
    now = app.shapes.get(DEFAULT_SHAPE)
    held = now.block.driver if now is not None else None
    later = held is not None and held is not driver
    if held is not None and not later:
        warmth._drop_compute_shape_locked(app, released=not freed.left)
    app.compute_stops += 1
    if freed.left:
        app.earlier.pop(eid, None)
    if not freed.left and (left := app.ssh_left.get(eid)) is not None and left.name is not None:
        del app.ssh_left[eid]
    return later


async def _teardown_node_jobs(app: AppCtx, fac: Any, eid: str) -> EndpointStatus | None:
    """A teardown's first step where a session's block is a node job (`counterpart_driver`): each one on the endpoint
    is ended over the login channel, another session's too, for the endpoint's deletion takes away the one channel
    hpc-bridge could end them by. None: there was none, or the scheduler lists none of them any more. Else the
    teardown's answer: nothing was deleted, and what to do."""
    with sched_channel.bound_call(app, facility=fac, endpoint=eid, given=True):
        rt = app.shapes.get(DEFAULT_SHAPE)
        driver = rt.block.driver if rt is not None else None
        drivers = [driver, *app.leaving]
        rows = [*(at := counterpart_driver.standing(app, eid, drivers)).ours, *at.others]
        if driver is None and not rows:
            return None
        asked = app.blocks_asked
        with counterpart_driver.ending(app, driver):
            freed = await counterpart_driver.release(app, rows, drivers)
            earlier.end_rows(app, eid, freed.ended, "teardown")
    if freed.left:   # the block stays as it was: the next call asks for its end again
        check, cancel = sched_jobs.by_hand(freed.left[0], scheduler_of(app))
        return EndpointStatus(
            status="draining", block_state="warm" if driver is not None else "cold", endpoint_id=eid,
            block_job_id=next((job for job in freed.left if not job.startswith("hpcb-")), None), spend_stopped=False,
            notice=_TEARDOWN_KEPT.format(jobs=", ".join(freed.left), why=freed.why, check=check, cancel=cancel))
    async with app.lock:
        _let_node_block_go(app, eid, driver, freed)
    cost.all_gone(app, eid, asked=asked)
    return None


async def _pilots_left(app: AppCtx, eid: str, call_deadline: float) -> bool:
    """Whether a user endpoint of this endpoint may hold a block of ours, or a task that starts one, beside the node
    jobs a stop just ended: what this process knows, and what is on record. Not known: it may."""
    if app.shapes.get(DEFAULT_SHAPE) is not None or app.ssh_left.get(eid) is not None:
        return True
    try:
        led = ledger_session.ledger_of(app)
        if any(c["state"] != "closed" for c in led.campaigns(endpoint_id=eid)) or any(
                not b.get("row") for b in led.open_blocks(eid)):
            return True
    except (LedgerError, sqlite3.Error):
        return True
    disk = await warmth._read_checks(eid, min(5.0, call_deadline - time.monotonic()))
    return not _drained(app, *warmth._our_checks(app, eid, None, disk))


async def _release_pilots(app: AppCtx, eid: str, said: list[str], call_deadline: float) -> EndpointStatus:
    """The stop of the blocks the endpoint's own user endpoints started: released over the login shape, and `down` only
    once no task of ours can start another."""
    # the record of our tasks on disk, read off the loop (a hung home directory must not freeze the server) — after this
    # process's own pending writes, so it reads what this process knows
    await warmth._flush_all(app, timeout=min(5.0, call_deadline - time.monotonic()))
    disk = await warmth._read_checks(eid, min(5.0, call_deadline - time.monotonic()))
    if not await _acquire_within(app, call_deadline):
        return _lock_busy_status(app, eid, released=None)
    try:  # under the lock: a run_shell provisioning right now has counted its dispatch before we look
        # releasing would not end our work: the endpoint relaunches for it
        if busy := calls._busy_block_refusal(app, eid):
            return busy
        rt_pre = app.shapes.get(DEFAULT_SHAPE)
        rejected = rt_pre.rejection if rt_pre is not None else None  # its cause, and whether the scheduler refused
        # The evidence (#24): every task of ours sent to a compute user endpoint that has not been seen to finish — the
        # current runner's checks, the ones the endpoint kept from runners a stop, switch, rebuild or re-bind retired, a
        # command whose result the client lost, and those a restarted server reads back from disk. While one is queued
        # the endpoint can start a block to run it: after a cancel parsl submits another block for a task still
        # outstanding (live 2026-10-16, `queued_check_relaunch`: "released 4", `down`, job 5 submitted 53 s later). So
        # `down` needs the release confirmed AND every one resolved (or never sent), whatever the shape's own state
        # says. (Our own commands with a live handle are the busy refusal's: a stop never releases under them.)
        checks, store_problem = warmth._our_checks(app, eid, rt_pre, disk)
        asked = app.blocks_asked   # the blocks the release below speaks of: a later yes's is none of them
        # On a fresh compute user endpoint (warmth._fresh_block) a cancelled or dead first pilot makes parsl give our
        # check up (bad state) within one scheduler status poll: worth waiting for, so one call usually ends `down`. An
        # endpoint of an earlier plugin keeps one user endpoint, where a cancel is followed by another block instead.
        fresh = facility_uep(app).fresh_ueps
        # A batch row whose block ended is given up on either (parsl gives the block's manager up, S8).
        wait = config.stop_check_wait_s() if fresh or any(c.what == "row" for c in checks) else 0.0
        # an earlier scheduler command of ours already occupying the internal login session (the cancel would wait)
        internal_before = app.login_channel.busy(app)
    finally:
        app.lock.release()
    # A command whose result the client lost (its handle is gone) that may still be running: like a live task, a stop
    # refuses — releasing the block would not end it (the endpoint starts another block to run it).
    if refusal := await _lost_command_refusal(app, eid, checks, fresh, call_deadline):
        return refusal
    # A steward in the session's block cancels its own job first (stewards.end_blocks; design §9) — only once nothing
    # of ours can still be queued there (a queued task makes a replacement block: A4), within its own share of the
    # call's budget. The release below runs as ever: its listing alone says `down`, and the answer is the one a stop
    # with no steward gives for that listing.
    if app.stewards and _drained(app, checks, store_problem):
        await stewards.end_blocks(app, eid, keep=_kept_requests(), budget_s=_steward_share(call_deadline))
    # Cancel the scheduler block over the login shape (AMQP) — no SSH. OFF the lock: the release rides run_shell.
    started = time.monotonic()
    settled = await _release_until_settled(app, eid, checks, wait, call_deadline, fresh=fresh)
    confirmed, detail, states, ran = settled.confirmed, settled.detail, settled.states, settled.ran
    if confirmed:
        said.append(detail)
    waited = time.monotonic() - started
    # A check the service still lists as queued after that wait may be one whose failure its own user endpoint never
    # reported (the globus-compute-endpoint race, scheduler_ops): read that user endpoint's fate on the login node —
    # once, only where its log names the check's block request, and only for a confirmed release that a `down` could
    # follow. `looked`: why the evidence did not settle it, for the `draining`.
    # The endpoint's template is known by now even after a restart: the release rode the login shape, whose provision
    # read it (warmth._provision -> adopt_endpoint).
    fresh = fresh or facility_uep(app).fresh_ueps
    evidence: dict[str, scheduler_ops.UepEvidence] = {}
    looked: str | None = None
    # Only where a new life of a user endpoint starts no block by itself (`init_blocks` 0: batch mode, the default):
    # with 1 (interactive) any restart bills, task or not, and that the Globus Compute service never restarts a user
    # endpoint it thinks still holds a pending task cannot be shown from here. Unknown: not either.
    if (confirmed and fresh and not store_problem and facility_uep(app).logs_block_requests
            and facility_uep(app).compute_init_blocks == 0):
        states, evidence, looked = await _settle_by_evidence(app, eid, checks, states, call_deadline)
    if not await _acquire_within(app, call_deadline):
        return _lock_busy_status(app, eid, released=detail if confirmed else None)
    try:  # look again and drop in ONE step: a dispatch may have reached the block during the release
        if work := calls._block_work(app, then="stop_endpoint again"):
            # Its command was sent to a block being cancelled: the endpoint may relaunch one to run it. Keep the shape
            # (its handle or returning call stays tracked there, and the next stop refuses or releases honestly).
            what, action = work
            return _draining(app, eid, _unconfirmed_notice("reached_block", detail=detail, what=what, action=action))
        # A worker answered a check of another call AFTER this stop's last cancel began: that block is up now.
        up_late = _answered_since(app.shapes.get(DEFAULT_SHAPE), settled.released_at)
        # the block's scheduler job, read before its shape goes: an offline endpoint's answer names it
        rt_now = app.shapes.get(DEFAULT_SHAPE)
        job_before = rt_now.block.job if rt_now is not None else None
        # its spend stays in the session total (to its latest end where the block may still be up, which is then kept
        # to be named), its checks with the endpoint
        ended = confirmed and not up_late
        warmth._drop_compute_shape_locked(app, released=ended)
        app.compute_stops += 1
        if ended:   # the release cancelled every pilot of this endpoint: nothing left there to name, and a block left
            app.ssh_left.pop(eid, None)         # there behind earlier work ended with them (never on an unconfirmed
            warmth._end_left_behind(app, eid)   # one, nor while a block that came up since runs)
        warmth._settle_checks(app, eid, checks, states)
        # a check sent while the release ran (a concurrent ensure_endpoint_up), or a command on the record that no live
        # handle holds since (`warmth._unheld_commands`: its result lost, never polled), was not looked at: what its
        # own future says, else queued
        seen = {warmth._check_key(c) for c in checks}
        late = [c for c in [*app.sent_checks.get(eid, []), *warmth._unheld_commands(app, eid)]
                if warmth._check_key(c) not in seen
                and warmth._local_state(c, time.time(), drop_no_id=fresh) not in ("ok", "failed", "unsent")]
    finally:
        app.lock.release()
    if up_late and confirmed:
        return _draining(app, eid, _unconfirmed_notice("came_up", detail=detail))
    pending = [c for c, st in zip(checks, states, strict=True) if st in ("pending", "unknown")] + late
    unknown = "unknown" in states
    gave_up = [c for c, st in zip(checks, states, strict=True) if st == "failed" and c.what != "row"]
    lost = [(c, ev.uep or "", ev.bad_at or "") for c, st in zip(checks, states, strict=True)
            if st == "lost" and (ev := evidence.get(warmth._check_key(c))) is not None]
    if confirmed and not pending and store_problem:  # fail closed: a task we cannot see may still be queued
        return _draining(app, eid, _unconfirmed_notice("record_unread", detail=detail, problem=store_problem))
    if confirmed and not pending and (unknown_batch := live_work.unknown_note(app)) is not None:
        # a batch submit of unknown fate may be queued at the service: the endpoint can start a block for it
        return _draining(app, eid, _unconfirmed_notice("batch_unknown", detail=detail, batch=unknown_batch))
    if confirmed and not pending:
        # every block of this endpoint is gone (the release read them all by its marker): their records close — an
        # earlier server's included, which the answer names
        theirs = earlier.released_note(app, eid, detail)
        cost.all_gone(app, eid, asked=asked)
        governance.end_gone_blocks(app, eid)
        earlier.end_endpoint(app, eid, "stop")
        return EndpointStatus(
            status="down",  # the cancel CONFIRMED, and no task of ours is left that could start a block
            block_state="cold",
            endpoint_id=eid,
            spend_stopped=True,  # the one result that may say so
            notice=_stop_down_notice(app, detail, rejected=rejected, gave_up=gave_up, ran=ran, lost=lost) + theirs,
        )
    if confirmed:  # the scheduler holds nothing of ours now, but a task still queued can start a block
        released = detail if detail != "released none" else None
        return _draining(app, eid, _check_pending_notice(app, pending, released=released, unknown=unknown,
                                                         waited_s=waited, fresh=fresh, looked=looked)
                         + _store_problem_note(store_problem))
    if await _gone_within(app, call_deadline):   # never `down` while a task of ours may be queued there
        return _orphaned_stop(app, eid, pending, unknown=unknown, store_problem=store_problem, job=job_before)
    # HONEST unconfirmed release (#24): NEVER "down" here — the agent must know spend may still be running.
    backstop = _backstop(app, pending, store_problem)
    internal = app.login_channel.busy(app)
    held = app.tasks.get(internal) if internal is not None else None
    if held is not None and internal != internal_before and held.command == scheduler_ops._release_cmd_for(app, eid):
        notice = _unconfirmed_notice("cancel_running", task=internal, backstop=backstop)
    elif internal is not None:
        notice = _unconfirmed_notice("channel_busy", task=internal, backstop=backstop)
    elif detail == _OUT_OF_TIME:
        notice = _unconfirmed_notice("out_of_time", backstop=backstop)
    elif scheduler_ops.SCOPE_UNTOLD in detail:   # not a scheduler that failed (the branch's review round 4)
        notice = _unconfirmed_notice("scope_untold", backstop=backstop)
    elif (failure := scheduler_ops._release_failure(detail)) is not None:
        # a scheduler command itself failed (unreachable, or a cancel refused): not a cold channel, quoted as it is
        notice = _failed_release_notice(failure, queued=bool(pending))
    elif pending:  # the release could not look (a cold channel), and a task of ours is still queued
        notice = _check_pending_notice(app, pending, released=None, unknown=unknown, waited_s=0.0, fresh=fresh,
                                       reason="the login release channel was cold, and ") + _store_problem_note(
                                           store_problem)
    else:
        notice = _unconfirmed_notice("channel_cold", detail=detail, backstop=backstop)
    return _draining(app, eid, notice)


# Why a stop could not confirm that spend stopped, by cause: the text of its `draining` answers (`_unconfirmed_notice`,
# `_draining`). Those after a release open with the release's own words (`detail`); `backstop` is what may still end
# the block (`_backstop`).
_UNCONFIRMED: dict[str, str] = {
    # another hpc-bridge operation holds the endpoint past the stop's budget (`head`: what this stop's cancel did first)
    "lock_busy": ("{head}Spend is NOT confirmed stopped: another hpc-bridge operation holds this endpoint (for example "
                  "a bring-up over SSH, or a long provisioning call), and this stop could not finish within its time. "
                  "Call stop_endpoint again in a little while. The login endpoint stays online for reuse."),
    # a command of ours was sent to the block while it was being released: the endpoint may relaunch a block for it
    "reached_block": ("{detail}. Spend is NOT confirmed stopped: {what} — it reached the block while it was being "
                      "released, so the endpoint may relaunch a block to run it. {action}"),
    # a worker answered a check of another call after this stop's last cancel began: that block is up now
    "came_up": ("{detail}. Spend is NOT confirmed stopped: a block came up and answered a check of hpc-bridge's after "
                "this stop's last cancel began — it is up now. Call stop_endpoint again to cancel it. The login "
                "endpoint stays online for reuse."),
    # a confirmed release and no task of ours seen queued — but the record on disk could not be read: fail closed
    "record_unread": ("compute block released over AMQP ({detail}). Spend is NOT confirmed stopped: hpc-bridge's "
                      "record of the checks it sent to this endpoint cannot be trusted — {problem} — so a check of an "
                      "earlier session may still be queued there, which can start a block to run it. teardown_endpoint "
                      "ends every one of them (the user's call). The login endpoint stays online for reuse."),
    # a batch submit of unknown fate may be queued at the service: the endpoint can start a block for it
    "batch_unknown": ("{detail}. Spend is NOT confirmed stopped: {batch}. Call stop_endpoint again once they are "
                      "settled. The login endpoint stays online for reuse."),
    # this stop's own cancel went out but outlived its sync-wait: queued behind other login-node work, or a slow
    # scheduler — sent, not confirmed
    "cancel_running": ("Spend is NOT confirmed stopped: the cancel was sent (task_id={task!r}) but has not finished — "
                       "it is queued behind other work on the login node, or the scheduler is slow. Call stop_endpoint "
                       "again in a little while to confirm.{backstop} The login endpoint stays online for reuse."),
    # the cancel never left: another scheduler command of ours (an earlier one, or one started meanwhile) occupies the
    # internal login session
    "channel_busy": ("Spend is NOT confirmed stopped: the cancel could not be sent — the login release channel is "
                     "busy, not cold, with another scheduler command of hpc-bridge's own (task_id={task!r}) that is "
                     "still running. Call stop_endpoint again in a little while.{backstop} The login endpoint stays "
                     "online for reuse."),
    # this call's time ran out before the scheduler answered (the login node or the scheduler is slow)
    "out_of_time": ("Spend is NOT confirmed stopped: the cancel did not finish within this call — the login node or "
                    "the scheduler is slow. Call stop_endpoint again in a little while to confirm.{backstop} The login "
                    "endpoint stays online for reuse."),
    # the stop keeps a campaign's pool that nothing it knows can find on this endpoint (no user endpoint id recorded,
    # and a block request it cannot look up here: scheduler_ops.SCOPE_UNTOLD): nothing was released
    "scope_untold": ("Spend is NOT confirmed stopped: nothing was released — this stop keeps a campaign's pool "
                     "running, and nothing it knows of that pool (no user endpoint id recorded, and a block request it "
                     "cannot look up on this endpoint) tells the pool's blocks from the session's own, so a release "
                     "could cancel the very pool it keeps. stop_endpoint(campaigns=\"cancel\") releases them all."
                     "{backstop} The login endpoint stays online for reuse."),
    # a command of ours still out on an endpoint that reads offline: nothing was released (`_offline_with_commands`)
    "offline_commands": ("Spend is NOT confirmed stopped, and nothing was released: the login endpoint reads OFFLINE, "
                         "so no cancel can be dispatched through it, and {what} may still be running on a block "
                         "already submitted, which bills until {it} {ends} — at the latest at the block's walltime "
                         "and the " + resources.ALLOWANCE_WORDS + "."
                         "{cancel} Do not call stop_endpoint again while it is offline: once it is back online, a stop "
                         "asks the service about {them} again. connect_facility stands the endpoint up afresh."),
    # the release could not be sent (the endpoint reads offline: ORPHANED), and a task of ours may still be queued there
    # (`_orphaned_stop`): it starts no block while the endpoint is offline, and can once this same endpoint runs again.
    # What to do NOW (teardown_endpoint, over SSH), what would let it bill (a restart), then what to do after a restart
    "offline_queued": ("Spend is NOT confirmed stopped: the login endpoint reads OFFLINE, so the cancel cannot be "
                       "dispatched through it (ORPHANED), and {what}. While the endpoint is offline nothing starts a "
                       "block for {it}, so the scheduler's queue holds none for {it} yet; once this same endpoint runs "
                       "again it can start a billed block to run {it}, and connect_facility to this facility restarts "
                       "it.{job} To end {it} now, teardown_endpoint works over SSH while the endpoint is offline: it "
                       "deletes the endpoint, which ends {it} (the user's call). Do not call stop_endpoint again while "
                       "it is offline. If the endpoint comes back first, a stop cancels what it finds and looks "
                       "again, and the user can find such a block with `{listing}` and end it by its job id with "
                       "`{cancel}`, in their own terminal on the facility."),
    # the same, and only batch rows whose block ended are left: they end by themselves, so no teardown is advised
    "offline_rows": ("Spend is NOT confirmed stopped: the login endpoint reads OFFLINE, so the cancel cannot be "
                     "dispatched through it (ORPHANED), and {what} may still count there, which can start a block to "
                     "run {it} until {until} at the latest.{job} Call stop_endpoint again after {until}; "
                     "connect_facility stands the endpoint up afresh."),
    # a block that is a node job: its cancel, or the listing after it, did not say that the job is gone
    "node_job": ("Spend is NOT confirmed stopped: {why}. The block's job {jobs} may still bill, until it idle-releases "
                 "or reaches its walltime. Call stop_endpoint again in a few seconds. The login endpoint stays online "
                 "for reuse."),
    # the same on a login endpoint that reads offline: a node job does not end with the endpoint's manager
    "node_job_offline": ("Spend is NOT confirmed stopped: the login endpoint reads OFFLINE, so the cancel cannot be "
                         "dispatched through it. The block's job {jobs} runs without that endpoint and may still bill, "
                         "until it idle-releases or reaches its walltime. The user checks it with `{check}` and ends "
                         "it with `{cancel}` in their own terminal on the facility. Do not call stop_endpoint again "
                         "while the endpoint is offline: connect_facility stands it up afresh, and a stop then ends "
                         "the job."),
    # the node job was ended, and a later yes asked for another block meanwhile
    "asked_since": ("{detail}. Spend is NOT confirmed stopped: another block was asked for while this one was being "
                    "ended, and it runs on. Call stop_endpoint again to end it too. The login endpoint stays online "
                    "for reuse."),
    # the release could not look: the login release channel was cold (it is warming)
    "channel_cold": ("{detail}. Spend is NOT confirmed stopped — the login release channel was cold. Call "
                     "stop_endpoint again in a few seconds (the channel is warming) to confirm the cancel.{backstop} "
                     "The login endpoint stays online for reuse."),
}


# a teardown that could not end the job of a block that is a node job
_TEARDOWN_KEPT = (
    "NOTHING WAS TORN DOWN: the block's job {jobs} may still be running and billing ({why}), and the login endpoint is "
    "the channel it is ended by, so the endpoint was kept. Call teardown_endpoint again in a few seconds. If the login "
    "endpoint is offline, connect_facility stands it up afresh first; or the user checks the job with `{check}` and "
    "ends it with `{cancel}` in their own terminal on the facility, and teardown_endpoint is called after that.")


def _unconfirmed_notice(reason: str, **words: object) -> str:
    """The `draining` notice for `reason` (a key of `_UNCONFIRMED`), its words filled in."""
    return _UNCONFIRMED[reason].format(**words)


def _draining(app: AppCtx, eid: str, notice: str) -> EndpointStatus:
    """A stop's `draining` answer: spend is NOT confirmed stopped, and `notice` says why and what to do."""
    return EndpointStatus(status="draining", block_state="cold", endpoint_id=eid, notice=notice)


def _backstop(app: AppCtx, pending: list[SentCheck], store_problem: str | None) -> str:
    """What may still end the block after a release that was not confirmed. Idle-release (min_blocks=0) ends a block
    after its idle window — or, if that is skipped (S6: after an external cancel), at its user endpoint's exit, at the
    latest its walltime — ONLY while no task of ours is outstanding there: never offered as the backstop while one may
    be queued (it is named instead), nor while the record of our tasks cannot be trusted."""
    if pending:
        what, plural = _check_words(pending, queue_word(app))
        return (f" {what} {'are' if plural else 'is'} also not seen to finish, and the endpoint can start a block "
                "to run " + ("them" if plural else "it") + ": idle-release does not end that.")
    if store_problem:
        return _store_problem_note(store_problem)
    return (" No task of hpc-bridge's is queued there, so idle-release (min_blocks=0) ends the block "
            f"{_idle_window_text(app)} after its last task{_skipped_end(app)}.")


def _answered_since(rt: ShapeRuntime | None, since: float | None) -> bool:
    """A worker answered a check on this shape at or after `since` (monotonic; None: no confirmed release): the block it
    ran on came up after that cancel began, so it may still be up. Read from the shape's last confirmation, and from a
    check that answered after its caller stopped waiting (`canary_answer`, not read yet)."""
    if rt is None or since is None:
        return False
    if rt.block.warm_confirmed_at is not None and rt.block.warm_confirmed_at >= since:
        return True
    late = getattr(rt.runner, "canary_answer", lambda: None)() if rt.runner is not None else None
    return late is not None and late.answered_at is not None and late.answered_at >= since


# Kept back from the call's budget by a node job's stop: its bill read, and the answer.
_NODE_JOB_RESERVE_S = 10.0
# How often a stop that waits for our checks looks again: each look is a release (cancelling whatever pilot landed) and
# a lookup of each check.
_SETTLE_STEP_S = 10.0
# Kept back from the call's budget while waiting: one more release and one more round of lookups.
_SETTLE_RESERVE_S = 40.0
_sleep = asyncio.sleep  # indirection so tests can run the settle loop without waiting
# The detail of a release that this call's budget cut short.
_OUT_OF_TIME = "cancel not confirmed (this call ran out of time before the scheduler answered)"


class _Settled(NamedTuple):
    confirmed: bool               # the last release was confirmed
    detail: str                   # every job cancelled on the way, or the last attempt's words
    states: list[warmth.CheckState]
    ran: bool                     # a check ran during the stop (a block came up for it): it was cancelled after
    released_at: float | None     # when the last confirmed release began (monotonic)


async def _acquire_within(app: AppCtx, deadline: float) -> bool:
    """Take app.lock, waiting no later than `deadline` (monotonic): another operation can hold it for long (a bring-up
    over SSH, a provisioning call), and the stop must answer within its budget. A free lock is taken at once, even
    with no time left (its final locked step must still run). True: the caller holds it now."""
    if not app.lock.locked():
        await app.lock.acquire()  # free: no suspension, so nothing can take it in between
        return True
    try:
        await asyncio.wait_for(app.lock.acquire(), timeout=max(0.5, deadline - time.monotonic()))
    except TimeoutError:
        return False
    return True


def _lock_busy_status(app: AppCtx, eid: str, *, released: str | None) -> EndpointStatus:
    """The stop could not take the endpoint within its budget: another hpc-bridge operation holds it. Nothing is
    confirmed — `released`: what this stop's cancel did before that."""
    head = f"compute block released over AMQP ({released}), but " if released else ""
    return _draining(app, eid, _unconfirmed_notice("lock_busy", head=head))


async def _gone_within(app: AppCtx, deadline: float) -> bool:
    """`_endpoint_gone`, within the stop's budget (out of time: not known gone — the honest `draining` follows)."""
    try:
        return await asyncio.wait_for(_endpoint_gone(app), timeout=max(0.01, deadline - time.monotonic()))
    except TimeoutError:
        return False


async def _lost_command_refusal(app: AppCtx, eid: str, checks: list[SentCheck], fresh: bool,
                                deadline: float) -> EndpointStatus | None:
    """A command of ours whose result the client lost (its future failed on the client's side alone) that the SERVICE
    says is still queued or running: like a live task, releasing the block would not end it — the endpoint starts
    another block to run it, and spend continues after a false `down` — so the stop refuses, naming it. Only on that
    answer: one whose state cannot be read (no client yet after a restart — the release builds the login runner that
    looks it up —, or a record the service no longer returns) never blocks a stop: the stop releases, and names it in
    its `draining` while it cannot be read. Nor does one past its ceiling (`SentCheck.ceiling_at`: killed at its
    walltime once running, plus the grace a queued one gets). The ones that hold it (`warmth._lost_commands`) are the
    ones the D9 note and the block's clock read too (`warmth._lost_commands_on`), with the record's rows another
    process left. None: nothing holds the stop.

    With any command of ours still out — not seen ended, inside its ceiling or past it — on an endpoint whose manager
    reads offline (`_gone_within`; a status that cannot be read is not offline), nothing is released either: no cancel
    can be dispatched through it (a release queued there runs once it is back, maybe under the command), and refusing
    until the ceiling only loops. It answers `draining`, spend NOT stopped, naming the command and what ends it
    (`_offline_with_commands`), the shape and its clock left as a refusal leaves them (review round 1 of the
    lost-command follow-up: one offline read had let the stop release under a running command and bank the block to
    now; offline throughout, it answered `down` with spend not stopped)."""
    cmds = [c for c in checks if c.what == "command" and warmth._check_key(c) not in app.resolved_checks]
    if not cmds:
        return None
    states = await warmth._check_states(cmds, _lookup_client(app),
                                        min(warmth._LOOKUP_TIMEOUT_S, deadline - time.monotonic()),
                                        known=app.resolved_checks, drop_no_id=fresh)
    out = [c for c, st in zip(cmds, states, strict=True) if st not in ("ok", "failed", "unsent")]
    if out and await _gone_within(app, deadline):
        return _offline_with_commands(app, eid, out)
    holding = {id(c) for c in warmth._lost_commands(app, out)}       # inside their ceiling
    live = [c for c, st in zip(cmds, states, strict=True) if st == "pending" and id(c) in holding]
    if not live:
        return None
    what, plural = _check_words(live, queue_word(app))
    it = "them" if plural else "it"
    rt = app.shapes.get(DEFAULT_SHAPE)
    return EndpointStatus(
        status="up", block_state="warm" if rt is not None else "cold", endpoint_id=eid,
        block_job_id=rt.block.job if rt is not None else None, spend_stopped=False,
        notice=(f"can't stop yet: {what} may still be running on the block. Releasing the block now would not end "
                f"{it} — the endpoint would start another block to run {it} and spend would continue after a false "
                f"'down'. {'Their results' if plural else 'Its result'} cannot be fetched (poll_task cannot return "
                f"{it}): call stop_endpoint again once {'they have' if plural else 'it has'} had time to finish, or "
                f"teardown_endpoint ends {it} now (the user's call)."),
    )


def _offline_with_commands(app: AppCtx, eid: str, cmds: list[SentCheck]) -> EndpointStatus:
    """The stop's answer with commands of ours still out on an endpoint that reads offline (`_lost_command_refusal`):
    `draining`, spend NOT stopped, nothing released. What ends it is the commands' own end, or the user's cancel of the
    block's job where the record names one; the block stays as it was (its shape, and its clock running)."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    job = rt.block.job if rt is not None else None
    what, plural = _check_words(cmds, queue_word(app))
    cancel = (f" The user can end that block now with {warmth._cancel_words(job, scheduler_of(app))}."
              if job else "")
    st = _draining(app, eid, _unconfirmed_notice(
        "offline_commands", what=what, it="they" if plural else "it", ends="end" if plural else "ends",
        them="them" if plural else "it", cancel=cancel))
    st.block_state = "warm" if rt is not None else "cold"
    st.block_job_id, st.spend_stopped = job, False
    return st


def _store_problem_note(problem: str | None) -> str:
    """The sentence a stop adds when the record of our checks on disk cannot be trusted (state.SentCheckStore)."""
    if not problem:
        return ""
    return (f" hpc-bridge's record of the checks it sent to this endpoint cannot be trusted — {problem} — so a check "
            "still queued there may go unseen; teardown_endpoint ends every one of them (the user's call).")


def _lookup_client(app: AppCtx) -> Any:
    """An SDK Client to look up a task read back from disk (it has none of its own): any runner of this binding's —
    the login shape's first, which the release itself just used."""
    for name in ("login", DEFAULT_SHAPE):
        runner = getattr(app.shapes.get(name), "runner", None)
        client = getattr(runner, "task_client", lambda: None)() if runner is not None else None
        if client is not None:
            return client
    return None


async def _bounded_release(app: AppCtx, eid: str, run_login: Any, deadline: float) -> tuple[bool, str]:
    """One release, within what is left of the call's budget."""
    left = deadline - time.monotonic()
    if left <= 0:
        return False, _OUT_OF_TIME
    try:
        return await asyncio.wait_for(scheduler_ops._release_blocks_over_login(app, eid, run_login), timeout=left)
    except TimeoutError:
        return False, _OUT_OF_TIME


async def _release_until_settled(app: AppCtx, eid: str, checks: list[SentCheck], wait_s: float,
                                 deadline: float, *, fresh: bool = False) -> _Settled:
    """Release this endpoint's blocks, and — for up to `wait_s` while a task of ours is still queued — release again
    and look again every `_SETTLE_STEP_S`: a pilot that lands is cancelled, and a fresh user endpoint whose first pilot
    was cancelled (or died) gives our check up. A check that RAN meanwhile ran on a block that came up for it, and a
    batch row whose block had ended may have had one started just before it was given up: one more release cancels that
    block. Everything — releases and lookups — within the call's `deadline`."""
    run_login = commands._login_runner(app)
    wait_until = min(time.monotonic() + wait_s, deadline - _SETTLE_RESERVE_S)
    cancelled: list[str] = []
    ran = False
    released_at: float | None = None
    rows = {warmth._check_key(c) for c in checks if c.what == "row" and not warmth._locally_resolved(c)
            and warmth._check_key(c) not in app.resolved_checks}   # still counted when the first release begins
    while True:
        began = time.monotonic()
        confirmed, detail = await _bounded_release(app, eid, run_login, deadline)
        if confirmed:
            released_at = began
        cancelled += [j for j in scheduler_ops._released_jobs(detail) if j not in cancelled]
        states = await warmth._check_states(checks, _lookup_client(app),
                                            min(warmth._LOOKUP_TIMEOUT_S, deadline - time.monotonic()),
                                            known=app.resolved_checks, drop_no_id=fresh)
        ran = ran or any(st == "ok" and c.what != "row" for c, st in zip(checks, states, strict=True))
        if not confirmed or not any(st in ("pending", "unknown") for st in states) or time.monotonic() >= wait_until:
            break
        await _sleep(min(_SETTLE_STEP_S, max(0.0, wait_until - time.monotonic())))
    given_up = any(st not in ("pending", "unknown") and warmth._check_key(c) in rows
                   for c, st in zip(checks, states, strict=True))
    if (ran or given_up) and confirmed:  # a block came up for a check during the stop, or may have for a row
        began = time.monotonic()
        confirmed, detail = await _bounded_release(app, eid, run_login, deadline)
        if confirmed:
            released_at = began
        cancelled += [j for j in scheduler_ops._released_jobs(detail) if j not in cancelled]
    if confirmed:
        detail = f"released {' '.join(cancelled)}" if cancelled else "released none"
    return _Settled(confirmed, detail, states, ran, released_at)
_EVIDENCE_RESERVE_S = 10.0


async def _settle_by_evidence(app: AppCtx, eid: str, checks: list[SentCheck], states: list[warmth.CheckState],
                              deadline: float) -> tuple[list[warmth.CheckState], dict[str, scheduler_ops.UepEvidence],
                                                        str | None]:
    """The checks a stop's wait left `pending` (or `unknown`), read on the login node: a check is `lost` when its own
    compute user endpoint received it and failed it with bad state, and that user endpoint has stopped for good —
    gone, and its manager neither reviving nor restarting it (scheduler_ops: what the evidence rules out, and how). The
    service lists such a check as queued only because that endpoint's report of its failure never left
    (globus-compute-endpoint 4.18 stops its result publisher without blocking, right after bad state). Nothing else
    changes a state.

    Only when EVERY task still waiting is a check the service registered (a task id first seen here at a known time)
    that names its block request. Otherwise nothing can make this stop `down`, so nothing is run: a command whose result
    the client lost runs the user's work — whatever its user endpoint's fate, a stop must not say it ended (the stop
    names it, and teardown_endpoint ends it); a check with no block request (an endpoint configured before this change,
    an older record) has no user endpoint to find; and one with no task id may still be on its way to the service,
    where it would have the manager start that user endpoint again. The checks are dated by when their task id was
    first seen (`SentCheck.taken_at`), never by the submit, which only queues them in the SDK. One command for all of
    them over the free login shape (AMQP, no SSH), bounded by what is left of the call's budget; a stop's wait need not
    have run first — the command itself asks that each check be old enough (`scheduler_ops._EVIDENCE_SETTLED_S`), so a
    short `HPC_BRIDGE_STOP_CHECK_WAIT_S` does not loosen it. An age is measured on this process's monotonic clock from
    when the task id was seen here (`SentCheck.taken_mono`), else — read back from disk — on the wall clock.

    What it still takes on trust, from the Globus Compute service: a wrong `down` would need BOTH the service
    delivering the task to that user endpoint's queue more than about a second after returning its task id (so it could
    arrive while that endpoint quiesced, and not be acked) AND its start request reaching the manager more than 35 s
    late (so the restart it causes comes after this look). The caller looks only where a new life starts no block by
    itself (`init_blocks` 0), so a restart without our task bills nothing. Returns the states, each check's evidence by
    its key, and why the evidence settled nothing (None: not looked, or all settled)."""
    waiting = [c for c, st in zip(checks, states, strict=True) if st in ("pending", "unknown")]
    if not waiting or any(c.what != "check" or c.block is None or c.tid is None or c.taken_at is None
                          for c in waiting):
        return states, {}, None
    budget = min(bring_up._EVIDENCE_TIMEOUT_S, deadline - time.monotonic() - _EVIDENCE_RESERVE_S)
    if budget < bring_up._EVIDENCE_MIN_S:
        return states, {}, "this stop had no time left to look"
    # each check's age, read BEFORE the command is sent: the login node's clock is read after it, so the check is
    # never placed earlier on it than the service took it
    now, mono = time.time(), time.monotonic()
    wanted = [(warmth._check_key(c), c.block, (mono - c.taken_mono) if c.taken_mono is not None else (now - c.taken_at))
              for c in waiting if c.block is not None and c.taken_at is not None]
    try:
        cmd = scheduler_ops._uep_evidence_cmd(eid, [b for _, b, _ in wanted])
    except ValueError:  # an endpoint id that is not a UUID: no command is built from it
        return states, {}, None
    try:
        out = await asyncio.wait_for(commands._login_runner(app)(cmd), timeout=budget)
    except TimeoutError:
        return states, {}, "the login node did not answer in time"
    if out.phase != "complete" or out.exit_code != 0:
        return states, {}, "the login channel was cold or busy"
    found = scheduler_ops._read_uep_evidence(out.stdout or "", eid, wanted)
    new = [("lost" if st in ("pending", "unknown") and (ev := found.get(warmth._check_key(c))) is not None and ev.lost
            else st) for c, st in zip(checks, states, strict=True)]
    why = next((ev.why for ev in found.values() if not ev.lost), None)
    return new, found, why


def _orphaned_stop(app: AppCtx, eid: str, pending: list[SentCheck], *, unknown: bool = False,
                   store_problem: str | None = None, job: str | None = None) -> EndpointStatus:
    """The login endpoint is OFFLINE/gone (the #44 liveness check poll_task got, applied here — found in review): "call
    again in a few seconds" would loop forever. A block whose manager is gone exits on its own (workers lose their
    manager). Our tasks are KEPT (in memory and on disk): an OFFLINE status can be transient, and a task of ours still
    queued there can start a block once the endpoint is back — a later stop sees it.

    So `down` only as a confirmed release's is: no task of ours `pending` (not known resolved; `unknown`: one's state
    could not be read), the record of them trusted (`store_problem`) and no batch submit of unknown fate
    (`live_work.unknown_note`). Otherwise `draining` (`offline_queued`): what may still start a block, that nothing
    starts one while the endpoint is offline and a restart of it (connect_facility) is what would, that
    teardown_endpoint ends it now (over SSH), and how the user finds such a block and ends it by its job id once the
    endpoint is back. `job`: the bound block's scheduler job, read before the release dropped its shape — named once,
    with the user's own check and cancel of it, as `_offline_with_commands` names it. `spend_stopped` false while a
    task of ours is pending there (its state unread included: the side that errs high), else None (the record or a
    batch submit leaves it unknown).
    Follow-ups 2026-12-06: it answered `down` with a check of ours queued on the offline endpoint."""
    queued: list[str] = []
    plural = False
    if pending:
        what, plural = _check_words(pending, queue_word(app))
        where = "queued or running" if any(c.what == "command" for c in pending) else "queued"
        is_ = "may still be" if unknown else ("are still" if plural else "is still")
        read = f" ({'their' if plural else 'its'} state could not be read from the service)" if unknown else ""
        queued.append(f"{what} {is_} {where} there{read}")
    if store_problem:
        queued.append(f"hpc-bridge's record of the checks it sent to this endpoint cannot be trusted — {store_problem} "
                      "— so a check of an earlier session may still be queued there")
    if (unknown_batch := live_work.unknown_note(app)) is not None:
        queued.append(unknown_batch)
    rows_only = len(queued) == 1 and bool(pending) and all(c.what == "row" for c in pending)
    if not queued:
        return EndpointStatus(
            status="down", block_state="cold", endpoint_id=eid,
            notice=("the login endpoint is OFFLINE — the cancel cannot be dispatched through it (ORPHANED). "
                    "A block without its manager exits on its own; nothing is spending through hpc-bridge, and no "
                    "task of ours is queued there. Do not call stop_endpoint again while it is offline; "
                    "connect_facility stands the endpoint up afresh."),
        )
    cancel, check, by_user = _scheduler_cmds(scheduler_of(app))
    on_record = (f" The block hpc-bridge started there before, job {job}, may still be listed: the user checks it with "
                 f"`{check.format(job=job)}` and ends it with `{cancel.format(job=job)}` in their own terminal on the "
                 "facility." if job else "")
    until = max((c.ceiling_at or 0.0 for c in pending), default=0.0)
    st = _draining(app, eid, _unconfirmed_notice(
        "offline_rows", what=what, it="them" if plural else "it", until=_wall_clock(until), job=on_record)
        if rows_only and until else _unconfirmed_notice(
        "offline_queued", what="; and ".join(queued),
        it="them" if plural or len(queued) > 1 or unknown_batch is not None else "it", job=on_record,
        listing=by_user.format(user="$USER"), cancel=cancel.format(job="<job>")))
    st.block_job_id = job
    st.spend_stopped = False if pending else None
    return st


@calls._fills_spend
async def _teardown_endpoint(app: AppCtx, jobs: str | None = None, campaigns: str | None = None,
                             swarms: str | None = None, agent: Agent = IMPLICIT) -> EndpointStatus:
    """teardown_endpoint (`_teardown_once`); a question it comes back with names the whole call (`_whole_call`).
    While another counted tool call is in flight it answers busy and changes nothing; from its check to its end, a
    counted call that starts is refused (sched_channel.rebind_guard) — except a call that only confirms a teardown
    already under way (`_awaits_teardown`: it awaits that task and starts nothing). Its own ops in the background are
    not counted: one that outlives its call's wait (`tearing_down`) clears the endpoint later, after the guard is
    released. A ledger that is there but could not be read ends the teardown where it was (`_ledger_unread`). Last, as a
    stop's: whether another call has the user's yes to a newer block (`_beside_a_newer_block`), and what can still bill
    of a campaign tied to no endpoint (`work_queue.beside_untied`)."""
    stops, asked, about = app.compute_stops, app.blocks_asked, _about(app, "teardown")
    try:
        if _awaits_teardown(app):
            st = await _teardown_once(app, jobs, campaigns, swarms, agent=agent)
        else:
            with sched_channel.rebind_guard(app, "teardown_endpoint", "") as other:
                if other is not None:
                    if app.state.endpoint_id is not None:   # it would tear one down: new calls are held off meanwhile
                        sched_channel.hold_new_calls(app, "teardown_endpoint", "")
                    return _in_flight_status(app, other, "Nothing was torn down")
                st = await _teardown_once(app, jobs, campaigns, swarms, agent=agent)
    except (LedgerError, sqlite3.Error) as exc:
        return _ledger_unread(app, "teardown", exc)
    await stewards.close_ended(app, budget_s=calls.STEWARD_CLOSE_S)   # what the teardown ended: its stewards' mailboxes
    st = _whole_call(app, st, "teardown", {"jobs": jobs, "campaigns": campaigns, "swarms": swarms})
    return work_queue.beside_untied(app, _beside_a_newer_block(app, st, stops, asked, "teardown"), "teardown", about)


def _torn_down(app: AppCtx) -> None:
    """A teardown's (or a facility endpoint's detach's) state clear: every shape dropped, its spend banked
    (`_drop_all_shapes`). Callers hold app.lock."""
    _drop_all_shapes(app, bank=True)


def _awaits_teardown(app: AppCtx) -> bool:
    """A teardown call now only awaits the teardown under way (or takes its unseen result: `_replayable_teardown`) and
    starts nothing — `_teardown_once`'s first branch, read the same way."""
    task = app.teardown_task
    return task is not None and (not task.done() or _replayable_teardown(app, task))


async def _teardown_once(app: AppCtx, jobs: str | None = None, campaigns: str | None = None,
                         swarms: str | None = None, agent: Agent = IMPLICIT) -> EndpointStatus:
    """One teardown: its answers checked by name; a teardown under way is awaited, never asked about again — one that
    finished for another endpoint (or a code gate since answered: `_replayable_teardown`) is cleared and this call
    asks (the branch's review round 2: it had started a new teardown of what is bound now, unasked); with nothing
    bound, what can still bill named (`_teardown_unbound`); else ONE read-only ask first — the stop's
    (`_stop_question`), Jobs-mode jobs included — of the endpoint bound when it was called, and then it acts on that
    endpoint alone (`_Act`: that endpoint, one deadline for all it does before it claims it, and what it did): a
    re-bind since is refused (`_teardown_rebound`), a kind that turned up since the ask is asked about while nothing
    has been done (`_teardown_late`), then the swarms, then the rest (`_teardown_endpoint_rest`)."""
    given = {"jobs": jobs, "campaigns": campaigns, "swarms": swarms}
    if (bad := _bad_answer(app, "teardown", given)) is not None:
        return bad
    task = app.teardown_task
    if task is not None and task.done() and not _replayable_teardown(app, task):
        app.teardown_task = None   # a stale result no call saw: not this endpoint's, so never a reason to skip the ask
    if app.teardown_task is not None:
        return await _teardown_endpoint_rest(app, jobs, campaigns)   # awaits it, and starts nothing new
    if app.state.endpoint_id is None:   # nothing to tear down: what can still bill, named; a store we seeded, removed
        st = _teardown_unbound(app, await _teardown_endpoint_rest(app, jobs, campaigns), agent)
        return _unused_yes_ended(app, await _teardown_seeded_store(app, st), "teardown")
    if (facility_caps(app).teardown_deletes_endpoint and app.login_flow is not None
            and await asyncio.to_thread(app.login_flow.login_required)):
        # no Globus login stored: its release and its reads ride Globus Compute — so admission stops, and nothing else
        # is done (never a manager stopped and deleted behind a block release that could not be sent). A facility
        # endpoint's teardown is local (a detach), and runs as ever
        async with app.lock:
            work_queue.pause_all(app, "teardown_endpoint was called: admission stops before anything is released")
            state = calls._standing_block(app, DEFAULT_SHAPE)
            rt = app.shapes.get(DEFAULT_SHAPE)
        st = _teardown_failed(app, app.state.endpoint_id, NO_LOGIN)
        st.block_state, st.block_job_id = state, calls._standing_job(rt)
        return st
    act = _Act(eid=app.state.endpoint_id, facility=app.facility, deadline=0.0, agent=agent)   # what it asks about
    if (ask := await _stop_question(app, "teardown", given, agent)) is not None:
        return ask   # nothing was changed: the one call that carries every answer tears down
    if act.moved(app):
        return _teardown_rebound(app, act)   # re-bound during the ask's read: nothing done, and nothing asked of it
    if (late := _teardown_late(app, campaigns)) is not None:
        return late   # it turned up during the ask's read: nothing has been done yet, so this is a question
    act.deadline = time.monotonic() + TEARDOWN_ACT_S
    q, kept, cancelled, act.short = await _swarms_for_stop(app, swarms, "teardown", agent, deadline=act.deadline,
                                                           act=act)
    if q is not None:
        return q   # a swarm that turned up since the ask: nothing has been done yet
    act.settled = {r["id"] for r in kept + cancelled}
    waiting = swarm_sched.close_waiting(app, {act.eid}, "teardown")   # nothing more starts there
    st = await _teardown_endpoint_rest(app, jobs, campaigns, act=act)
    st = _after_swarms(app, st, kept, cancelled) if (kept or cancelled) else st
    return _after_waiting(st, waiting, agent, "teardown")


TEARDOWN_ACT_S = 180.0   # what a teardown does before it claims its endpoint (its cancels and their waits), at most:
                         # with the claim's own wait (config.teardown_wait_s) after it, one tool call's ~300 s


class _Rebound(Exception):
    """The session was re-bound while a teardown acted (`_Act.check`): it does nothing more, and its answer says what it
    did (`_teardown_rebound`)."""


@dataclasses.dataclass
class _Act:
    """A teardown that acts, on the endpoint it asked about: that endpoint and facility, snapshotted before its ask — a
    parallel connect_facility that re-binds the session meanwhile is never acted on in its place (the branch's review
    rounds 1 and 2: a re-bind during the cancel's awaits was claimed, then the new endpoint's campaign aborted) — ONE
    deadline for all it does before the claim (`left`), and what it did (`did`, said by any refusal after it).
    `agent`: the caller (whose swarms it settles); `settled`: the swarms it kept or ended; `short`: those it was asked
    to end and did not reach (a re-bind came first: its refusal names them, review round 3)."""
    eid: str
    facility: Any
    deadline: float
    agent: Agent = IMPLICIT
    settled: set[str] = dataclasses.field(default_factory=set)
    did: list[str] = dataclasses.field(default_factory=list)
    short: list[dict] = dataclasses.field(default_factory=list)

    def left(self, cap: float) -> float:
        return max(0.5, min(cap, self.deadline - time.monotonic()))

    def moved(self, app: AppCtx) -> bool:
        """Whether the session is bound to another endpoint or facility than the one this teardown asked about."""
        return app.state.endpoint_id != self.eid or app.facility is not self.facility

    def check(self, app: AppCtx) -> None:
        """Before each thing it does, after every await: never act on an endpoint it did not ask about."""
        if self.moved(app):
            raise _Rebound


# What a teardown may claim (`_teardown_endpoint_blocks` checks it inside its lock): the endpoint of the act that asked
# about it (`_Act`), or nothing new (`_AWAIT_ONLY`: a call that asked nothing awaits a teardown under way, and starts
# none) — this call's context alone, as the release's keep scope rides its stop's (scheduler_ops.RELEASE_KEEP)
_AWAIT_ONLY = "await"
_TEARDOWN_OF: ContextVar[_Act | str | None] = ContextVar("hpc_bridge_teardown_of", default=None)


def _unanswered(app: AppCtx, campaigns: str | None) -> list[dict]:
    """The campaigns of a teardown's question, read now, where its answer is none it can take for them (`_takes`): it
    was not asked about one of them."""
    camps = work_queue.split_ends(app, work_queue.live_campaigns(app))[0]
    return [] if campaigns in _takes("teardown", camps)["campaigns"] else camps


def _teardown_late(app: AppCtx, campaigns: str | None) -> EndpointStatus | None:
    """A campaign here the teardown's answers do not cover (`_unanswered`) — one that turned up during its ask's
    read — asked about before anything is done (its question's "Nothing was done" is true then)."""
    if camps := _unanswered(app, campaigns):
        return work_queue.stop_question(app, camps, op="teardown")
    return None


def _teardown_unbound(app: AppCtx, st: EndpointStatus, agent: Agent) -> EndpointStatus:
    """A teardown with nothing bound tears nothing down ("no endpoint was up"), but is never `down` while work of ours
    can still bill (the branch's review round 1): the caller's own swarms, wherever they run, and every block
    hpc-bridge's record names (`earlier.on_record`: another session's, unverified) are named with the call that ends
    them — stop_endpoint, which reaches recorded endpoints with nothing bound, or the coordinator's cancel("swm-…"). It
    ends none of them. (Its Jobs-mode jobs: `sched_jobs.after_teardown`.) A ledger that could not be read may hold a
    swarm of the caller's: said so."""
    if st.status != "down" and st.status != "draining":
        return st
    words: list[str] = []
    rows: list[dict] = []
    try:
        rows = swarm_sched.for_stop(app, agent)   # nothing bound: the caller's own
    except LedgerError as exc:
        words.append(f"hpc-bridge's ledger could not be read ({type(exc).__name__}: {exc}), so a swarm of yours that "
                     "can still bill is not named here: call teardown_endpoint again.")
    blocks, kept, problem = earlier.on_record(app)
    if rows:
        st.swarms = [swarm_sched.info_of(r) for r in rows]
        named = ", ".join(f"{r['id']} (job {_swarm_native(app, r) or 'being submitted'} on {r.get('facility')})"
                          for r in rows)
        ends = [f'cancel("{r["id"]}")' for r in rows if agent.name and swarm_sched._coordinator(r) == agent.name]
        words.append(f"A swarm of yours can still bill: {named}. A teardown with nothing bound ends none: "
                     + (f"{' or '.join(ends)} ends it, or " if ends else "") + 'stop_endpoint(swarms="cancel").')
    if blocks:
        words.append(_earlier_teardown_unbound(blocks))
        st.block_job_id = st.block_job_id or next((b.job for b in blocks if b.job), None)
    for part in kept:
        words.append(part.notice or "")
        st.block_job_id = st.block_job_id or part.block_job_id
    if problem is not None:
        words.append(_earlier_unread_stop(problem))
    if not words:
        return st
    st.status = "draining"
    st.spend_stopped = False if rows or st.spend_stopped is False else None   # a swarm's job bills; a record: unread
    lead = (st.notice or "").strip()
    st.notice = " ".join([lead + ("" if not lead or lead.endswith(".") else ".")] + words).strip()
    return st


async def _teardown_seeded_store(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """A teardown with no endpoint bound (#219): a first bring-up that failed after it seeded the login node's token
    store left that store there (a refresh token: a bearer credential), and no endpoint's teardown would remove it.
    Where the bound facility's record says hpc-bridge placed it, it is removed as a teardown removes it (the facility's
    `remove_seeded_store`: never while any endpoint in that home has a pid file, never a store the record does not say
    is ours), and the answer says what was removed, or why not. Its SSH waits behind the bound teardown's gate
    (`_login_gate`): on a one-time-code facility with its sign-in closed, the user's own terminal first, and no login is
    sent. Under the session's lock, as a bring-up runs: none can seed or reuse the store meanwhile. Nothing bills either
    way, so the status is the teardown's."""
    remove = facility_ssh(app).remove_seeded_store
    seeded = facility_ssh(app).seeded_store
    if remove is None or seeded is None or st.status not in ("down", "draining"):
        return st
    host = facility_meta(app).alias or "the login node"
    report: dict | None
    async with app.lock:
        if app.state.endpoint_id is not None or app.teardown_task is not None:
            return st   # an endpoint came up meanwhile: the store is its own now, and its teardown removes it
        try:
            ours = seeded()   # local: no SSH, and no sign-in asked for, unless there is a store of ours to remove
        except OSError as exc:
            report = {"unknown": str(exc)}
        else:
            if not ours:
                return st
            gate = await _login_gate(app, app.facility)
            try:
                report = await remove() if gate is None else {"host": host, "gate": gate}
            except OSError as exc:
                report = {"unknown": str(exc)}
    if report is None:
        return st
    host = report.get("host") or host
    copy = f"The Globus token copy hpc-bridge placed on {host}"
    failed = (f"{copy} could NOT be removed ({{}}); hpc-bridge's record keeps it, so teardown_endpoint removes it once "
              "the login node answers.")
    if "unknown" in report:
        words = (f"Whether hpc-bridge placed a Globus token store on the login node is not known (its local record "
                 f"could not be read: {report['unknown']}), so none was removed — it may be the user's own.")
    elif "gate" in report:
        kind, said = report["gate"]
        words = (f"{copy} is still there: removing it needs an SSH connection to the login node, which is not open. "
                 f"{said}" if kind == "code" else failed.format(said))
    elif report.get("removed"):
        words = (f"{copy} (~/.globus_compute/storage.db) was removed: no globus-compute endpoint there had a pid file, "
                 "so no manager was using it.")
        if report.get("record_error"):
            words += f" But hpc-bridge's local record of it was not updated: {report['record_error']}."
    elif report.get("manager"):
        words = (f"{copy} was NOT removed: {report.get('error')}, so a globus-compute process may be running in that "
                 "home and using it (every endpoint there shares the store, and a live one touches its pid file every "
                 "15 s). If it is an endpoint's manager, a teardown of that endpoint stops it. If no globus-compute "
                 "process runs there (a stale pid file a killed worker left), remove that file, then call "
                 "teardown_endpoint again.")
    else:
        words = failed.format(report.get("error"))
    lead = (st.notice or "").strip()
    st.notice = " ".join([lead + ("" if not lead or lead.endswith(".") else ".")] + [words]).strip()
    return st


async def _teardown_endpoint_rest(app: AppCtx, jobs: str | None = None, campaigns: str | None = None, *,
                                  act: _Act | None = None) -> EndpointStatus:
    """A teardown that acts (`act`: the endpoint it asked about, and its one deadline; None — nothing bound, or a
    teardown already under way — acts on nothing before the claim). It asked first, in one question
    (`_stop_question`), and acts only on the call that carries every answer. Our Jobs-mode jobs outlive the endpoint:
    jobs="cancel" ends them before it goes (`_teardown_cancel_jobs`: the cancel rides its login channel) — and when the
    cancel did not go to each of them, nothing is torn down (`sched_jobs.cancel_refused`); jobs="keep" leaves them
    billing.
    On an endpoint hpc-bridge stood up, campaigns="cancel" aborts each campaign (a teardown ends a tied one's pool with
    the endpoint; "keep" is the stop's there). An untied one's blocks are jobs of their own: "cancel" ends them before
    the endpoint goes, and where the cancel did not go nothing is torn down (`_teardown_end_untied`); "keep" pauses it
    and cancels its blocks that have not started (`_teardown_keep_untied`): it finishes what it has out. A kind that
    turned up while it acted — one its answers do not end — is never ended unasked, nor asked about as if nothing had
    been done: nothing is torn down, and the answer says what was done (`_teardown_not_done`). Each act checks first
    that the session is still bound to the endpoint it asked about (`_Act.check`: after every await, the claim's lock
    included), or it does nothing more and says what it did (`_teardown_rebound`); what ends with no await before the
    claim — a facility endpoint's campaigns drained — goes after the last check of late work, so a refusal there never
    follows it unsaid (the branch's review round 2). Then the claim, of the endpoint it asked about alone, and the
    answer names each job of ours that can still bill (`_teardown_jobs`, `sched_jobs.after_teardown`; never `down`
    while one does, nor while an approved hand submit is still open). With no `act` it starts no teardown: it awaits
    the one under way, or tears nothing down (`_AWAIT_ONLY`)."""
    cancel: sched_jobs.StopCancel | None = None
    ended: list[CancelResult] = []   # the untied campaigns it ended first
    try:
        if act is not None:
            act.check(app)   # re-bound since its swarms were settled
        if act is not None and jobs == "cancel":
            cancel = await _teardown_cancel_jobs(app, act)
            if cancel.failed or cancel.error:
                return sched_jobs.cancel_refused(app, cancel, eid=act.eid)
            if cancel.sent:
                natives = {j["id"]: j.get("native_id") for j in cancel.rows}
                act.did.append("the cancel went to Jobs-mode job(s) "
                               + ", ".join(f"{i} ({natives.get(i) or 'by its name'})" for i in cancel.sent))
        if act is not None and campaigns == "cancel":
            # each its own act: never one of an endpoint bound since (review round 2); the untied first, whose cancel
            # not going stops the teardown before any other is aborted
            for c in sorted(work_queue.split_ends(app, work_queue.live_campaigns(app))[0],
                            key=lambda c: not c.get("untied")):
                act.check(app)
                if c.get("untied"):
                    res = await _teardown_end_untied(app, act, c)
                    if isinstance(res, EndpointStatus):
                        return res
                    ended.append(res)
                    continue
                try:
                    await asyncio.wait_for(work_queue.stop_cancel(app, [c]), act.left(120.0))
                except TimeoutError:   # its pool ends with the endpoint all the same: the teardown stops every UEP
                    print("hpc-bridge: the teardown's campaign abort did not finish in its time", file=sys.stderr)
                act.did.append(f"campaign {c['id']} aborted")
        if act is not None and campaigns == "keep":
            await _teardown_keep_untied(app, act)
        if act is not None and (no := _teardown_not_done(app, act, campaigns)) is not None:
            return no
        # no await from here to the claim: what ends now is ended on the endpoint the last check found bound;
        # a facility endpoint's campaigns: drained before the detach, and named in its answer (phase 3b, fix round 1)
        fac_camps = work_queue.split_ends(app, work_queue.live_campaigns(app))[1] if act is not None else []
        work_queue.stop_keep(app, fac_camps)
        if fac_camps and act is not None:
            act.did.append(f"campaign(s) {', '.join(c['id'] for c in fac_camps)} drained (nothing more is admitted)")
        # told to keep them: every campaign here is an untied one then, or `_teardown_not_done` had refused
        kept = (work_queue.split_ends(app, work_queue.live_campaigns(app))[0]
                if act is not None and campaigns == "keep" else [])
        work_queue.stop_keep(app, kept)   # one that turned up since `_teardown_keep_untied`
        # what the answer needs that the claim clears, read before it
        hands = sched_jobs.open_hands(app)
        reach = sched_jobs.reachable(app) or app.state.endpoint_id is None
        sched = scheduler_of(app)
        no_cancel = ("a teardown of this endpoint was already under way" if app.teardown_task is not None else
                     "nothing is bound here — connect_facility to their facility first")
        jobs_ledger = _teardown_admission(app)
        claim = _TEARDOWN_OF.set(act if act is not None else _AWAIT_ONLY)
        try:
            st = await _teardown_endpoint_blocks(app)
        finally:
            _TEARDOWN_OF.reset(claim)
    except _Rebound:
        return _teardown_rebound(app, act)
    billing, unread = await _teardown_jobs(app, jobs_ledger)
    st = work_queue.after_stop_drained(app, st, fac_camps, campaigns) if fac_camps else st
    st = work_queue.after_teardown(st, kept, ended)
    return sched_jobs.after_teardown(app, st, billing, unread, choice=jobs, cancel=cancel, no_cancel=no_cancel,
                                     open_hands=hands, reach=reach, sched=sched)


async def _teardown_end_untied(app: AppCtx, act: _Act, camp: dict) -> CancelResult | EndpointStatus:
    """teardown_endpoint(campaigns="cancel") for a campaign tied to no endpoint, before the claim: the cancel of its
    blocks rides the login channel the teardown removes. It is aborted; then, once the cancel went, the scheduler is
    asked until none of its blocks is listed, at most JOBS_GONE_S, all within the teardown's one deadline. Its abort's
    answer where nothing of it bills or the cancel went (the teardown goes on, and its answer names what is not
    confirmed gone: `work_queue.beside_untied`); where neither is so, the teardown's own answer: NOTHING is torn
    down."""
    cid, why = camp["id"], "the scheduler did not answer in time"
    out: CancelResult | None = None

    async def abort() -> CancelResult | None:
        return next(iter(await work_queue.stop_cancel(app, [camp], deadline=time.monotonic() + act.left(120.0))), None)

    try:
        out = await abort()
        end = min(time.monotonic() + JOBS_GONE_S, act.deadline)
        while (out is not None and out._went == "sent" and out.status != "down" and not act.moved(app)
               and time.monotonic() < end):
            await asyncio.sleep(max(0.0, min(JOBS_GONE_POLL_S, end - time.monotonic())))
            if act.moved(app):
                break
            if not await asyncio.wait_for(work_queue.blocks_listed(app, camp), act.left(40.0)):
                out = await abort() or out   # gone: its rows are settled on that, and it is closed
                break
    except Exception as exc:  # noqa: BLE001 - what was sent before it stands; what it leaves up is read below
        why = ("the scheduler did not answer in time" if isinstance(exc, TimeoutError) else
               f"{type(exc).__name__}: {exc}")
        print(f"hpc-bridge: the teardown's cancel of campaign {cid} failed ({why})", file=sys.stderr)
    went = out is not None and out._went == "sent"
    act.did.append(f"campaign {cid} was aborted (nothing more is admitted)"
                   + (", and the cancel went to its blocks" if went else ""))
    act.check(app)
    if out is not None and (went or not work_queue.blocks_up(app, camp)):
        return out
    if out is not None:
        why = "its scheduler did not confirm it" if out._went == "maybe" else "nothing took it there"
    if not work_queue.blocks_up(app, camp):
        return CancelResult(id=cid, status="draining", mode="abort", notice=f"{cid}: its abort was cut short ({why})")
    return EndpointStatus(status="up", endpoint_id=act.eid, spend_stopped=False,
                          **sched_jobs.session_block(app, act.eid), notice=(
        f"TEARDOWN NOT DONE — nothing was torn down: {work_queue.cancel_not_gone(app, camp, why)} This call had "
        f"already done this: {'; '.join(act.did)}. Call teardown_endpoint(campaigns=\"cancel\") again to try again; "
        "if the user says to leave them billing, teardown_endpoint(campaigns=\"keep\")."))


async def _teardown_keep_untied(app: AppCtx, act: _Act) -> None:
    """teardown_endpoint(campaigns="keep") for each campaign tied to no endpoint, before the claim: it is paused, and
    its blocks still in the queue are cancelled over the login channel the teardown removes. One that is not confirmed
    gone does not hold the teardown up: the answer names it (`work_queue.beside_untied`)."""
    for c in work_queue.split_ends(app, work_queue.live_campaigns(app))[0]:
        if not c.get("untied"):
            continue
        act.check(app)
        act.did.append(f"campaign {c['id']} paused (nothing more is admitted), and a cancel sent for its blocks that "
                       "had not started")
        try:
            with sched_channel.bound_call(app, facility=act.facility, endpoint=act.eid, given=True):
                await asyncio.wait_for(work_queue.keep_untied(app, c), act.left(60.0))
        except Exception as exc:  # noqa: BLE001 - what is still up is named in the answer
            print(f"hpc-bridge: the teardown's cancel of the queued blocks of campaign {c['id']} failed "
                  f"({type(exc).__name__}: {exc})", file=sys.stderr)
    act.check(app)


def _teardown_not_done(app: AppCtx, act: _Act, campaigns: str | None) -> EndpointStatus | None:
    """Read again before the claim, with no await after it: work the teardown's answers do not end that turned up
    while it acted (a swarm not settled, a campaign its answer does not cover), or a session re-bound meanwhile to
    another endpoint than the one it asked about (`act`: `_teardown_rebound`). Either way NOTHING is torn down — a
    teardown would end the late work unasked, or the wrong endpoint — and the answer says what this call did
    (`act.did`) and how to go on: never "Nothing was done" once it has acted (the branch's review round 1: a race guard
    asked after an abort, and a re-bind during the cancel was claimed). Its block as it is (`sched_jobs.session_block`).
    None: the claim may go ahead."""
    if act.moved(app):
        return _teardown_rebound(app, act)
    done = (" This call had already done this: " + "; ".join(act.did) + "." if act.did else "")
    late = []
    if swarms_late := [r["id"] for r in swarm_sched.for_stop(app, act.agent) if r["id"] not in act.settled]:
        late.append(("swarms", f"swarm(s) {', '.join(swarms_late)}"))
    if camps := _unanswered(app, campaigns):
        late.append(("campaigns", f"campaign(s) {'; '.join(c['id'] for c in camps)}"))
    if not late:
        return None
    kinds = ", ".join(k for k, _w in late)
    return EndpointStatus(status="up", endpoint_id=act.eid, spend_stopped=False,
                          **sched_jobs.session_block(app, act.eid), notice=(
        f"TEARDOWN NOT DONE — nothing was torn down: {'; '.join(w for _k, w in late)} turned up after this teardown's "
        f"question, so it was never asked about, and a teardown would end it unasked.{done} Ask the user about it, "
        f"then call teardown_endpoint again with an answer for {kinds} (\"cancel\" ends it with the endpoint), or "
        "stop_endpoint to keep it."))


def _teardown_rebound(app: AppCtx, act: _Act | None) -> EndpointStatus:
    """A teardown refused because what is bound now is not what it asked about: the session was re-bound while it
    acted (`act`, re-read after every await and in the claim's lock), or — a call that asked nothing (`act` None:
    nothing was bound, or a teardown was under way) — an endpoint is bound now that no question asked about. NOTHING
    is torn down: the answer says what this call did (`act.did`; its swarms, `_after_swarms`), what it was asked to end
    and never reached (`act.short`: a swarm still open, review round 3), and how to go on (the branch's review round
    2)."""
    now = app.state.endpoint_id
    if act is None:
        return EndpointStatus(status="up", endpoint_id=now, spend_stopped=False, **sched_jobs.session_block(app, now),
                              notice=(
            f"TEARDOWN NOT DONE — nothing was torn down: this call asked nothing (when it came, nothing was bound or a "
            f"teardown was under way), and endpoint {now or 'nothing'} is bound now (a connect_facility meanwhile), "
            "which no question asked about. Call teardown_endpoint again: it asks first."))
    done = (" This call had already done this: " + "; ".join(act.did) + "." if act.did else "")
    rows = [ledger_session.ledger_of(app).swarm(r["id"]) or r for r in act.short]
    short = (" " + _short_swarms(rows, act.agent, "the re-bind came before its end") if rows else "")
    return EndpointStatus(status="up", endpoint_id=act.eid, spend_stopped=False,
                          **sched_jobs.session_block(app, act.eid), swarms=[swarm_sched.info_of(r) for r in rows],
                          notice=(
        f"TEARDOWN NOT DONE — nothing was torn down: this teardown was asked of endpoint {act.eid}, and since then "
        f"this session was bound to {now or 'nothing'} instead (a connect_facility meanwhile).{done}{short} Call "
        "teardown_endpoint again to tear down what is bound now, once the user has said so."))


JOBS_GONE_S = 60.0      # a teardown that cancels our jobs reads the scheduler this long for them to be gone…
TEARDOWN_READ_S = 20.0  # …and its accounting this long, once, for a block no worker ever answered on
JOBS_GONE_POLL_S = 2.0  # …this often: once its endpoint is deleted nothing here can read them (swarm_sched.GONE_WAIT_S)


async def _teardown_cancel_jobs(app: AppCtx, act: _Act) -> sched_jobs.StopCancel:
    """`_teardown_cancel`, every send of it — the reads, the cancel and its listing, each pass's `relist` — bound to the
    endpoint the teardown asked about (`act`; sched_channel.CALL_ENDPOINT, review round 2 of the follow-up PR)."""
    with sched_channel.bound_call(app, facility=act.facility, endpoint=act.eid, given=True):
        return await _teardown_cancel(app, act)


async def _teardown_cancel(app: AppCtx, act: _Act) -> sched_jobs.StopCancel:
    """teardown_endpoint(jobs="cancel"), before the teardown claims its endpoint: the cancel rides that endpoint's login
    channel, which the teardown removes. Nothing more is admitted; what an approved hand submit left is adopted; ONE
    cancel goes to this facility's jobs of ours (`sched_jobs.cancel_for_stop`: what went to each, and what did not and
    why; another facility's cannot be reached from here); then, when a cancel went, the scheduler is read until it lists
    none of them, at most JOBS_GONE_S. All of it within the teardown's one deadline (`act.left`; the branch's review
    round 1: its fixed timeouts and its wait had added up past a tool call's window), and each step on the endpoint it
    asked about (`act.check` after each await: a re-bind sends no cancel to what is bound now — review round 2). What
    it did (`sched_jobs.StopCancel`): `error` when the cancel or its read failed as a whole, so nothing is torn down
    (`sched_jobs.cancel_refused`); `unconfirmed` when the read after it failed — the answer names whatever can still
    bill (`sched_jobs.after_teardown`). The awaits here come before the claim, as a campaign's or a swarm's cancel at a
    teardown do: only on this answer."""
    left = act.left
    live: list[dict] = []
    try:
        governance.close_admission(app)
        await asyncio.wait_for(sched_jobs.reconcile_pending(app, budget_s=min(20.0, left(20.0))), left(25.0))
        live = await asyncio.wait_for(sched_jobs.billing_jobs(app, reconcile=False), left(40.0))
        act.check(app)   # re-bound during these reads: no cancel goes to what they read (review round 2)
        if not live:
            return sched_jobs.StopCancel()
        out = await asyncio.wait_for(sched_jobs.cancel_for_stop(app, live), left(25.0))
    except _Rebound:
        raise
    except Exception as exc:  # noqa: BLE001 - a timeout too: no cancel is said to have gone, and nothing is torn down
        why = ("the scheduler did not answer in time" if isinstance(exc, TimeoutError) else
               f"{type(exc).__name__}: {exc}")
        print(f"hpc-bridge: the teardown could not cancel our jobs ({why})", file=sys.stderr)
        mine = sched_jobs.cancellable(app, live) or live
        return sched_jobs.StopCancel(rows=live, failed={j["id"]: why for j in mine}, error=why)
    end = min(time.monotonic() + JOBS_GONE_S, act.deadline)
    first = True
    try:
        while out.sent and not out.failed and time.monotonic() < end and not act.moved(app):   # refused: no teardown
            if not first:   # the listing read again each pass: a job still exiting at the cancel ends once unlisted
                await asyncio.wait_for(sched_jobs.relist(app, out), max(0.5, min(20.0, end - time.monotonic())))
                if act.moved(app):   # re-bound during it: what it listed is not this endpoint's
                    break
            first = False
            still = await asyncio.wait_for(sched_jobs.billing_jobs(app, reconcile=False),
                                           max(0.5, min(40.0, end - time.monotonic())))
            still = sched_jobs.unlisted_ended(app, out, still)   # one the cancel's (or a pass's) listing lists no more
            if not {j["id"] for j in still} & set(out.sent):
                break
            await asyncio.sleep(max(0.0, min(JOBS_GONE_POLL_S, end - time.monotonic())))
    except Exception as exc:  # noqa: BLE001 - the cancel went; whether they are gone was not read
        out.unconfirmed = ("the scheduler did not answer in time" if isinstance(exc, TimeoutError) else
                           f"{type(exc).__name__}: {exc}")
    return out


def _teardown_admission(app: AppCtx) -> tuple[bool, str | None]:
    """A teardown and our Jobs-mode jobs (submit_job's, adopted hand submits): they are the scheduler's, under their
    envelope, and outlive the endpoint — only jobs="cancel" ends them, before it goes (`_teardown_cancel_jobs`) — and
    as after a stop nothing more is admitted into this facility's envelopes (`close_admission`), with no await: nothing
    runs before the teardown claims its endpoint. (is there a ledger to read them from; why it could not be opened). No
    ledger means none — there is no ledger file, or none can be kept on this state dir (`NoLedgerHere`) — and a
    single agent's teardown never makes one; a ledger that is there but will not open is never taken for none."""
    from .state import _state_dir

    if app.ledger is None and not (_state_dir() / "ledger.sqlite3").exists():
        return False, None
    try:
        ledger_session.ledger_of(app)   # opened here: a ledger that will not open is a read that failed, never "none"
        governance.close_admission(app)
    except NoLedgerHere:
        return False, None
    except Exception as exc:  # noqa: BLE001 - said in the answer, which is then never `down`
        print(f"hpc-bridge: the teardown could not open the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return True, f"{type(exc).__name__}: {exc}"
    return True, None


async def _teardown_jobs(app: AppCtx, ledger_: tuple[bool, str | None]) -> tuple[list[dict], str | None]:
    """What of our Jobs-mode jobs can still bill, read once the teardown has claimed its endpoint (review round 1: a
    read before the claim was a window a parallel connect_facility could retarget it in): the ledger's view, never the
    meter — the teardown's login-node ops own the login channel, and once they ran there is none. It can name a job
    that ended since the last tick, never leave out one that bills. (the jobs, or why they were not read: None when
    they were.)"""
    there, why = ledger_
    if not there or why is not None:
        return [], why
    try:
        live = await asyncio.wait_for(sched_jobs.billing_jobs(app, reconcile=False, fresh=False), 40.0)
    except TimeoutError:
        return [], "the read did not finish in time"
    except Exception as exc:  # noqa: BLE001 - said in the answer, which is then never `down`
        print(f"hpc-bridge: the teardown could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return [], f"{type(exc).__name__}: {exc}"
    return live, None


async def _teardown_endpoint_blocks(app: AppCtx) -> EndpointStatus:
    """FULLY tear the endpoint down: release the billed block, then `gce stop` + delete the login
    manager over SSH (the facility's `teardown()`), and clear ALL shape/state so nothing lingers.
    The rare, explicit 'destroy it' op — normally the login endpoint STAYS ONLINE for zero-SSH reuse
    and costs nothing; a later run_shell would re-bootstrap a fresh endpoint from scratch.

    The SSH ops run in a task (`app.teardown_task`): this call waits `config.teardown_wait_s()` (60 s) for them and
    otherwise returns `tearing_down`; calling again waits again / reports the finished result.

    Everything that decides WHAT is torn down happens in ONE locked section with no await before it: the SSH
    teardown is claimed and snapshotted there (the task then runs on that facility and endpoint, whatever a
    parallel connect_facility binds), and a facility MEP is detached there outright. A teardown awaiting
    anything before claiming could be retargeted at the facility a parallel connect binds (review 2026-09-05 #3)."""
    async with app.lock:
        task = app.teardown_task
        eid = app.state.endpoint_id
        if task is not None and task.done() and not _replayable_teardown(app, task):
            task = app.teardown_task = None  # a stale result (another endpoint, or a code gate since answered)
        of = _TEARDOWN_OF.get()
        if task is None and ((isinstance(of, _Act) and of.moved(app)) or (of == _AWAIT_ONLY and eid is not None)):
            # what is bound now was never asked about — a teardown that acted (its cancels awaited) on another endpoint,
            # re-bound meanwhile (review round 1), or a call that asked nothing and found the teardown it would await
            # finished (review round 2): claimed by nothing, its answer saying what it did (`_teardown_rebound`)
            raise _Rebound
        if task is None and eid is None and facility_caps(app).facility_endpoint and warmth._prune_left(app):
            # already detached, but a block it left may still bill: say so again, never a bare 'down' (#178)
            return _left_blocks_status(app, None, None, "", op="detach")
        if task is None and eid is None:
            return EndpointStatus(status="down", block_state="cold", notice="no endpoint was up")
        if task is None and not facility_caps(app).teardown_deletes_endpoint:
            # A facility MEP is NOT ours to destroy (and there's no release channel): detach — drop our
            # shapes/state so nothing of ours lingers — and say exactly that. The facility's endpoint
            # stays online; a block we left is reclaimed by its idle-release (see _stop_mep).
            assert eid is not None  # the no-endpoint case returned above
            if busy := calls._busy_block_refusal(app, eid, op="detach"):  # detaching would lose results, not idle it
                return busy
            lost = calls._lost_note(app, op="detach") or "No task of ours is known to be running there."
            # the block it leaves, resolved before the shapes go, banked to its latest end and remembered (#178)
            rt = app.shapes.get(DEFAULT_SHAPE)
            current = warmth._leave_block(app, DEFAULT_SHAPE, rt, how="detach") if rt is not None else None
            # banks the compute shape too (its hours stay in the session's spend: the boundary says it); tasks cleared
            _torn_down(app)
            # `down`: OUR state is fully cleared; the facility's endpoint is untouched — and so is its block
            return _left_blocks_status(app, eid, current, lost, op="detach")
        if task is None:
            assert eid is not None  # the no-endpoint case returned above
            app.teardown_eid, app.teardown_release, app.teardown_asked_code = eid, None, False
            # a repair a cancelled call left running is cancelled here (no await: the claim stays one step) and the
            # teardown task waits for it to unwind before the login-node ops (review round 2, 2026-10-31)
            warmth._abandon_env_repairs(app)
            task = app.teardown_task = app.reconciler.start(
                "teardown", _run_teardown(app, app.facility, eid), key=eid, awaited=True,
                context=sched_channel.detached_context())   # (no rides: r2 S4)
    return await _await_teardown(app, task)


def _replayable_teardown(app: AppCtx, task: asyncio.Task) -> bool:
    """A FINISHED teardown's result is worth replaying only if it is the 'down' of the endpoint still in question.
    A one-time-code gate or a failure is a request to act and call again — answering the next call with it again
    would loop (the code may have been completed since); a 'down' for an endpoint a later run_shell replaced
    would leave the new one untouched (review 2026-10-05).

    A task still in the slot has answered NO call: `_await_teardown` empties the slot when it hands a result over. So a
    failure here was never seen, and it is the next call's answer, once (`_await_teardown` then empties the slot, and
    the call after it is the retry the failure asks for) — never "again". Live on Perlmutter (2026-12-02) a stop that
    failed on the wrong login node finished after the call's wait, and the next call started over and answered with an
    unrelated ssh denial: the real failure was never seen. A code request is still never replayed (the code may have
    been entered since), nor a failure for an endpoint other than the one bound now."""
    if task.cancelled():  # CancelledError is a BaseException: check before result()
        return False
    try:
        res = task.result()
    except Exception:  # noqa: BLE001 - _run_teardown never raises
        return False
    # A real `down` always cleared the state; a bound endpoint (even with the same id — `gce start` re-adopts its
    # endpoint.json after a failed delete) means there is something to tear down now, not a result to replay.
    if res.status == "down":
        return app.state.endpoint_id is None
    return not app.teardown_asked_code and app.state.endpoint_id is not None \
        and app.state.endpoint_id == app.teardown_eid


async def _run_teardown(app: AppCtx, fac: Any, eid: str) -> EndpointStatus:
    """The SSH teardown, start to finish, as ONE task on the facility/endpoint snapshotted when it was claimed:
    release the block, stop its spend clock, gate on a one-time code if needed, then the login-node ops. Never
    raises — _await_teardown returns its result to whichever call is waiting."""
    try:
        await warmth._settle_env_repairs(app)   # the repair the claim cancelled: unwound before anything here runs
        if (kept := await _teardown_node_jobs(app, fac, eid)) is not None:
            return kept
        await _teardown_steward_end(app, eid)   # a steward cancels its block's own job first, once drained
        # halt spend first (a confirmed stop is stop_endpoint's job); what the release achieved is reported
        asked = app.blocks_asked   # the blocks the release below speaks of: a later yes's is none of them
        confirmed, _detail = await scheduler_ops._release_blocks_over_login(app, eid, commands._login_runner(app))
        app.teardown_release = bool(confirmed)
        # The block is being released: stop its spend clock NOW, as stop_endpoint does — not after the login-node
        # ops (minutes on Expanse), and not never on the one-time-code path (review 2026-09-05 #6c). The spend
        # stays in the session total (app.released_spend) — to the block's latest end when the release is not
        # confirmed: it may run on to its idle-release or its walltime (review round 6), and is named as the stop's is
        await warmth._drop_compute_shape(app, released=bool(confirmed))
        # (until the endpoint is deleted, a check of ours still queued there may start one more block)
        queued = warmth._unresolved_count(app, eid, ([], None)) > 0
        if confirmed and spend_view.settle_released(app, eid, asked=asked, queued=queued):
            # a block no worker answered on: what its job billed is read now, while the login node still answers
            with contextlib.suppress(Exception):   # (unread: its row says at most what it was confirmed for)
                await asyncio.wait_for(governance.tick(app), TEARDOWN_READ_S)
        if confirmed:
            async with app.lock:
                app.ssh_left.pop(eid, None)
                warmth._end_left_behind(app, eid)
        gate = await _teardown_preauth_gate(app, eid, fac=fac)
        if gate is not None:
            return gate
        return await _finish_teardown(app, eid, asked=asked, fac=fac)
    except Exception as exc:  # noqa: BLE001 - a waiting call must get a structured answer, never an exception
        return _teardown_failed(app, eid, _raised("teardown", exc), fac=fac)


async def _teardown_steward_end(app: AppCtx, eid: str) -> None:
    """The teardown's `end()` to the stewards of the session's block records (stewards.end_blocks), before its
    release, only after a drain as the stop's (`_drained`): every task of ours on the endpoint known resolved — this
    process's, and the record's on disk (read off the loop, at most 5 s) — no batch submit of unknown fate, nothing of
    ours on the block. Bounded (stewards.STOP_READ_S + STOP_END_S); the release runs as ever and its answer is
    unchanged. Stewards off: nothing. Never raises: the teardown goes on whatever this did."""
    if not app.stewards:
        return
    try:
        await warmth._flush_all(app, timeout=5.0)
        disk = await warmth._read_checks(eid, 5.0)
        async with app.lock:
            rt = app.shapes.get(DEFAULT_SHAPE)
            drained = (warmth._unresolved_count(app, eid, disk) == 0 and live_work.in_flight_note(app) is None
                       and calls._block_work(app, then="teardown_endpoint") is None
                       and _drained(app, warmth._current_checks(app, rt), None))
        if drained:
            await stewards.end_blocks(app, eid, keep=_kept_requests())
    except Exception as exc:  # noqa: BLE001 - a witness's step: the release decides what is torn down
        print(f"hpc-bridge: the teardown's steward step failed ({type(exc).__name__}: {exc})", file=sys.stderr)


def _release_words(app: AppCtx, *, sentence: bool = False) -> str:
    """What is TRUE of this teardown's block release, for the agent to relay (`sentence`: capitalised to open one)."""
    if app.teardown_release is None:
        words = "the block release is still in progress (the login channel may be warming)"
    elif app.teardown_release:
        words = "the block release went through"
    else:
        words = ("the block release was dispatched but NOT confirmed — the login channel stayed cold, so the block may "
                 "run until the facility's idle-release or its walltime")
    return words[:1].upper() + words[1:] if sentence else words


async def _await_teardown(app: AppCtx, task: asyncio.Task[EndpointStatus]) -> EndpointStatus:
    """Wait a bounded time for the in-flight teardown; its result when it finished, else `tearing_down`. Two calls
    may wait on the same task: each gets the result, and only the slot still holding THIS task is cleared. A task
    that finishes with nobody waiting stays in the slot for the next call (`_replayable_teardown` decides)."""
    done, _pending = await asyncio.wait({task}, timeout=config.teardown_wait_s())
    if task in done:
        if app.teardown_task is task:
            app.teardown_task = None  # reported to a caller: nothing left to confirm or replay
        return task.result()  # _run_teardown never raises: every failure is folded into the notice
    return EndpointStatus(
        status="tearing_down",
        block_state="cold",
        endpoint_id=app.state.endpoint_id,
        notice=(f"teardown is still running — {_release_words(app)}; the login-node manager's stop + delete take a "
                "few minutes on a slow filesystem. Call teardown_endpoint again in about a minute to confirm 'down'. "
                "Do NOT call run_shell or connect_facility meanwhile."),
    )


async def _finish_teardown(app: AppCtx, eid: str, *, asked: int | None = None, fac: Any = None) -> EndpointStatus:
    """The login-node half of teardown (the facility's `teardown()`), then clear ALL shape/state. Runs inside
    `app.teardown_task` so a slow login node cannot hold the MCP call — or be interrupted by its client. `fac` is
    the facility snapshotted when the teardown was claimed, never whatever is bound by the time this runs. `asked`: the
    blocks asked for before its release began (`cost.all_gone`); None: every one."""
    fac = fac if fac is not None else app.facility
    released = ("block released" if app.teardown_release is not False else
                "block release dispatched but NOT confirmed — the facility's idle-release is the backstop")
    notice = f"endpoint fully torn down ({released}; manager gce-stopped + deleted)"
    teardown = ssh_of(fac).teardown
    report: Any = None
    if teardown is not None:
        try:
            # the seeded token store leaves with the endpoint (B-03)
            report = await teardown(eid, wipe_credentials=True)
        except Exception as exc:  # noqa: BLE001 - report, don't crash the tool
            return _teardown_failed(app, eid, _raised("the login-node teardown", exc), fac=fac)
        else:
            if isinstance(report, dict):  # say what actually happened, not what was intended (live 2026-09-04)
                if report.get("ssh_failed"):
                    return _teardown_failed(app, eid, report.get("error") or "ssh failed", ssh_denial=True, fac=fac)
                if report.get("wrong_node"):   # its connection reached another login node: nothing was done there
                    return _teardown_failed(app, eid, report.get("error") or "ssh reached another login node", fac=fac)
                if "stopped" in report and report["stopped"] is None:   # measured (absent = not reported): not known,
                    # so nothing was removed (review round 2 of the teardown fixes: it had deleted and wiped)
                    return _teardown_failed(
                        app, eid, "the manager's stop could not be confirmed — the login node did not answer in time"
                        + (f" ({report.get('error')})" if report.get("error") else ""), fac=fac, unconfirmed=True)
                if not report.get("stopped", True):
                    # judged only after the facility waited out the manager's own shutdown, bounded (`stop_waited`)
                    waited, said = report.get("stop_waited"), report.get("error")
                    last = next((ln.strip() for ln in reversed(str(said or "").splitlines()) if ln.strip()), "")
                    if report.get("state_unknown"):   # `list` failed after the stop: nothing was measured
                        return _teardown_failed(
                            app, eid, "`globus-compute-endpoint stop` did not exit cleanly, and whether the manager "
                            f"stopped is not known: {report['state_unknown']}"
                            + (f". The stop said: {said}" if said else ""), fac=fac, unconfirmed=True)
                    if report.get("stuck"):   # signalled on an earlier call too, and still running past both waits
                        node = ssh_of(fac).login_node
                        name = ssh_of(fac).endpoint_name or "<endpoint>"
                        return _teardown_failed(
                            app, eid, "the manager was told to stop on two teardown calls and still reported running "
                            f"{waited or 0:.0f} s after the second: it is not shutting down by itself. Stop its "
                            f"globus-compute-endpoint process on {f'login node {node}' if node else 'its login node'} "
                            f"yourself (its pid is in ~/.globus_compute/{name}/daemon.pid)"
                            + (f". The stop said: {last}" if last else ""), fac=fac)
                    if report.get("shutting_down"):   # gce signalled it and gave up waiting: not failed, not done yet
                        return EndpointStatus(status="up", block_state="cold", endpoint_id=eid, notice=(
                            "TEARDOWN NOT DONE YET — nothing was removed: the login-node manager was told to stop and "
                            f"is still shutting down {waited or 0:.0f} s after `globus-compute-endpoint stop` gave up "
                            f"waiting for it ({last}); any token copy hpc-bridge placed there is still in place. Call "
                            "teardown_endpoint again in a minute to finish."))
                    return _teardown_failed(
                        app, eid, "`globus-compute-endpoint stop` failed and the manager still "
                        + (f"reported running {waited:.0f} s later" if waited else "reports running")
                        + (f": {said}" if said else ""), fac=fac)
                deleted = ("manager gce-stopped + deleted" if report.get("deleted") else
                           "manager gce-stopped, but DELETE FAILED: the endpoint directory and its registration "
                           "remain on the login node (the next connect will re-adopt them)"
                           + (f" — {report.get('delete_error')}" if report.get("delete_error") else ""))
                creds = ("the Globus token copy hpc-bridge placed on the login node removed"
                         if report.get("credentials_wiped") else
                         "whether hpc-bridge placed the Globus token copy on the login node is not known (its local "
                         "record could not be read), so none was removed — it may be the user's own"
                         if report.get("credentials_unknown") else "no token store of ours was removed")
                # never closed (hpc-bridge borrows it: the user's terminal or another session may ride it), and said
                # so — an agent left to guess told the user something false about their machine (live 2026-09-04)
                # the command is the USER's: an agent that ran it would end the user's sign-in itself (review)
                ssh = (f"; the shared SSH connection was left open for anything still using it (the user's terminal, "
                       f"another session) — never close it yourself; if the user wants it closed now, they run "
                       f"`{report['ssh_kept']}` in their own terminal"
                       if report.get("ssh_kept") else "")
                notice = f"endpoint fully torn down ({released}; {deleted}; {creds}{ssh})"
                if report.get("record_error"):   # the login node's work is done; only the local record is stale
                    notice += f". But {report['record_error']}"
                # what of it is left on that login node, read there after the teardown (the value-study pilot)
                left = report.get("footprint")
                if isinstance(left, LoginFootprint):
                    notice += f". Read after the teardown: {footprint.words(left, when='after the teardown')}"
    async with app.lock:  # clear everything so a stray run_shell can't silently revive a stale endpoint
        # — unless a connect meanwhile bound a NEW endpoint: that state is its, not this teardown's to clear
        if app.state.endpoint_id in (eid, None):   # its blocks' hours stay in the session's spend (the boundary's)
            _torn_down(app)
        warmth._forget_checks(app, eid)  # the endpoint is deleted, and its user endpoints with our checks with it
        app.ssh_left.pop(eid, None)
        app.check_learning.pop(eid, None)   # and its login node's worker: nothing of it carries to a new one (#379)
        if app.teardown_release is not False:   # its blocks were released with it: a block left behind earlier work too
            warmth._end_left_behind(app, eid)
            cost.all_gone(app, eid, asked=asked)
            governance.end_gone_blocks(app, eid)
        else:   # a block left there behind earlier work runs on, and no stop of ours reaches it now: the user's cancel
            for b in app.left_behind:
                if b.endpoint_id == eid:
                    b.no_stop = True
        earlier.end_endpoint(app, eid, "teardown")   # its blocks were released with it: their records close
    await warmth._flush_all(app, timeout=5.0)  # its record goes before the answer says it is gone
    gone = report.get("footprint") if isinstance(report, dict) else None
    return EndpointStatus(
        status="down",
        block_state="cold",
        endpoint_id=eid,
        notice=notice + ". It will NOT be reused — a fresh connect_facility re-bootstraps over SSH. "
        "Do NOT call run_shell now (it would provision a new endpoint).",
        login_footprint=gone if isinstance(gone, LoginFootprint) else None,
    )


def _teardown_failed(app: AppCtx, eid: str, why: str, *, ssh_denial: bool = False, fac: Any = None,
                     unconfirmed: bool = False) -> EndpointStatus:
    """Teardown did NOT happen: the endpoint stays bound (so a retry can finish the job) and the notice says
    what is still there. An SSH denial that offers a second factor becomes the one-time-code handoff, so a
    bring-your-own MFA facility gets the same treatment as a curated one (review 2026-09-05, Fix-now #1)."""
    from .facility.remote import key_accepted_second_factor_pending

    fac = fac if fac is not None else app.facility
    target = ssh_of(fac).target
    head = ("TEARDOWN NOT CONFIRMED — nothing was removed: the manager may or may not have stopped, so its endpoint "
            "and any token copy hpc-bridge placed there are still in place. "
            if unconfirmed else
            "TEARDOWN FAILED — nothing was removed: the login-node manager is STILL RUNNING and any token copy "
            "hpc-bridge placed there is still in place. ")
    if ssh_denial and target is not None and key_accepted_second_factor_pending(why):
        handoff = _ask_teardown_code(app, target)
        app.teardown_asked_code = True
        # the handoff itself says to call teardown_endpoint again once the user's own connection is open
        return EndpointStatus(status="up", block_state="cold", endpoint_id=eid, notice=(
            head + f"The SSH connection to the login node needs its one-time code again. {handoff}"))
    # (a cause that ends its own sentence, as NO_LOGIN does, is not ended twice)
    detail = (_explain_provision_error(RuntimeError(why), fac) + " " if ssh_denial
              else why.rstrip().removesuffix(".") + ". ")
    return EndpointStatus(
        status="up", block_state="cold", endpoint_id=eid,
        notice=head + detail + "Then call teardown_endpoint again to finish.",
    )


def _raised(what: str, exc: BaseException) -> str:
    """Why a teardown step failed with `exc`, for `_teardown_failed`: a missing Globus login in its own words (NO_LOGIN:
    nothing was sent, and how to log in), any other error as '<what> raised <type>: <text>'."""
    if isinstance(exc, LoginNeededError):
        return str(exc)
    return f"{what} raised {type(exc).__name__}: {exc}"[:300]


async def _probe_login_node(target: Any) -> tuple[int, str]:
    """One cheap BatchMode SSH (`true`) to learn whether the login node will take our key right now.
    (rc, stderr): 0 = yes; 255 = ssh failed (the stderr names why: a second factor pending, host down, key
    refused). Used by the teardown gate when no shared connection is open, so the gate rests on EVIDENCE
    rather than the curated `auth_method` flag — a bring-your-own facility has none."""
    from .facility.remote import ssh_exec

    try:
        rc, _out, err = await ssh_exec(target, "true", timeout=20.0)
    except Exception as exc:  # noqa: BLE001 - timeout / no ssh binary: read as unreachable
        return 255, f"ssh: connect to host {getattr(target, 'host', '?')}: {type(exc).__name__}: {exc}"
    return rc, (err or "").strip()


async def _teardown_preauth_gate(app: AppCtx, eid: str, *, fac: Any = None) -> EndpointStatus | None:
    """Teardown is the one post-bootstrap op that MUST SSH the login node (`gce stop` + delete run there).
    On a one-time-code facility with no shared connection open, ask for the code BEFORE any SSH — the same
    handoff connect_facility uses — instead of letting `stop`/`delete` fail their BatchMode logins and then
    reporting "DELETE FAILED" about an endpoint that is in fact still running. The block release above has
    already gone over AMQP, so spend is halted before the user is asked for anything. None = proceed."""
    fac = fac if fac is not None else app.facility
    gate = await _login_gate(app, fac)
    if gate is None:
        return None
    kind, words = gate
    if kind == "denied":   # reported as a failed teardown with the endpoint still bound
        return _teardown_failed(app, eid, words, ssh_denial=True, fac=fac)
    app.teardown_asked_code = True
    return EndpointStatus(
        status="up",  # the login-node manager is still running — nothing has been torn down yet
        block_state="cold",
        endpoint_id=eid,
        notice=(f"{_release_words(app, sentence=True)}; the login-node manager is STILL RUNNING — tearing it down "
                "needs an SSH "
                f"connection to the login node, which is not open. {words} (That teardown_endpoint may "
                "answer 'tearing_down' first: the login-node ops take a few minutes.)"),
    )


def _keep_pinned_master(app: AppCtx, target: Any) -> None:
    """Remember an open shared connection to a PINNED login node (a HostName override on the user's alias) by that
    alias: the teardown that went over it removes the endpoint's record, pin included, and the bring-up that follows
    builds its target from the alias alone — another ControlMaster socket (`%C` hashes the HostName), so the user was
    asked to sign in twice for one rebuild (Polaris, 2026-12-15). [[connect]] `_ride_pinned_master` rides it."""
    alias = getattr(target, "ssh_alias", None)
    if alias and alias != getattr(target, "host", None):
        app.pinned_masters[alias] = target


def _ask_teardown_code(app: AppCtx, target: Any) -> str:
    """The user is asked for the one-time login a teardown's SSH to `target` needs, and the teardown is the call to make
    again after it. Returns the words for the answer."""
    resume = call_words(app, "teardown_endpoint")
    ask_preauth(app, facility_key(app), target, resume=resume)
    said = _needs_preauth_result(facility_key(app), target, otp_ok=True, resume=resume.removesuffix("()"))
    return said.notice or ""


async def _login_gate(app: AppCtx, fac: Any) -> tuple[str, str] | None:
    """Whether a teardown's SSH may go to the login node now — the bound teardown's (`_teardown_preauth_gate`) and the
    store a failed bring-up left (`_teardown_seeded_store`, review round 1 of #219: it had sent a BatchMode login to a
    one-time-code node whose sign-in was closed — a failing attempt, a fail2ban strike — and its retry another). First
    a ControlMaster already open on the endpoint's login node is ridden (`ride_master_on_node`: never a new login).
    None: go on — no SSH control plane (a MEP) or multiplexing off, the shared connection is open, or (not flagged
    `mfa-otp`) the login node takes our key now. ("code", the handoff's words): the user's own terminal first, armed
    (`app.pending_preauth`; teardown_endpoint is the call after it). ("denied", the ssh's words): a denial that offers
    no second factor."""
    from .connect import _master_alive

    ride = ssh_of(fac).ride_master_on_node
    if ride is not None:
        await ride()
    target = ssh_of(fac).target
    if target is None or not getattr(target, "control_dir", None):
        return None
    if await asyncio.to_thread(_master_alive, target):
        _keep_pinned_master(app, target)   # a bring-up after this teardown rides it too, while it stays open
        return None  # the shared connection is open: every op rides it
    if meta_of(fac).auth_method != "mfa-otp":
        # Not flagged as a one-time-code facility — but the flag exists only on curated entries. Ask the login
        # node itself, once: a key that works means proceed; a denial that offers a second factor is the same
        # handoff; anything else is the caller's failure to report.
        rc, err = await _probe_login_node(target)
        if rc == 0:
            return None
        from .facility.remote import key_accepted_second_factor_pending

        if not key_accepted_second_factor_pending(err):
            return "denied", err or "ssh failed"
    return "code", _ask_teardown_code(app, target)
