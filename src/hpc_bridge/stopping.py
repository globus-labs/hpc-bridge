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
from typing import Any, Literal, assert_never

from . import (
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
    sched_channel,
    sched_jobs,
    spend_view,
    stewards,
    swarm,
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
    ask_preauth,
    call_words,
    facility_key,
    facility_meta,
    facility_ssh,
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
from .notices.earlier import TEARDOWN_ENDS_OLDER, _earlier_teardown_unbound, _earlier_unread_stop
from .notices.phrases import (
    _scheduler_cmds,
)
from .notices.stop import (
    _STOP_ONLINE,
    _ledger_unread_notice,
    _newer_block_notice,
    _no_cancel_notice,
    _yes_ended_notice,
)
from .sched_adapter import adapter_for
from .turns import NotYet
from .warmth import (
    _drop_all_shapes,
    _endpoint_gone,
    _left_block_state,
    _left_job,
    _left_spend_stopped,
)


async def _stop_mep(app: AppCtx, eid: str | None) -> EndpointStatus:
    """Stop of a block behind Globus Compute (a facility's multi-user endpoint, or one the user runs):
    **draining-only, never 'down' — and NO cancel is issued**.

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
    async with app.turns.one(DEFAULT_SHAPE):  # look and drop in ONE step: no dispatch can be counted in between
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
    named = ", ".join(f"{r['id']} ({_swarm_jobs_words(app, r)} on {r.get('facility')}"
                      + ("" if swarm_sched.callers(agent, r) else
                         f"; another hpc-bridge session's, coordinator {swarm_sched._coordinator(r) or '?'}") + ")"
                      for r in rows)
    keep = ("keeps it running to its deadline (draining, never down)" if op == "stop" else
            "tears the endpoint down and leaves the swarm's job running with no lifecycle channel from here: only its "
            "counterparts' end() and their dead-man switch end it, at the latest its walltime")
    theirs = _not_the_callers(rows, agent)
    mine = [r["id"] for r in rows if r not in theirs]   # cancel_swarm's gate
    end = (f"{op}_endpoint(swarms=\"cancel\") to end it (qdel of its job; down only once the scheduler lists it no "
           "more) or " if not theirs else "")
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                        swarms=[swarm_sched.info_of(r) for r in rows], notice=(
        f"{op}_endpoint needs the user's choice first: a swarm's job can still bill — {named}. Ask the user, then call "
        f"{end}{op}_endpoint(swarms=\"keep\"), which {keep}. "
        + (f"This call cannot end {_ids(theirs)}: {_how_theirs_end(theirs)}. " if theirs else "")
        + "".join(f"As its coordinator you can also end {s} alone: cancel(\"{s}\"). " for s in mine)
        + "Nothing was changed."))
    st._asks = ("swarms",)
    return st


def _not_the_callers(rows: list[dict], agent: Agent) -> list[dict]:
    """The swarms among `rows` that this agent did not ask for: not its to end, whoever it is (a worker, a lead, an
    agent of another conversation, a call that names no agent)."""
    return [r for r in rows if not agent.name or swarm_sched._coordinator(r) != agent.name]


def _ids(rows: list[dict]) -> str:
    return ", ".join(str(r["id"]) for r in rows)


def _how_theirs_end(rows: list[dict]) -> str:
    return "; ".join(f"{r['id']} is ended by its coordinator ({swarm_sched._coordinator(r) or 'not known'}), or by the "
                     f"user with `hpc-bridge close {r['id']}` in their own terminal" for r in rows)


def _not_its_swarms(app: AppCtx, rows: list[dict], op: str, agent: Agent) -> EndpointStatus | None:
    """The refusal of swarms="cancel" from an agent that is not the coordinator of every swarm it would end, before
    anything is ended. None: they are all its own."""
    if not (theirs := _not_the_callers(rows, agent)):
        return None
    return calls._refused_endpoint(app, (
        f"Refused, nothing was ended or changed: swarms=\"cancel\" would end {_ids(theirs)}, and only the agent that "
        f"asked for a swarm, or the user, ends it. {_how_theirs_end(theirs)}. "
        f"{op}_endpoint(swarms=\"keep\") leaves it running."), "not_its_coordinator")


def _swarm_jobs_words(app: AppCtx, row: dict) -> str:
    """The jobs of swarm `row` that are not over, by the scheduler's ids: `job 12`, `jobs 12, 13`."""
    ids = [str(j.get("native_id") or "being submitted")
           for j in ledger_session.ledger_of(app).swarm_jobs(row["id"], left=True)] or ["being submitted"]
    return f"job{'s' if len(ids) > 1 else ''} {', '.join(ids)}"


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
    if (no := _not_its_swarms(app, rows, op, agent)) is not None:   # (one that turned up since the call's first check)
        return no, [], [], []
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
                async with asyncio.timeout(room):
                    await swarm_sched.until_gone(app, r["id"], why)
            except TimeoutError:
                pass   # still listed: said so (`_after_swarms`)
            continue
        room = None if deadline is None else deadline - time.monotonic()
        try:
            if room is not None and room <= 0.5:
                raise TimeoutError
            async with asyncio.timeout(room):
                await swarm_sched.end_job(app, r["id"], why)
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


def _qdel_owed(row: dict, job: dict) -> str:
    """The words for a job of a swarm a stop or teardown asked to end whose qdel the scheduler did not take: it failed,
    or no answer of it came back (`swarm_sched.after_end` left it owed; PR #414's review round 1: the answer had said
    "ended"). In the scheduler's own words where this process's last try had them (`swarm_sched.QDEL_SAID`)."""
    q = f"`{adapter_for(swarm_sched._terms(row).scheduler).cancel} {job['native_id']}`"
    said = swarm_sched.QDEL_SAID.get(job["id"]) or (f"{q} was not taken by the scheduler (it failed, or no answer of "
                                                   "it came back)")
    return (f"Not ended: swarm {row['id']} — {said}, so its job can still bill. hpc-bridge sends it on its next look "
            f"while its endpoint can be reached; else run {q} on the facility. ")


def _submit_undecided(row: dict, name: str) -> str:
    """The words for a swarm a stop or teardown asked to end the submit of a job of which, named `name`, is not decided
    yet: no job id has come back from its qsub — its task still on its way, held by Globus Compute's rate limit, or its
    answer lost): no qdel can go without its job's id; the loop reads its qsub's answer when it comes
    (`swarm_sched.settle_claim`), or finds a job of its name (`sweep`), and ends it by its id (PR #414's review round
    2: it had said a qdel "was not taken" when none was sent; round 3: never "its answer was lost" of a task on its
    way). In the scheduler's own commands: sbatch and scancel on Slurm (round 4, W1)."""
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
            words = [_submit_undecided(r, f"hpcb-{r['id']}")] if swarm_sched.first_job(led, r) is None else []
            for j in led.swarm_jobs(r["id"], left=True) if not words else ():
                if not j.get("native_id"):
                    words.append(_submit_undecided(r, f"hpcb-{r['id'] if j['id'] == r['job_id'] else j['id']}"))
                elif j.get("stop") == "qdel_due":
                    words.append(_qdel_owed(r, j))
            if words:
                not_ended[r["id"]] = "".join(words)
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


# The kinds of billing work a stop and a teardown ask about, in the tools' argument order, each with its words: THE one
# list of them (every reader of a kind goes through `_stop_question`). Each is scheduler jobs of its own, which outlive
# the endpoint, so a teardown asks what a stop does (the user's choice of 2026-12-06, option b): "cancel" ends it before
# the endpoint goes, "keep" leaves it billing
_KIND_WORDS = {"jobs": "Jobs-mode jobs", "campaigns": "campaigns", "swarms": "swarms"}
_ANSWERS = ("cancel", "keep")   # what either call takes for each


def _bad_answer(app: AppCtx, given: dict[str, str | None]) -> EndpointStatus | None:
    """An answer that is neither "cancel" nor "keep", refused by name before anything is read or changed."""
    for kind in _KIND_WORDS:
        if (answer := given.get(kind)) not in (None, *_ANSWERS):
            return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                                  notice=f"{kind} must be \"cancel\" or \"keep\", not {answer!r}. Nothing was done.")
    return None


_ONE_CALL = re.compile(r"\b(stop|teardown)_endpoint\(((?:jobs|campaigns|swarms)=(?:\"[a-z]+\"|…))\)")


def _answers_only(words: str, op: str) -> str:
    """A merged question's words with each kind's own call of `op` (`stop_endpoint(jobs="cancel")`) as its answer alone
    (`jobs="cancel"`), so the one call they name is the whole call: an agent that sent the first call named went round
    forever, its other answers dropped (the branch's review round 1). The other tool's call stays as it is."""
    words = _ONE_CALL.sub(lambda m: m.group(2) if m.group(1) == op else m.group(0), words)
    return re.sub(r"\bthen call (?=(?:jobs|campaigns|swarms)=)", "then answer ", words)


def _whole_call(st: EndpointStatus, op: str, given: dict[str, str | None]) -> EndpointStatus:
    """A question that comes back once some answers were given, or that asks about more than one kind, ends naming the
    whole call, in the tool's argument order: every answer given, filled in, and each it asks for. Answers are not kept
    between calls, and each kind's question names only its own argument: an agent that sends just that one is asked the
    others again, round and round (the 2026-12 modelling review's verify, VP).
    One that asks about several kinds says so first: nothing is changed until every answer is in. Within it, each
    kind's own call is its answer alone (`_answers_only`): the whole call is the one call named."""
    if st.status != "needs_confirmation":
        return st
    asks = [k for k in st._asks if given.get(k) not in _ANSWERS]
    have = {k: v for k, v in given.items() if v in _ANSWERS and k not in asks}
    if not asks or not (have or len(asks) > 1):
        return st   # the question as it is names the one answer it needs
    args = [f'{k}="{have[k]}"' if k in have else f"{k}=…" for k in _KIND_WORDS if k in have or k in asks]
    kinds = [w for k, w in _KIND_WORDS.items() if k in asks]
    lead = (f"This {op} asks about {', '.join(kinds[:-1])} and {kinds[-1]} at once, and nothing is changed until every "
            "answer is in. " if len(kinds) > 1 else "")
    st.notice = (f"{lead}{_answers_only(st.notice or '', op)} Answers are not kept between calls: once the user has "
                 f"chosen, send every answer in one call — {op}_endpoint({', '.join(args)}), each … \"cancel\" or "
                 "\"keep\".").strip()
    return st


async def _stop_question(app: AppCtx, op: Literal["stop", "teardown"], given: dict[str, str | None],
                         agent: Agent = IMPLICIT, *, swarms: list[dict] | None = None,
                         deadline: float | None = None) -> EndpointStatus | None:
    """The ONE read-only ask a stop or a teardown makes before it changes anything (the stop-path redesign of
    2026-12-06; the modelling review's M4, as its skeptic corrected it): every kind of our billing work still live whose
    answer this call does not carry (`given`), each in its own question's words — the swarms (`swarm_sched.for_stop`:
    the bound endpoint's and the caller's own; `swarms`: the cold stop's, which settles them itself), a campaign this
    server can end here, our Jobs-mode jobs (`_jobs_question`) — as ONE question (`earlier.questions`; `_whole_call`
    ends it with the one call that carries every answer), read from ONE list, the ledger's live rows
    (hpc_bridge.live_work), so no kind is forgotten. A compute block is no question of its own, a stop releases it
    whatever the answer: the question says so (`_with_block`). None: nothing asks, and the stop acts on what it was
    given. A stop had asked one kind per call and acted between its questions: a campaign aborted, then the jobs
    question saying "Nothing was changed" (finding D7). The kinds' questions are merged in the tool's argument order
    (`_KIND_WORDS`). `deadline`: the stop's, which its reads take from (`STOP_PRE_S`). Raises LedgerError when the
    ledger is there and could not be read: nothing is asked then, and nothing done (`_ledger_unread`)."""
    work = live_work.read(app)
    camps, _drained = work_queue.split_ends(app, work_queue.campaigns_here(app, work))
    open_ = {k for k in _KIND_WORDS if given.get(k) not in _ANSWERS}
    qs: dict[str, EndpointStatus] = {}
    rows = swarm_sched.for_stop(app, agent, work) if swarms is None else swarms
    if "swarms" in open_ and rows:
        qs["swarms"] = _swarm_question(app, rows, op, agent)
    if "campaigns" in open_ and camps:
        qs["campaigns"] = work_queue.stop_question(app, camps, op=op)
    if "jobs" in open_ and (q := await _jobs_question(app, op, deadline=deadline)) is not None:
        qs["jobs"] = q
    return _with_block(app, op, earlier.questions([qs[k] for k in _KIND_WORDS if k in qs])) if qs else None


def _with_block(app: AppCtx, op: Literal["stop", "teardown"], q: EndpointStatus) -> EndpointStatus:
    """The question `q` with the session's own compute block as it stands: it can bill too, and what the call does to
    it does not wait on any answer. (The questions had all said `cold`, with a block up.)"""
    state = calls._standing_block(app, DEFAULT_SHAPE)
    if state == "cold":
        return q
    q.block_state, q.block_job_id = state, calls._standing_job(app.shapes.get(DEFAULT_SHAPE))
    if counterpart_driver.serves(app):   # (else nothing here ends it: the stop's own answer says so)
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
        async with asyncio.timeout(room(25.0)):
            hands = await sched_jobs.hand_results(app, budget_s=min(20.0, room(20.0)), adopt=False)
        async with asyncio.timeout(room(40.0)):
            live = await sched_jobs.billing_jobs(app, reconcile=False)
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
        st = _whole_call(st, "stop", {"jobs": jobs, "campaigns": campaigns, "swarms": swarms})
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

    Nothing is awaited here, so nothing changes under it; nor is the block's turn waited for: a bring-up can have it
    for minutes, and the yes it carries is in `block_yeses`."""
    if st.status not in ("down", "draining") or st.reason == "endpoint_changed":
        return st   # nothing was ended, or the session is on another endpoint now: this answer is not about its block
    if st.status == "draining" and app.compute_stops == stops:
        return st   # nothing was let go of: it speaks of the block as it stands
    rt = app.shapes.get(DEFAULT_SHAPE)
    newer = rt is not None and rt.spend_confirmed
    ended = rt.block.number if rt is not None and newer and governance.ended_unsent(app, rt) else None
    under_way = (newer and ended is None) or app.compute_stops in app.block_yeses
    if ended is not None:
        st.notice = f"{st.notice or ''} {_yes_ended_notice(op)}".strip()
    if not under_way and (st.status != "down" or all(n <= asked or n == ended for n in app.blocks_open)):
        return st
    job = calls._standing_job(rt) if newer and ended is None else None
    if st.block_state == "cold" and st.block_job_id is None:   # else they are of the block this call left running
        st.block_state, st.block_job_id = calls._standing_block(app, DEFAULT_SHAPE), job
    st.status, st.spend_stopped = "draining", False
    st.notice = f"{_newer_block_notice(op, job, let_go=not under_way)} {st.notice or ''}".strip()
    return st


_OP_WORDS = {"stop": "stop the session's block or jobs", "teardown": "tear the session's endpoint down"}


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


def _not_a_workers(app: AppCtx, agent: Agent, op: Literal["stop", "teardown"]) -> EndpointStatus | None:
    """The door of stop_endpoint and teardown_endpoint, before either asks, reads the scheduler or ends anything: a
    swarm's worker gets neither (its coordinator's block, jobs and campaigns are not its to end), nor the question,
    which lists the session's jobs with what each has cost. None: go on. A ledger that is there but will not open
    cannot say who is a worker, so it is refused too, in the words and with the block's job of `_ledger_unread`: the
    user can still end the block with the command it names."""
    try:
        if not (swarms := swarm.worker_in(app, agent)):
            return None
    except (LedgerError, sqlite3.Error) as exc:
        st = _ledger_unread(app, op, exc)
        st.status, st.reason = "refused", "ledger_unreadable"
        return st
    reason, who = swarm.refused_as(app, agent, swarms)
    return calls._refused_endpoint(app, (
        f"Refused, nothing was ended or changed: {who} does not {_OP_WORDS[op]}; it gives back "
        f"the node it holds with cancel(\"hnd-…\"), its own handle. Ask the coordinator about the rest. "
        f"{swarm.how_they_end(swarms)}"), reason)


async def _stop_without_login(app: AppCtx, eid: str | None) -> EndpointStatus:
    """A stop on a personal route, whose cancel is a scheduler command sent over Globus Compute (the login shape), with
    no Globus login stored. What needs no Globus is done as ever — admission stops first, under the lock (batch phase 1,
    design §5), our own work on the block still refuses the stop, the batches' block config is retired — and the answer
    says what could not be done, in structure: `draining`, with the block as this process last knew it and its job,
    never `cold` while it may bill (review rounds 1 and 2 of the login gate, 2026-12-09).
    Any other endpoint's stop needs none of this: it is local (`_stop_mep`), and runs as ever."""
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
    if (bad := _bad_answer(app, given)) is not None:
        return bad
    if swarms == "cancel" and (no := _not_its_swarms(
            app, _cold_swarms(app, agent) if eid is None else swarm_sched.for_stop(app, agent), "stop", agent)):
        return no
    if (app.state.endpoint_id is not None and counterpart_driver.serves(app) and app.login_flow is not None
            and await asyncio.to_thread(app.login_flow.login_required)):
        # its cancel rides Globus Compute: done what needs none, said the rest (nothing bound: the cold stop names it
        # per record)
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
            if (cold.status != "needs_confirmation" and not counterpart_driver.serves(app)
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
    the same (its bring-up is under way now, or came through meanwhile) is out of this call's reach, and its answer
    says so (`_beside_a_newer_block`)."""
    if st.status not in ("down", "draining"):   # it asked, or was refused: nothing was ended
        return st
    app.compute_stops += 1
    if app.turns.free(DEFAULT_SHAPE):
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
    `campaigns="cancel"` aborts each (its pool's blocks, only its own) before the usual stop; `campaigns="keep"` pauses
    each (nothing more is admitted after a stop) and what it has out runs on (`draining`, naming it): the stop ends the
    session's block by its own job, never another's. A separate argument from `jobs`: one may be kept while the other
    ends.

    The stop asks all of these first, in one question (`_stop_question`), and acts only on the call that carries every
    answer: nothing here asks. A kind with no answer here was not in that question — it turned up after it, or its
    read there failed — and is kept as "keep" keeps it, its answer saying so and how to end it (`late`): a question
    asked after the stop has acted said "Nothing was changed" of a stop that had aborted a campaign (the branch's
    review round 1, D7 again). `t0`: when the stop started (one budget, its ask's read included). The campaigns' aborts
    take from the share before the Jobs-mode step (`_stop_by`): one not aborted in it is paused and named as not ended
    (`work_queue.stop_cancel`; the branch's review round 3)."""
    t0 = time.monotonic() if t0 is None else t0   # ONE budget for the whole stop (review round 1, item 7)
    camps, fac_camps = work_queue.split_ends(app, work_queue.live_campaigns(app))   # a facility's: drained, no question
    work_queue.stop_keep(app, fac_camps)
    camps_as = campaigns or "late"   # not in the question: kept, and said so
    aborted: list[CancelResult] = []
    if camps and camps_as == "cancel":
        aborted = await work_queue.stop_cancel(app, camps, deadline=_stop_by(t0, "ends"))
    elif camps:
        work_queue.stop_keep(app, camps)
    st = await _stop_endpoint_jobs(app, jobs, t0=t0)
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
        async with asyncio.timeout(left(25.0)):
            hands = await sched_jobs.hand_results(app, budget_s=min(20.0, left(20.0)), adopt=False)
        async with asyncio.timeout(left(40.0)):
            live = await sched_jobs.billing_jobs(app, reconcile=False)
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
            async with asyncio.timeout(left(25.0)):
                notes = await sched_jobs.reconcile_pending(app, budget_s=min(20.0, left(20.0)))
            async with asyncio.timeout(left(30.0)):
                live = await sched_jobs.billing_jobs(app, reconcile=False)
    except TimeoutError:
        return sched_jobs.unconfirmed(await release(), "what of ours can still bill was not read again after the "
                                                    "approved commands' jobs were adopted")
    if (moved := _stop_moved(app)) is not None:
        return moved
    if live and choice == "cancel":
        try:
            async with asyncio.timeout(left(25.0)):
                cancel = await sched_jobs.cancel_for_stop(app, live)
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
    """End the session's compute block and LEAVE the login node's manager online for reuse. "Stop" means *stop
    spending*, not destroy the endpoint: the login-node manager is the whole point — it persists so the next session
    reuses it with **zero SSH** ([[Standing up the endpoint|SSH-once]], #12). Fully pulling the endpoint down (`gce
    stop`, the facility's `teardown()`) is a separate, rarer operation, not done here. `deadline`: the stop's, for its
    release (`_stop_by`): it takes at most config.STOP_CALL_BUDGET_S, and never past it. The answer carries the
    release's own `released …` line when the scheduler confirmed it (`_released`), whatever else it says — what a kept
    pool's words rest on (the branch's review round 4)."""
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


async def _release_blocks(app: AppCtx, said: list[str], *, deadline: float | None) -> EndpointStatus:
    """`_stop_endpoint_blocks`: `said` gets the release's line when the scheduler confirmed it."""
    eid = app.state.endpoint_id
    if eid is None and not counterpart_driver.serves(app) and warmth._prune_left(app):
        return await _stop_mep(app, None)  # detached, but a block it left may still bill: name it again (#178)
    if eid is None:
        return EndpointStatus(status="down", block_state="cold", notice="no endpoint was up" + _seeded_store_kept(app))
    if not counterpart_driver.serves(app):   # a block behind Globus Compute has no cancel channel: drain honestly
        return await _stop_mep(app, eid)
    # The whole call is bounded (config.STOP_CALL_BUDGET_S): under the tool timeouts of the clients that drive it —
    # the waits for the lock, the cancel and its listing, and the liveness check included.
    call_deadline = time.monotonic() + config.STOP_CALL_BUDGET_S
    call_deadline = call_deadline if deadline is None else min(call_deadline, deadline)
    # Our own work on the block refuses the stop at once: the job's end would end it part of the way.
    try:
        async with _block_turn(app, call_deadline):
            # admission stops FIRST, under the lock, before anything is looked at or released (batch phase 1, design §5)
            work_queue.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
            if busy := calls._busy_block_refusal(app, eid):
                return busy
            live_work.retire_all(app, app.shapes.get(DEFAULT_SHAPE), "stop_endpoint released this block")
    except NotYet:
        return _lock_busy_status(app, eid, released=None)
    ended = await _end_node_jobs(app, eid, call_deadline)
    said += [ended._released] if ended._released else []
    if ended.status == "down":   # a server that ended may have left a reservation beside them, never submitted
        governance.end_gone_blocks(app, eid)
        earlier.end_endpoint(app, eid, "stop", older=False)
        ended = _beside_older(app, eid, ended)
    return _beside_others(app, eid, ended)


def _beside_older(app: AppCtx, eid: str, st: EndpointStatus) -> EndpointStatus:
    """A stop's `down`, unless a block that an older hpc-bridge started through this endpoint is still on record: this
    version does not end such a block (its endpoint started it, and would start another for a task still queued there),
    so the answer is `draining`, with the job, the user's own commands, and what does end it. A record that cannot be
    read ends the stop where it is (`_ledger_unread`)."""
    rows, problem = earlier.left_by_older(app, eid)
    if problem is not None:
        raise LedgerError(problem)
    if not rows:
        return st
    named, job, by_user = _older_block(rows)
    st.status, st.spend_stopped, st.block_job_id = "draining", False, job
    st.notice = (f"Spend is NOT confirmed stopped: {named} may still run and bill, and this version cannot end it. "
                 f"{by_user}; {TEARDOWN_ENDS_OLDER}. The rest is done: {st.notice or ''}")
    return st


def _older_block(rows: list[dict]) -> tuple[str, str | None, str]:
    """The blocks of these records, which an older hpc-bridge had the endpoint start: their name, the job to name in
    the answer, and the user's own check and cancel."""
    cancel, check, by_user = _scheduler_cmds(rows[0].get("scheduler"))
    jobs = [str(r["job"]) for r in rows if r.get("job")]
    if jobs:
        named = f"a block that an older hpc-bridge started through this endpoint (scheduler job {', '.join(jobs)})"
        check, cancel = check.format(job=jobs[0]), cancel.format(job=" ".join(jobs))
    else:
        named = "a block that an older hpc-bridge asked for through this endpoint (its job id is not on record)"
        check, cancel = by_user.format(user="$USER"), cancel.format(job="<job>")
    return named, jobs[0] if jobs else None, (
        f"The user checks it with `{check}` and ends it with `{cancel}` in their own terminal on the facility")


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


_NOTHING_DONE = " Nothing was cancelled or changed."


def _beside_a_live_session(app: AppCtx, eid: str, done: str = "") -> EndpointStatus | None:
    """A teardown refused because another session that still runs has a block on the endpoint (the user's decision): the
    deletion takes away the one channel hpc-bridge could end that job by, and it is that session's to end. Its job is
    named, with the user's own cancel, for a session that cannot be reached. `done`: what this teardown did before it
    came to this. None: there is no such block."""
    others = counterpart_driver.standing(app, eid).others
    if not others:
        return None
    # one whose submit has not gone yet has neither an id nor anything to cancel
    sent = [j for j in others if j.get("native_id") or j.get("script_path") or j.get("state") != "reserved"]
    named = [f"job {counterpart_driver.called(j)}" + ("" if j.get("native_id") else " (its scheduler id is not known)")
             for j in sent]
    if len(sent) < len(others):
        named.append("a job that is still being submitted (it has no id yet)")
    hands = [sched_jobs.by_hand(counterpart_driver.called(j), scheduler_of(app)) for j in sent]
    by_hand = "" if not hands else (
        " If that session cannot be reached, the user ends its job in their own terminal on the facility: "
        + ", ".join(f"`{cancel}` (`{check}` shows it)" for check, cancel in hands)
        + "; then call teardown_endpoint again.")
    own = sched_jobs.session_block(app, eid)
    left = "" if own["block_state"] == "cold" else (
        f" Job {own['block_job_id']}, which this teardown would have ended," if own["block_job_id"] else
        " This session's own block") + " was left as it is and can still bill."
    return EndpointStatus(status="up", endpoint_id=eid, spend_stopped=False, **own, notice=(
        f"TEARDOWN NOT DONE — nothing was torn down: another hpc-bridge session that is still running has a block on "
        f"this endpoint, {', '.join(named)}, and hpc-bridge could not end that job once the endpoint is gone.{done}"
        f"{left} Tell the user: call stop_endpoint in that session first, then teardown_endpoint here again.{by_hand}"))


async def _end_node_jobs(app: AppCtx, eid: str, call_deadline: float) -> EndpointStatus:
    """The stop of a session's block, one job of hpc-bridge's own (`counterpart_driver`): one cancel, and the
    scheduler's listing says it is gone. Nothing starts another for a command that was on it, so nothing else is waited
    for. `down` once the scheduler lists none of them, and where there was none on this endpoint."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    driver = rt.block.driver if rt is not None else None
    drivers = [driver, *app.leaving]   # (one let go of may still be on its way to its job)
    rows = counterpart_driver.standing(app, eid, drivers).ours
    if driver is None and not rows:
        return await _nothing_there(app, eid, call_deadline)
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
        before = earlier.released_note(app, eid, natives)
        earlier.end_rows(app, eid, freed.ended, "stop")
        try:
            async with _block_turn(app, call_deadline):
                later = _let_node_block_go(app, eid, driver, freed)
        except NotYet:
            return _lock_busy_status(app, eid, released=detail if not freed.left else None)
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


async def _nothing_there(app: AppCtx, eid: str, call_deadline: float) -> EndpointStatus:
    """The stop of an endpoint with no block of the session's on it, nor one a server that ended left: `down`."""
    try:
        async with _block_turn(app, call_deadline):
            asked = app.blocks_asked
            later = _let_node_block_go(app, eid, None, Released())
    except NotYet:
        return _lock_busy_status(app, eid, released=None)
    if later:
        return _draining(app, eid, _unconfirmed_notice("asked_since", detail="nothing of this session's was running"))
    cost.all_gone(app, eid, asked=asked)
    st = EndpointStatus(
        status="down", block_state="cold", endpoint_id=eid, spend_stopped=True,
        notice=f"nothing of this session's was running there: there was nothing to cancel.{_STOP_ONLINE}")
    st._released = "released none"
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
    if now is not None and not later:
        warmth._drop_compute_shape_locked(app, released=not freed.left)
    app.compute_stops += 1
    if freed.left:
        app.earlier.pop(eid, None)
    else:
        app.ssh_left.pop(eid, None)
    return later


async def _teardown_node_jobs(app: AppCtx, fac: Any, eid: str) -> EndpointStatus | None:
    """A teardown's first step: this session's block on the endpoint, one job, and those of servers that are gone are
    ended over the login channel, which the endpoint's deletion takes away. Another live session's is never ended here:
    where one came since the teardown was asked for, nothing is (`_beside_a_live_session`). A campaign's blocks are none
    of them: the question was about those. None: there was none, or the scheduler lists none of them any more. Else the
    teardown's answer: nothing was deleted, and what to do."""
    with sched_channel.bound_call(app, facility=fac, endpoint=eid, given=True):
        rt = app.shapes.get(DEFAULT_SHAPE)
        driver = rt.block.driver if rt is not None else None
        drivers = [driver, *app.leaving]
        if (no := _beside_a_live_session(app, eid)) is not None:
            return no
        rows = counterpart_driver.standing(app, eid, drivers).ours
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
    async with app.turns.one(DEFAULT_SHAPE):
        _let_node_block_go(app, eid, driver, freed)
    cost.all_gone(app, eid, asked=asked)
    return None


# Why a stop could not confirm that spend stopped, by cause: the text of its `draining` answers (`_unconfirmed_notice`,
# `_draining`). `detail`: the release's own words.
_UNCONFIRMED: dict[str, str] = {
    # another hpc-bridge operation holds the endpoint past the stop's budget (`head`: what this stop's cancel did first)
    "lock_busy": ("{head}Spend is NOT confirmed stopped: another hpc-bridge operation holds this endpoint (for example "
                  "a bring-up over SSH, or a long provisioning call), and this stop could not finish within its time. "
                  "Call stop_endpoint again in a little while. The login endpoint stays online for reuse."),
    # the block's cancel, or the listing after it, did not say that its job is gone
    "node_job": ("Spend is NOT confirmed stopped: {why}. The block's job {jobs} may still bill, until it idle-releases "
                 "or reaches its walltime. Call stop_endpoint again in a few seconds. The login endpoint stays online "
                 "for reuse."),
    # the same on a login endpoint that reads offline: the job does not end with the endpoint's manager
    "node_job_offline": ("Spend is NOT confirmed stopped: the login endpoint reads OFFLINE, so the cancel cannot be "
                         "dispatched through it. The block's job {jobs} runs without that endpoint and may still bill, "
                         "until it idle-releases or reaches its walltime. The user checks it with `{check}` and ends "
                         "it with `{cancel}` in their own terminal on the facility. Do not call stop_endpoint again "
                         "while the endpoint is offline: connect_facility stands it up afresh, and a stop then ends "
                         "the job."),
    # the job was ended, and a later yes asked for another block meanwhile
    "asked_since": ("{detail}. Spend is NOT confirmed stopped: another block was asked for meanwhile, and it runs "
                    "on. Call stop_endpoint again to end it too. The login endpoint stays online "
                    "for reuse."),
}


# a teardown that could not end a block's job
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


# Kept back from the call's budget by the stop of the block's job: its bill read, and the answer.
_NODE_JOB_RESERVE_S = 10.0
def _block_turn(app: AppCtx, deadline: float) -> contextlib.AbstractAsyncContextManager[None]:
    """The compute shape's turn (`turns.Turns.one`), waiting no later than `deadline` (monotonic), or half a second:
    another operation can have it for long (a bring-up over SSH, a provisioning call), and the stop must answer within
    its budget. A free one is taken at once, even with no time left (the stop's final locked step must still run)."""
    return app.turns.one(DEFAULT_SHAPE, until=max(deadline, time.monotonic() + 0.5))


def _lock_busy_status(app: AppCtx, eid: str, *, released: str | None) -> EndpointStatus:
    """The stop could not take the endpoint within its budget: another hpc-bridge operation holds it. Nothing is
    confirmed — `released`: what this stop's cancel did before that."""
    head = f"The block's job is gone ({released}). " if released else ""
    return _draining(app, eid, _unconfirmed_notice("lock_busy", head=head))


async def _gone_within(app: AppCtx, deadline: float) -> bool:
    """`_endpoint_gone`, within the stop's budget (out of time: not known gone — the honest `draining` follows)."""
    try:
        async with asyncio.timeout(max(0.01, deadline - time.monotonic())):
            return await _endpoint_gone(app)
    except TimeoutError:
        return False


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
    st = _whole_call(st, "teardown", {"jobs": jobs, "campaigns": campaigns, "swarms": swarms})
    return work_queue.beside_untied(app, _beside_a_newer_block(app, st, stops, asked, "teardown"), "teardown", about)


def _deletes_endpoint(app: AppCtx) -> bool:
    """Whether a teardown can delete the bound endpoint: hpc-bridge stood it up over SSH (the facility's `teardown()`),
    and the session's block is a job it can end. One a facility runs, or the user does, is not ours to delete: a
    teardown lets go of it (`op="detach"`)."""
    return counterpart_driver.serves(app) or facility_ssh(app).teardown is not None


def _torn_down(app: AppCtx) -> None:
    """A teardown's (or a detach's, `_deletes_endpoint`) state clear: every shape dropped, its spend banked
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
    if (bad := _bad_answer(app, given)) is not None:
        return bad
    task = app.teardown_task
    if task is not None and task.done() and not _replayable_teardown(app, task):
        app.teardown_task = None   # a stale result no call saw: not this endpoint's, so never a reason to skip the ask
    if app.teardown_task is not None:
        return await _teardown_endpoint_rest(app, jobs, campaigns)   # awaits it, and starts nothing new
    if swarms == "cancel" and (no := _not_its_swarms(app, swarm_sched.for_stop(app, agent), "teardown", agent)):
        return no
    if app.state.endpoint_id is None:   # nothing to tear down: what can still bill, named; a store we seeded, removed
        st = _teardown_unbound(app, await _teardown_endpoint_rest(app, jobs, campaigns), agent)
        return _unused_yes_ended(app, await _teardown_seeded_store(app, st), "teardown")
    act = _Act(eid=app.state.endpoint_id, facility=app.facility, deadline=0.0, agent=agent)   # what it asks about
    if _deletes_endpoint(app) and counterpart_driver.standing(app, act.eid).others:
        with sched_channel.bound_call(app, facility=act.facility, endpoint=act.eid, given=True):
            await counterpart_driver.read_others(app, act.eid)
        if act.moved(app):
            return _teardown_rebound(app, act)
        if (no := _beside_a_live_session(app, act.eid, _NOTHING_DONE)) is not None:
            return no
    if (_deletes_endpoint(app) and app.login_flow is not None
            and await asyncio.to_thread(app.login_flow.login_required)):
        # no Globus login stored: its cancel and its reads ride Globus Compute — so admission stops, and nothing else
        # is done (never a manager stopped and deleted behind a block that could not be ended). A detach is local, and
        # runs as ever
        async with app.lock:
            work_queue.pause_all(app, "teardown_endpoint was called: admission stops before anything is released")
            state = calls._standing_block(app, DEFAULT_SHAPE)
            rt = app.shapes.get(DEFAULT_SHAPE)
        st = _teardown_failed(app, app.state.endpoint_id, NO_LOGIN)
        st.block_state, st.block_job_id = state, calls._standing_job(rt)
        return st
    if (ask := await _stop_question(app, "teardown", given, agent)) is not None:
        return ask   # nothing was changed: the one call that carries every answer tears down
    if act.moved(app):
        return _teardown_rebound(app, act)   # re-bound during the ask's read: nothing done, and nothing asked of it
    if _deletes_endpoint(app) and (no := _beside_a_live_session(app, act.eid, _NOTHING_DONE)) is not None:
        return no   # another session's block came during the ask's read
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
# none) — this call's context alone
_AWAIT_ONLY = "await"
_TEARDOWN_OF: ContextVar[_Act | str | None] = ContextVar("hpc_bridge_teardown_of", default=None)


def _unanswered(app: AppCtx, campaigns: str | None) -> list[dict]:
    """The campaigns of a teardown's question, read now, where it has no answer for them: it was not asked about one of
    them."""
    return [] if campaigns in _ANSWERS else work_queue.split_ends(app, work_queue.live_campaigns(app))[0]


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
        named = ", ".join(f"{r['id']} ({_swarm_jobs_words(app, r)} on {r.get('facility')})"
                          for r in rows)
        theirs = _not_the_callers(rows, agent)
        ends = [f'cancel("{r["id"]}")' for r in rows if r not in theirs]
        words.append(f"A swarm of yours can still bill: {named}. A teardown with nothing bound ends none: "
                     + (f"{' or '.join(ends)} ends it, or " if ends else "")
                     + (f"{_how_theirs_end(theirs)}." if theirs else 'stop_endpoint(swarms="cancel").'))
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
    sent. In every shape's turn: no bring-up can seed or reuse the store meanwhile. Nothing bills either way, so the
    status is the teardown's."""
    remove = facility_ssh(app).remove_seeded_store
    seeded = facility_ssh(app).seeded_store
    if remove is None or seeded is None or st.status not in ("down", "draining"):
        return st
    host = facility_meta(app).alias or "the login node"
    report: dict | None
    async with app.turns.every():
        if app.state.endpoint_id is not None or app.teardown_task is not None:
            return st   # an endpoint came up meanwhile: the store is its own now, and its teardown removes it
        try:
            ours = seeded()   # local: no SSH, and no sign-in asked for, unless there is a store of ours to remove
        except OSError as exc:
            report = {"unknown": str(exc)}
        else:
            if not ours:
                return st
            async with app.turns.aside("login"):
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
    teardown already under way — acts on nothing before the claim). It asked first, in one question (`_stop_question`),
    and acts only on the call that carries every answer. Our Jobs-mode jobs outlive the endpoint: jobs="cancel" ends
    them before it goes (`_teardown_cancel_jobs`: the cancel rides its login channel) — and when the cancel did not go
    to each of them, nothing is torn down (`sched_jobs.cancel_refused`); jobs="keep" leaves them billing. A campaign's
    blocks are jobs of their own too: campaigns="cancel" aborts it and ends them before the endpoint goes, and where the
    cancel did not go nothing is torn down (`_teardown_end_untied`); "keep" pauses it and cancels its blocks that have
    not started (`_teardown_keep_untied`): it finishes what it has out. A kind that turned up while it acted — one its
    answers do not end — is never ended unasked, nor asked about as if nothing had been done: nothing is torn down, and
    the answer says what was done (`_teardown_not_done`). Each act checks first that the session is still bound to the
    endpoint it asked about (`_Act.check`: after every await, the claim's lock included), or it does nothing more and
    says what it did (`_teardown_rebound`); what ends with no await before the claim — a facility endpoint's campaigns
    drained — goes after the last check of late work, so a refusal there never follows it unsaid (the branch's review
    round 2). Then the claim, of the endpoint it asked about alone, and the answer names each job of ours that can still
    bill (`_teardown_jobs`, `sched_jobs.after_teardown`; never `down` while one does, nor while an approved hand submit
    is still open). With no `act` it starts no teardown: it awaits the one under way, or tears nothing down
    (`_AWAIT_ONLY`)."""
    cancel: sched_jobs.StopCancel | None = None
    ended: list[CancelResult] = []   # the campaigns it ended first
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
            # each its own act: never one of an endpoint bound since (review round 2)
            for c in work_queue.split_ends(app, work_queue.live_campaigns(app))[0]:
                act.check(app)
                res = await _teardown_end_untied(app, act, c)
                if isinstance(res, EndpointStatus):
                    return res
                ended.append(res)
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
            async with asyncio.timeout(act.left(40.0)):
                listed = await work_queue.blocks_listed(app, camp)
            if not listed:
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
        act.check(app)
        act.did.append(f"campaign {c['id']} paused (nothing more is admitted), and a cancel sent for its blocks that "
                       "had not started")
        try:
            with sched_channel.bound_call(app, facility=act.facility, endpoint=act.eid, given=True):
                async with asyncio.timeout(act.left(60.0)):
                    await work_queue.keep_untied(app, c)
        except Exception as exc:  # noqa: BLE001 - what is still up is named in the answer
            print(f"hpc-bridge: the teardown's cancel of the queued blocks of campaign {c['id']} failed "
                  f"({type(exc).__name__}: {exc})", file=sys.stderr)
    act.check(app)


def _teardown_not_done(app: AppCtx, act: _Act, campaigns: str | None) -> EndpointStatus | None:
    """Read again before the claim, with no await after it: work the teardown's answers do not end that turned up while
    it acted (a swarm not settled, a campaign its answer does not cover), another live session's block that did
    (`_beside_a_live_session`), or a session re-bound meanwhile to another endpoint than the one it asked about (`act`:
    `_teardown_rebound`). Either way NOTHING is torn down — a teardown would end the late work unasked, or the wrong
    endpoint — and the answer says what this call did (`act.did`) and how to go on: never "Nothing was done" once it has
    acted (the branch's review round 1: a race guard asked after an abort, and a re-bind during the cancel was claimed).
    Its block as it is (`sched_jobs.session_block`). None: the claim may go ahead."""
    if act.moved(app):
        return _teardown_rebound(app, act)
    done = (" This call had already done this: " + "; ".join(act.did) + "." if act.did else "")
    if _deletes_endpoint(app) and (no := _beside_a_live_session(app, act.eid, done or _NOTHING_DONE)) is not None:
        return no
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
        f"question, so it was never asked about.{done} Ask the user about it, then call teardown_endpoint again with "
        f"an answer for {kinds}: \"cancel\" ends it before the endpoint goes, \"keep\" leaves it billing."))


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
        async with asyncio.timeout(left(25.0)):
            await sched_jobs.reconcile_pending(app, budget_s=min(20.0, left(20.0)))
        async with asyncio.timeout(left(40.0)):
            live = await sched_jobs.billing_jobs(app, reconcile=False)
        act.check(app)   # re-bound during these reads: no cancel goes to what they read (review round 2)
        if not live:
            return sched_jobs.StopCancel()
        async with asyncio.timeout(left(25.0)):
            out = await sched_jobs.cancel_for_stop(app, live)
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
                async with asyncio.timeout(max(0.5, min(20.0, end - time.monotonic()))):
                    await sched_jobs.relist(app, out)
                if act.moved(app):   # re-bound during it: what it listed is not this endpoint's
                    break
            first = False
            async with asyncio.timeout(max(0.5, min(40.0, end - time.monotonic()))):
                still = await sched_jobs.billing_jobs(app, reconcile=False)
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
        async with asyncio.timeout(40.0):
            live = await sched_jobs.billing_jobs(app, reconcile=False, fresh=False)
    except TimeoutError:
        return [], "the read did not finish in time"
    except Exception as exc:  # noqa: BLE001 - said in the answer, which is then never `down`
        print(f"hpc-bridge: the teardown could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return [], f"{type(exc).__name__}: {exc}"
    return live, None


async def _teardown_endpoint_blocks(app: AppCtx) -> EndpointStatus:
    """FULLY tear the endpoint down: end the billed block's job, then `gce stop` + delete the login
    manager over SSH (the facility's `teardown()`), and clear ALL shape/state so nothing lingers.
    The rare, explicit 'destroy it' op — normally the login endpoint STAYS ONLINE for zero-SSH reuse
    and costs nothing; a later run_shell would re-bootstrap a fresh endpoint from scratch.

    The SSH ops run in a task (`app.teardown_task`): this call waits `config.teardown_wait_s()` (60 s) for them and
    otherwise returns `tearing_down`; calling again waits again / reports the finished result.

    Everything that decides WHAT is torn down happens in ONE locked section with no await before it: the SSH
    teardown is claimed and snapshotted there (the task then runs on that facility and endpoint, whatever a
    parallel connect_facility binds), and an endpoint that is not ours to delete is detached there outright. A teardown
    awaiting anything before claiming could be retargeted at the facility a parallel connect binds (review 2026-09-05
    #3)."""
    async with app.turns.every():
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
        if task is None and eid is None and not counterpart_driver.serves(app) and warmth._prune_left(app):
            # already detached, but a block it left may still bill: say so again, never a bare 'down' (#178)
            return _left_blocks_status(app, None, None, "", op="detach")
        if task is None and eid is None:
            return EndpointStatus(status="down", block_state="cold", notice="no endpoint was up")
        if task is None and not _deletes_endpoint(app):
            # Not ours to destroy (a facility's endpoint, or one the user runs), and there's no release channel:
            # detach — drop our shapes/state so nothing of ours lingers — and say exactly that. The endpoint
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
            # `down`: OUR state is fully cleared; the endpoint is untouched — and so is its block
            return _left_blocks_status(app, eid, current, lost, op="detach")
        if task is None:
            assert eid is not None  # the no-endpoint case returned above
            app.teardown_eid, app.teardown_release, app.teardown_asked_code = eid, False, False
            # a repair a cancelled call left running is cancelled here (no await: the claim stays one step) and the
            # teardown task waits for it to unwind before the login-node ops (review round 2, 2026-10-31)
            warmth._abandon_env_repairs(app)
            task = app.teardown_task = app.reconciler.start(
                "teardown", _run_teardown(app, app.facility, eid), key=eid, awaited=True,
                context=sched_channel.detached_context())   # (no rides: r2 S4)
    return await _await_teardown(app, task)


def _replayable_teardown(app: AppCtx, task: asyncio.Task) -> bool:
    """A FINISHED teardown's result is worth replaying only if it is the end of the endpoint still in question: its
    'down', or the 'draining' that names an older version's block or could not read whether there is one
    (`_finish_teardown`). The call after it finds nothing bound, and reads the record again (`_teardown_unbound`).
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
    if app.state.endpoint_id is None:
        return res.status in ("down", "draining")
    return (res.status != "down" and not app.teardown_asked_code
            and app.state.endpoint_id == app.teardown_eid)


async def _run_teardown(app: AppCtx, fac: Any, eid: str) -> EndpointStatus:
    """The SSH teardown, start to finish, as ONE task on the facility/endpoint snapshotted when it was claimed: end the
    blocks' jobs, stop the spend clock, gate on a one-time code if needed, then the login-node ops. Never raises —
    _await_teardown returns its result to whichever call is waiting."""
    try:
        await warmth._settle_env_repairs(app)   # the repair the claim cancelled: unwound before anything here runs
        asked = app.blocks_asked   # the blocks this teardown ends: a later yes's is none of them
        if (kept := await _teardown_node_jobs(app, fac, eid)) is not None:
            return kept
        # nothing of the endpoint's blocks is left: stop the spend clock NOW, as stop_endpoint does — not after the
        # login-node ops (minutes on Expanse), and not never on the one-time-code path (review 2026-09-05 #6c). The
        # spend stays in the session total (app.released_spend)
        app.teardown_release = True
        await warmth._drop_compute_shape(app)
        spend_view.settle_released(app, eid, asked=asked)
        async with app.lock:
            app.ssh_left.pop(eid, None)
        gate = await _teardown_preauth_gate(app, eid, fac=fac)
        if gate is not None:
            return gate
        # another session may have got its yes during those awaits: the last look before its login channel would go
        if (no := _beside_a_live_session(app, eid, " Any block of this session's there had been ended by then."
                                         )) is not None:
            return no
        return await _finish_teardown(app, eid, asked=asked, fac=fac)
    except Exception as exc:  # noqa: BLE001 - a waiting call must get a structured answer, never an exception
        return _teardown_failed(app, eid, _raised("teardown", exc), fac=fac)


def _release_words(app: AppCtx, *, sentence: bool = False) -> str:
    """What is TRUE of this teardown's block release, for the agent to relay (`sentence`: capitalised to open one)."""
    words = ("the block release went through" if app.teardown_release else
             "the block release is still in progress (the login channel may be warming)")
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
    notice = "endpoint fully torn down (block released; manager gce-stopped + deleted)"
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
                if report.get("login_worker_ended"):
                    deleted += "; its login worker, which had outlived it, ended too"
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
                notice = f"endpoint fully torn down (block released; {deleted}; {creds}{ssh})"
                if report.get("record_error"):   # the login node's work is done; only the local record is stale
                    notice += f". But {report['record_error']}"
                # what of it is left on that login node, read there after the teardown (the value-study pilot)
                left = report.get("footprint")
                if isinstance(left, LoginFootprint):
                    notice += f". Read after the teardown: {footprint.words(left, when='after the teardown')}"
    async with app.turns.every():  # clear everything so a stray run_shell can't silently revive a stale endpoint
        # — unless a connect meanwhile bound a NEW endpoint: that state is its, not this teardown's to clear
        if app.state.endpoint_id in (eid, None):   # its blocks' hours stay in the session's spend (the boundary's)
            _torn_down(app)
        app.ssh_left.pop(eid, None)
        app.check_learning.pop(eid, None)   # and its login node's worker: nothing of it carries to a new one (#379)
        cost.all_gone(app, eid, asked=asked)
        governance.end_gone_blocks(app, eid)
        older, unread = earlier.left_by_older(app, eid)
        # their records close; those nobody could read stay, for the next call to name (`_teardown_unbound`)
        earlier.end_endpoint(app, eid, "teardown", older=unread is None)
    gone = report.get("footprint") if isinstance(report, dict) else None
    st = EndpointStatus(
        status="down",
        block_state="cold",
        endpoint_id=eid,
        notice=notice + ". It will NOT be reused — a fresh connect_facility re-bootstraps over SSH. "
        "Do NOT call run_shell now (it would provision a new endpoint).",
        login_footprint=gone if isinstance(gone, LoginFootprint) else None,
    )
    if older:   # nothing cancelled such a block, and nothing here can read it any more
        named, job, by_user = _older_block(older)
        st.status, st.spend_stopped, st.block_job_id = "draining", None, job
        st.notice = (f"Spend is NOT confirmed stopped: {named} normally ends with its endpoint, but nothing here "
                     f"confirmed that, and no later call can. {by_user}. The rest is done: {st.notice}")
    elif unread is not None:
        by_user = _scheduler_cmds(scheduler_of(app))[2].format(user="$USER")
        st.status, st.spend_stopped = "draining", None
        st.notice = ("Spend is NOT confirmed stopped: hpc-bridge's record of the blocks that an older version started "
                     f"through this endpoint could not be read ({unread}), so whether one is still up is not known. "
                     f"The user lists their jobs with `{by_user}` in their own terminal on the facility; calling "
                     f"teardown_endpoint again reads the record once more. The rest is done: {st.notice}")
    return st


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
    reporting "DELETE FAILED" about an endpoint that is in fact still running. The block's job has already been
    ended, so spend is halted before the user is asked for anything. None = proceed."""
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
