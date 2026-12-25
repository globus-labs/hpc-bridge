"""What stop_endpoint says: that it could not read hpc-bridge's ledger, that another call has the user's yes to a newer
block; and on an endpoint with no cancel channel (a facility's, or one the user runs), the NO CANCEL WAS ISSUED notice
naming every block left billing and the user's own commands to end it."""
from __future__ import annotations

import time
from typing import Literal

from ..context import AppCtx, LeftBlock, _left_state, facility_caps, facility_meta
from ..resources import ALLOWANCE_WORDS
from ..terms import queue_word
from .phrases import _PARSL_NAME_NOTE, _clock_time, _partition_account, _scheduler_cmds


def _ledger_unread_notice(app: AppCtx, op: Literal["stop", "teardown"], exc: BaseException, *, busy: bool,
                          job: str | None) -> str:
    """A stop or a teardown that could not read hpc-bridge's ledger. The ledger says which jobs, campaigns and swarms
    are ours and still live: without it a release could end one the user was never asked about, so it goes no
    further. `busy`: another process holds it, and the same call soon works; else calling again does not help and the
    user is told at once. `job`: the compute block's scheduler job, where this process knows it."""
    cancel, _check, by_user = _scheduler_cmds(facility_meta(app).scheduler)
    why = ("could not be read: another hpc-bridge process holds it" if busy else
           f"could not be opened or read ({type(exc).__name__}: {str(exc).rstrip('.')})")
    then = (f"Call {op}_endpoint again in a few seconds. If it is still held after a few tries, tell the user:" if busy
            else f"Tell the user now: {op}_endpoint can end nothing until the ledger can be read again. Meanwhile")
    return (f"The {op} is not done: hpc-bridge's ledger, its own record of the jobs, campaigns and swarms it started, "
            f"{why}. Without it the {op} cannot tell whose work it would end, so it went no further, and spend is NOT "
            f"confirmed stopped: what was up can still bill. {then} they can see what is running with "
            f"`{by_user.format(user='$USER')}` and end {'the compute block' if job else 'a job of hpc-bridge'} with "
            f"`{cancel.format(job=job or '<job>')}`.")


def _newer_block_notice(op: Literal["stop", "teardown"], job: str | None, *, let_go: bool) -> str:
    """A stop or a teardown beside another call's confirmed bring-up of a block it was not asked to end. `job`: that
    block's scheduler job, where it is known. `let_go`: hpc-bridge has let go of that block since, and no release that
    began after its yes was confirmed. What became of the block this call was for follows, in its own words."""
    if let_go:
        return (f"Spend is NOT confirmed stopped: while this {op} ran, another call had the user's yes to a new "
                "compute block. hpc-bridge has let go of that block since, and no release made after that yes has "
                f"confirmed it gone, so it may still run. Call {op}_endpoint again to confirm it. The rest speaks "
                f"only of what this {op} was for:")
    named = f" (scheduler job {job})" if job else ""
    return (f"Spend is NOT confirmed stopped: while this {op} ran, another call had the user's yes to a new compute "
            f"block{named}, and this {op} leaves that block as it is. Once that call has answered, call {op}_endpoint "
            f"again for the new block. The rest speaks only of what this {op} was for:")


def _yes_ended_notice(op: Literal["stop", "teardown"]) -> str:
    """A stop or a teardown beside another call's confirmed block whose job was not submitted yet: it ended that too."""
    return (f"Another call had the user's yes to a compute block and was still bringing it up: this {op} ended that "
            "yes as well, and no job is submitted for it. The next block is a new question.")


_STOP_ONLINE = " The login endpoint stays online for reuse (reconnecting is zero-SSH)."


# (a walltime bound counts the charge allowance a facility may bill past it: warmth._bill_end, and an earlier session's
# block named from its record alike, earlier._left)
_UNTIL_WHY = {
    "idle": "",
    "walltime": f" (its walltime and the {ALLOWANCE_WORDS}: the facility's idle window is unknown here)",
    "busy": f" (its walltime and the {ALLOWANCE_WORDS}: work of ours may still be running on it)",
    "earlier": f" (its walltime and the {ALLOWANCE_WORDS}: when the earlier session last used it is unknown here)",
}

# At most this many earlier queued checks are named one by one (most recent first); the rest are counted.
_CHECKS_NAMED = 5

def _same_job(a: object, b: object) -> bool:
    """Two names of one scheduler job: equal, or equal up to the first dot (PBS's `123.server` and `123`)."""
    x, y = str(a or ""), str(b or "")
    return bool(x and y) and (x == y or x.split(".")[0] == y.split(".")[0])


def _steward_ended(job: str, agent_at: tuple[str, float], cancel: str) -> str:
    """A facility block's job its steward's `end()` was accepted for, said as far as it is first-hand: the steward
    accepted `end()` and answered `cancelling <job>` at T — an answer it gives BEFORE it runs its cancel
    (counterpart.Steward: 0.2 s later), so it is no word that the job ended. The scheduler's accounting is the
    confirmation; the user's own cancel stays as the fallback, if the job is still listed. Never `down`."""
    at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(agent_at[1]))
    return (f"Its steward accepted `end()` for scheduler job {job} and answered `cancelling {job}` (first-hand: its "
            f"`end()` answer at {at}); the scheduler's accounting follows. If job {job} is still listed on the "
            f"facility, the user ends it with `{cancel.format(job=job)}`.")


def _no_cancel_notice(app: AppCtx, blocks: list[LeftBlock], now: float, *, current: LeftBlock | None = None,
                      lost: str = "", op: str = "stop", ended: dict[str, tuple[str, float]] | None = None) -> str:
    """What a stop or detach on an endpoint with no cancel channel (a facility's, or one the user runs) leaves billing,
    said so the agent can relay it (#178).
    It LEADS with the fact that no cancel was issued, then names each block left (`blocks`: this call's own —
    `current` — first, then the ones an earlier stop, detach, reconnect or switch left): its scheduler job, the latest
    it can bill until as a clock time (possibly sooner, not verified), the user's own commands to end it and check on
    it there — and never a check from here: run_shell or a confirmed ensure_endpoint_up after a stop is a task, which
    can keep the block alive or start a new one. This call's own block is said to be in `session_spend` to its latest
    end; an earlier one is still in it, as it was counted when it was left (a re-bind keeps the session's spend), and a
    block a queued check may start is never counted. `op`: "stop" (draining, final) or "detach".

    `ended` (a stop, hpc_bridge.stewards.end_facility): the jobs whose steward accepted `end()` → (agent, when). That
    block alone is said as its steward having accepted `end()` (first-hand: its answer, `cancelling <job>`, and when),
    the scheduler's accounting the confirmation, and the user's own cancel kept as the fallback if it is still listed;
    the answer then leads with that, since hpc-bridge still issued no cancel of its own. Everything else is said as
    before."""
    cancel, check, by_user = _scheduler_cmds(facility_meta(app).scheduler)
    word = queue_word(app)
    theirs = facility_caps(app).facility_endpoint
    where_to = "a facility endpoint" if theirs else "an endpoint the user runs"
    starter = "facility" if theirs else "endpoint"
    if app.worker_user:
        find = f"`{by_user.format(user=app.worker_user)}`"
    else:
        find = (f"`{by_user.format(user='<your account there>')}` (the account the facility maps your identity to, "
                "maybe not your login name)")
    find += f" on the facility ({_PARSL_NAME_NOTE})"
    unknown_end = f"ends it with `{cancel.format(job='<id>')}`; relay both."
    ended = dict(ended or {})
    said: set[str] = set()
    out = [(f"END ACCEPTED BY ITS STEWARD: hpc-bridge has no cancel channel on {where_to} and issued no cancel "
            "of its own; the block's steward accepted end() for its job — the scheduler's accounting is the "
            "confirmation." if ended else
            f"NO CANCEL WAS ISSUED: hpc-bridge has no cancel channel on {where_to}.")]
    if lost:
        out.append(lost.strip())
    spend, earlier_named, checks = "", False, []
    for b in blocks:
        state, own = _left_state(b, now), b is current
        hit = next((j for j in ended if b.kind == "block" and _same_job(j, b.job)), None)
        if hit is not None:
            said.add(hit)
            out.append(_steward_ended(str(b.job), ended[hit], cancel))
            if own and b.until is not None and state != "released":   # what is counted stays as it was (R3)
                spend = (f"session_spend counts it to {_clock_time(b.until, now, rel=False)} (an upper bound; a "
                         "block confirmed again after a stop counts from its new confirmation).")
            continue
        if b.kind == "held":   # #212: no block seen, and the last check's submit may have queued a job
            earlier = "" if own else f"Left by an earlier {b.how} at {_clock_time(b.left_at, now, rel=False)}: "
            earlier_named = earlier_named or not own
            where = _partition_account(b.partition, b.account, word)
            out.append(f"{earlier}{'The' if own else 'the'} block request on {where} may have queued a job: {b.held}, "
                       "and parsl read no job id, so a job of it may be queued and billing — session_spend does not "
                       f"count it; its job id is unknown here. The user finds it with {find} and {unknown_end}")
            continue
        if state == "queued":
            if own:
                where = _partition_account(b.partition, b.account, word)
                out.append(f"A check of ours is still queued there ({where}): the {starter} will start (or keep) a "
                           "block for it, which bills until its idle window passes — session_spend does not count "
                           f"that block; its job id is unknown here. The user finds it with {find} and {unknown_end}")
            else:
                checks.append(b)
            continue
        earlier = "" if own else f"Left by an earlier {b.how} at {_clock_time(b.left_at, now, rel=False)}: "
        earlier_named = earlier_named or not own
        name = f"scheduler job {b.job}" if b.job else "a block of ours (its job id is unknown here)"
        name = (name[:1].upper() + name[1:]) if own else name
        least = " (at least this one: the endpoint can run more than one block)" if b.multi else ""
        if state == "released":
            assert b.until is not None
            how = (f"the user checks with `{check.format(job=b.job)}` on the facility and ends it with "
                   f"`{cancel.format(job=b.job)}` if it is still there." if b.job else
                   f"the user checks with {find}.")
            out.append(f"{earlier}{name}{least} is presumed released by {_clock_time(b.until, now)} (not verified); "
                       f"{how}")
        else:
            if b.until is not None:
                when = (f"until {_clock_time(b.until, now)} at the latest{_UNTIL_WHY.get(b.bound or 'idle', '')}, "
                        "possibly sooner (not verified)")
                if own:
                    spend = (f"session_spend counts it to {_clock_time(b.until, now, rel=False)} (an upper bound; a "
                             "block confirmed again after a stop counts from its new confirmation).")
            else:
                when = ("— when it ends is unknown here (the facility's idle window and its walltime are both unknown"
                        + ("; session_spend counts it only up to now)" if own else ")"))
            how = (f"The user ends it now with `{cancel.format(job=b.job)}`, or checks it with "
                   f"`{check.format(job=b.job)}`, on the facility; relay both." if b.job else
                   f"The user finds it with {find} and {unknown_end}")
            out.append(f"{earlier}{name}{least} may still be running and billing {when}. {how}")
        if b.check_queued:
            out.append(f"A check of ours is also still queued there, so the {starter} may keep this block or start "
                       "another.")
        if b.held:   # #212: the block was up, and the last check's submit may have queued another job beside it
            out.append(f"The last block request may also have queued another job: {b.held}, and parsl read no job "
                       f"id. The user finds it with {find}.")
    if checks:  # earlier queued checks, newest first: dated and hedged, never dropped (the queue wait is unbounded)
        named = [f"{_partition_account(b.partition, b.account, word)} at {_clock_time(b.left_at, now, rel=False)}"
                 for b in checks[:_CHECKS_NAMED]]
        more = f", and {len(checks) - _CHECKS_NAMED} more" if len(checks) > _CHECKS_NAMED else ""
        one = len(checks) == 1
        out.append(f"{'A check' if one else 'Checks'} of ours {'was' if one else 'were'} still queued there "
                   f"({'; '.join(named)}{more}) when an earlier stop, detach, reconnect, switch or session left "
                   f"{'it' if one else 'them'}; {'it' if one else 'each'} may have run since, and a block "
                   f"{'it' if one else 'one'} started bills until its idle window passes — session_spend does not "
                   f"count it. The user finds {'it' if one else 'them'} with {find}, started after "
                   f"{'that time' if one else 'those times'}, and {unknown_end}")
    for job, agent_at in ended.items():   # an accepted end() for a job no block left here names (its job id unknown)
        if job not in said:
            out.append(_steward_ended(job, agent_at, cancel))
    if not blocks:
        out.append("No block of ours is known to be running there.")
    probe = ("don't check from here (run_shell or a confirmed ensure_endpoint_up is a task that can keep the block "
             "alive or start one)")
    if op == "stop":
        out.append(f"'draining' is final: don't call stop_endpoint again, and {probe}.")
    else:
        runs = "the facility runs" if theirs else "the user runs"
        out.append(f"Detached: nothing of ours to tear down ({runs} the endpoint); {probe}. "
                   "connect_facility re-attaches with zero SSH.")
    if spend:
        out.append(spend)
    if earlier_named:
        out.append("A block left earlier is still in session_spend, counted to the end named when it was left.")
    if op == "stop":
        out.append("The endpoint stays available.")
    return " ".join(out)
