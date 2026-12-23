"""What stop_endpoint says: on an SSH endpoint, its answer by the evidence it has (`down` once the release is confirmed
and no check of ours can still start a block; `draining` while one is queued; a scheduler command that failed; nothing
to cancel after a REJECTED submission); on a facility endpoint, which has no cancel channel, the NO CANCEL WAS ISSUED
notice naming every block left billing and the user's own commands to end it."""
from __future__ import annotations

import time
from collections.abc import Collection
from typing import Literal

from ..context import AppCtx, LeftBlock, Rejection, SentCheck, _left_state, facility_meta
from ..resources import ALLOWANCE_WORDS
from ..terms import queue_word
from .phrases import _PARSL_NAME_NOTE, _clock_time, _partition_account, _scheduler_cmds, _skipped_end, _wall_clock


def _failed_release_notice(failure: str, *, queued: bool) -> str:
    """A stop whose release met a FAILED scheduler command — the listing could not be read, or the scheduler refused
    a cancel (a PBS job already exiting): neither a cold channel nor a confirmed release. The command's own words are
    quoted, with what it did cancel; `queued`: a check of ours is also still queued on the endpoint."""
    more = (" A check of ours is also still queued on the endpoint, which can start a block to run it." if queued
            else "")
    return (f"Spend is NOT confirmed stopped: a scheduler command on the login node failed — {failure!r} — so "
            f"hpc-bridge cannot confirm what is left of this endpoint's blocks.{more} Call stop_endpoint again in a "
            "little while; if the same command keeps failing, the facility's scheduler may be down or refusing: tell "
            "the user, who can check and cancel the jobs on the facility (squeue / scancel, qstat / qdel). The login "
            "endpoint stays online for reuse.")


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


_STOP_ONLINE = " The login endpoint stays online for reuse (reconnecting is zero-SSH)."


def _rejected_stop_notice(then: str = "", cause: str | None = None, *, by_scheduler: bool = True) -> str:
    """The `down` of a stop after a REJECTED submission that found nothing in the scheduler: nothing was ever created to
    cancel — the same fact the REJECTED answer gave, with the same cause (`ShapeRuntime.rejection`: the scheduler's own
    words when it gave them), never a claim that a block was released. `by_scheduler` False: the submission failed
    before the scheduler answered (a full home), and is said so. `then`: what else settled the stop (a sentence, before
    the closing one)."""
    why = f" ({cause})" if cause else ""
    what = ("the scheduler REJECTED the block's submission" if by_scheduler else "the block's submission failed")
    return (f"nothing to cancel: {what}{why}, so no block was created and none bills (released none)."
            f"{then}{_STOP_ONLINE}")


# A stop names at most this many task ids, then "+N more".
_MAX_TASK_IDS = 3


def _task_ids(items: Collection[SentCheck]) -> str:
    """" (task a, b, c +N more)" for a notice, or ""."""
    ids = [t for c in items if (t := c.tid)]
    if not ids:
        return ""
    more = f" +{len(ids) - _MAX_TASK_IDS} more" if len(ids) > _MAX_TASK_IDS else ""
    return f" (task {', '.join(ids[:_MAX_TASK_IDS])}{more})"


def _command_ids(cmds: Collection[SentCheck]) -> str:
    """" (task a, b)" for a notice about commands of ours, the ones with no task id yet named by when they were sent to
    the compute block — never an id it does not have (a command whose handle was dropped before the SDK had its id read
    "(task unknown id)"); "" when nothing is known of them."""
    ids = [t for c in cmds if (t := c.tid)]
    more = f" +{len(ids) - _MAX_TASK_IDS} more" if len(ids) > _MAX_TASK_IDS else ""
    parts = [f"task {', '.join(ids[:_MAX_TASK_IDS])}{more}"] if ids else []
    unnamed = [c.sent_at for c in cmds if not c.tid]
    if unnamed:
        first = min(unnamed)
        when = "" if first <= 0 else (   # (a row read back from disk may not say when it was sent)
            f" at {_wall_clock(first)}" if len(unnamed) == 1 else f" from {_wall_clock(first)} on")
        parts.append(f"sent{when}, its task id not known yet" if len(unnamed) == 1 else
                     f"{len(unnamed)} sent{when}, their task ids not known yet")
    return f" ({'; '.join(parts)})" if parts else ""


def _check_words(items: Collection[SentCheck], word: str) -> tuple[str, bool]:
    """(what, plural) for a stop's notice: "hpc-bridge's check for the block on partition 'x' (task …)", and/or
    "hpc-bridge's command whose result the client lost (task …)" (`_command_ids`), and/or "2 batch rows that were out on
    a block that ended (task …)"."""
    checks = [c for c in items if c.what == "check"]
    cmds = [c for c in items if c.what == "command"]
    rows = [c for c in items if c.what == "row"]
    parts = []
    if checks:
        on = " and ".join(_partition_account(*t, word) for t in dict.fromkeys(c.terms for c in checks))
        parts.append(f"hpc-bridge's check{'' if len(checks) == 1 else 's'} for the block on {on}{_task_ids(checks)}")
    if cmds:
        parts.append(f"hpc-bridge's command{'' if len(cmds) == 1 else 's'} whose result the client lost"
                     f"{_command_ids(cmds)}")
    if rows:
        parts.append(f"{len(rows)} batch row{'' if len(rows) == 1 else 's'} that {'was' if len(rows) == 1 else 'were'} "
                     f"out on a block that ended{_task_ids(rows)}")
    return " and ".join(parts), len(items) != 1


def _check_pending_notice(app: AppCtx, pending: Collection[SentCheck], *, released: str | None, unknown: bool,
                          waited_s: float, fresh: bool = True, reason: str = "", looked: str | None = None) -> str:
    """A stop with a task of ours still queued on a compute user endpoint (`warmth._check_states`): the endpoint can
    start a block to run it — after a stop cancelled one, parsl submits another for a task still outstanding — so spend
    is NOT confirmed stopped, whatever the release found (#24). `fresh`: the endpoint gives each block request its own
    compute user endpoint, which gives a check up once its first pilot is cancelled, so calling again is the way; on an
    endpoint of an earlier plugin (one compute user endpoint) a cancel never ends a queued task, and only
    teardown_endpoint does. `reason`: why the release itself was not confirmed, when it was not. `looked`: the stop also
    read the check's own user endpoint on the login node, and this is why that did not settle it."""
    what, plural = _check_words(pending, queue_word(app))
    they, it, is_, its, stays = (("they", "them", "are", "their", "stay") if plural else
                                 ("it", "it", "is", "its", "stays"))
    where = "still queued or running" if any(c.what == "command" for c in pending) else "still queued"
    if unknown:  # not read: what the service would say is not known
        where, is_ = f"may {where.replace('still', 'still be')}", ""
    dead = next((c.dead for c in pending if c.dead is not None), None)
    died = (f" Pilot {dead.job} FINISHED (exit status {dead.exit_status}) before it ran {it}." if dead else "")
    head = f"compute block released over AMQP ({released}). " if released else ""
    read = f" ({its} state could not be read from the service)" if unknown else ""
    waited = f" This stop waited {int(waited_s)} s for the endpoint to give {it} up." if waited_s >= 1 else ""
    if looked:  # the stop read the check's own user endpoint on the login node too: what kept that from settling it
        waited += (f" hpc-bridge also looked on the login node and cannot rule out that {they} "
                   f"can still start a block: {looked}.")
    if all(c.what == "row" for c in pending):   # they end by themselves, on any endpoint: no teardown is ever needed
        last = max((c.ceiling_at or 0.0 for c in pending), default=0.0)
        then = (f" The endpoint gives {it} up about two minutes after that block ended"
                + (f", and hpc-bridge counts {it} no longer than {_wall_clock(last)}" if last else "")
                + ". Call stop_endpoint again in about a minute: it cancels a block that started and looks again.")
    elif fresh:
        then = (" Call stop_endpoint again in about a minute: each call cancels what it finds and looks again. "
                f"If {they} {stays} queued call after call, teardown_endpoint ends {it} (the user's call).")
    else:
        then = (f" This endpoint was set up by an earlier hpc-bridge and keeps one compute user endpoint, which starts "
                f"another block for a queued task after every cancel: stopping does not end {it}, only "
                f"teardown_endpoint does (the user's call). Short of that, the block it starts runs {it} and then "
                f"idles out (~10 min after its last task{_skipped_end(app)}).")
    return (f"{head}Spend is NOT confirmed stopped: {reason}{what} {is_ + ' ' if is_ else ''}{where} on the "
            f"endpoint{read}, which can "
            f"start a block to run {it}.{died}{waited}{then} The login endpoint stays online for reuse.")


def _lost_checks_words(app: AppCtx, lost: Collection[tuple[SentCheck, str, str]]) -> str:
    """Why a check the service still lists as queued can never start a block (stopping._settle_by_evidence): its own
    user endpoint received it and went into bad state, which failed it, then stopped for good — and why the service
    does not know: that endpoint's report of the failure was lost on its own side (a globus-compute-endpoint race)."""
    what, plural = _check_words([c for c, _, _ in lost], queue_word(app))
    they, them = ("they", "them") if plural else ("it", "it")
    ueps = list(dict.fromkeys(u for _, u, _ in lost))
    when = ", ".join(dict.fromkeys(b for _, _, b in lost))
    several = len(ueps) > 1
    whose = "their user endpoints" if several else ("their user endpoint" if plural else "its user endpoint")
    dead = next((c.dead for c, _, _ in lost if c.dead is not None), None)
    died = f" (pilot {dead.job} FINISHED, exit status {dead.exit_status}, before it ran {them})" if dead else ""
    return (f"{what} cannot run{died}: {whose} on the login node ({', '.join(ueps)}) received {them} and went into "
            f"bad state (at {when}, the login node's time), which failed {them}; {'they' if several else 'it'} then "
            "shut down, nothing of " + ("them" if several else "it") + " runs there, and the endpoint has not started "
            + ("them" if several else "it") + f" again, so no block of ours can start for {them}. The report that "
            f"{they} failed was lost on the endpoint's own side (a known globus-compute-endpoint race: a user endpoint "
            f"in bad state stops before it sends that report), which is why the Globus Compute service still lists "
            f"{them} as queued")


def _stop_down_notice(app: AppCtx, detail: str, *, rejected: Rejection | None,
                      gave_up: Collection[SentCheck], ran: bool,
                      lost: Collection[tuple[SentCheck, str, str]] = ()) -> str:
    """The `down` of an SSH stop: the release confirmed, and no check of ours is still queued. Says what settled it — a
    rejected submission (`rejected`: `ShapeRuntime.rejection`; nothing was created), a check the endpoint gave
    up once its pilot was cancelled or died (naming a dead pilot), a check whose user endpoint is gone for good although
    the service lists it as queued (`lost`: (check, user endpoint, when its bad state was logged);
    stopping._settle_by_evidence), a block that came up for a check during the stop and was cancelled — never more than
    happened."""
    if rejected is not None and detail == "released none" and not ran:  # the check the endpoint gave up IS that one
        return _rejected_stop_notice(f" {_lost_checks_words(app, lost)}." if lost else "", cause=rejected.cause,
                                     by_scheduler=rejected.by_scheduler)
    out = f"compute block released over AMQP ({detail})"
    if gave_up:
        what, plural = _check_words(gave_up, queue_word(app))
        it = "them" if plural else "it"
        dead = next((c.dead for c in gave_up if c.dead is not None), None)
        if dead is not None:
            out += (f". Pilot {dead.job} FINISHED (exit status {dead.exit_status}) before it ran {what}, and the "
                    f"endpoint has given {it} up, so it starts no block for {it}")
        else:
            out += f". The endpoint has given up {what}, so it starts no block for {it}"
    if ran:
        out += ". A block that came up during this stop ran hpc-bridge's last check, and was cancelled"
    if lost:
        out += ". " + _lost_checks_words(app, lost)
    return out + "." + _STOP_ONLINE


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
    """What a stop or detach on a facility multi-user endpoint leaves billing, said so the agent can relay it (#178).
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
    if app.worker_user:
        find = f"`{by_user.format(user=app.worker_user)}`"
    else:
        find = (f"`{by_user.format(user='<your account there>')}` (the account the facility maps your identity to, "
                "maybe not your login name)")
    find += f" on the facility ({_PARSL_NAME_NOTE})"
    unknown_end = f"ends it with `{cancel.format(job='<id>')}`; relay both."
    ended = dict(ended or {})
    said: set[str] = set()
    out = [("END ACCEPTED BY ITS STEWARD: hpc-bridge has no cancel channel on a facility endpoint and issued no cancel "
            "of its own; the block's steward accepted end() for its job — the scheduler's accounting is the "
            "confirmation." if ended else
            "NO CANCEL WAS ISSUED: hpc-bridge has no cancel channel on a facility endpoint.")]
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
                out.append(f"A check of ours is still queued there ({where}): the "
                           "facility will start (or keep) a block for it, which bills until its idle window passes — "
                           "session_spend does not count that block; its job id is unknown here. The user finds it "
                           f"with {find} and {unknown_end}")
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
            out.append("A check of ours is also still queued there, so the facility may keep this block or start "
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
        out.append(f"Detached: nothing of ours to tear down (the facility runs the endpoint); {probe}. "
                   "connect_facility re-attaches with zero SSH.")
    if spend:
        out.append(spend)
    if earlier_named:
        out.append("A block left earlier is still in session_spend, counted to the end named when it was left.")
    if op == "stop":
        out.append("The endpoint stays available.")
    return " ".join(out)
