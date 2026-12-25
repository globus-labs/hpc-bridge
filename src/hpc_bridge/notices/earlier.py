"""What is said about blocks an EARLIER hpc-bridge server process left (hpc_bridge.earlier): at connect and the spend
question, when a new block is confirmed beside one or reuses it, at open_campaign, and when a stop with nothing bound
goes to a recorded endpoint."""
from __future__ import annotations

from ..context import AppCtx, EarlierBlock
from ..resources import ALLOWANCE_WORDS
from ..terms import queue_word
from .phrases import _idle_window_text, _partition_account, _scheduler_cmds, _wall_clock


def _earlier_job_words(jobs: tuple[tuple[str, str, str, str], ...]) -> str:
    """'block job 40 (RUNNING)', 'block jobs 40 (RUNNING) and 42 (PENDING, reason 'Resources')' — each in its
    scheduler's own words."""
    def one(job: str, word: str, reason: str) -> str:
        said = word if len(word) > 1 else _STATE_LETTERS.get(word.upper(), word)
        why = f", reason {reason[:60]!r}" if reason and reason.lower() != "none" else ""
        return f"{job} ({said}{why})"
    shown = [one(j, w, r) for j, _s, r, w in jobs[:4]]
    if len(shown) == 1:
        return f"block job {shown[0]}"
    more = f" and {len(jobs) - 4} more" if len(jobs) > 4 else ""
    return "block jobs " + ", ".join(shown[:-1]) + f" and {shown[-1]}{more}"


ENDING = "COMPLETING"   # the word for a node job the scheduler still lists while it ends


def _who(b: EarlierBlock) -> str:
    return "This hpc-bridge session" if b.ours else "An earlier hpc-bridge session"


_STATE_LETTERS = {"Q": "queued", "W": "waiting for its start time", "R": "running", "H": "held", "S": "suspended"}


def _earlier_fate(app: AppCtx, b: EarlierBlock) -> str:
    """What becomes of an earlier block's job, by its state (hpc_bridge.earlier._state's letters)."""
    states = {s for _j, s, _r, _w in b.jobs}
    if b.jobs and all(w == ENDING for _j, _s, _r, w in b.jobs):
        return "it is ending, and bills until the scheduler lists it no more"
    if "R" in states:
        end = b.walltime_end
        wall = f" by {_wall_clock(end)}" if end is not None else ""
        return (f"still billing: it ends {_idle_window_text(app)} after its last command, and at its walltime{wall} at "
                "the latest")
    if states and states <= {"H", "N"}:
        return ("it never starts on its own (held, or not startable as submitted) and stays queued until it is "
                "cancelled")
    return "once it starts it bills until it idle-releases after its last task"


# What a teardown does to a block an older hpc-bridge had the endpoint start: nothing here cancels it, or reads its end.
TEARDOWN_ENDS_OLDER = ("teardown_endpoint takes the endpoint down (the user's call): a block that it started normally "
                       "ends with it, but nothing here can confirm that")


def _older_block_note(b: EarlierBlock, where: str) -> str:
    """A block that an older hpc-bridge had this endpoint start (no job of hpc-bridge's own: no row): this version
    neither reads nor ends it. The words of `stopping._beside_older`, which a stop says of it."""
    cancel, check, by_user = _scheduler_cmds(b.scheduler)
    if b.job:
        what, check, cancel = f"block job {b.job}", check.format(job=b.job), cancel.format(job=b.job)
    else:
        what = f"block request (asked for at {_wall_clock(b.confirmed_at)}; its job id is not on record)"
        check, cancel = by_user.format(user="$USER"), cancel.format(job="<job>")
    return (f"An older hpc-bridge's {what} is on record for this endpoint, on {where}: it may still run and bill, and "
            f"this version cannot read it or end it. The user checks it with `{check}` and ends it with `{cancel}` in "
            f"their own terminal on the facility; {TEARDOWN_ENDS_OLDER}. A yes to the next block's terms "
            "starts a second block beside it, and both bill.")


def _earlier_note(app: AppCtx, items: list[tuple[EarlierBlock, str | None]], *, unread: str | None = None) -> str:
    """What earlier hpc-bridge server processes left billing on the bound endpoint, as this process read it from the
    scheduler (hpc_bridge.earlier.verify): connect_facility and the spend question say it, so neither says
    "Nothing is started or billed yet" while one runs. Each block as (block, why a yes to the next block's terms would
    NOT reuse it — "terms", "late", "held", "unverified" — or None: it would). Empty: nothing."""
    word = queue_word(app)
    out = []
    for b, why_not in items:
        where = _partition_account(b.partition, b.account, word)
        if b.row is None:
            out.append(_older_block_note(b, where))
            continue
        if not b.verified:
            what = f"block job {b.job}" if b.job else f"block request (asked for at {_wall_clock(b.confirmed_at)})"
            why = f" ({unread})" if unread else ""
            out.append(f"{_who(b)}'s {what} is on record for this endpoint, on {where}; whether it "
                       f"still runs could not be read from the scheduler{why}, so it may still bill. stop_endpoint "
                       "cancels every block of this endpoint and says when none is left.")
        elif not b.jobs:
            out.append(f"{_who(b)} submitted a block's job on this endpoint at "
                       f"{_wall_clock(b.confirmed_at)}, on {where}, and the scheduler does not list it yet, so it may "
                       "still start and bill. stop_endpoint cancels every block of this endpoint and says when none is "
                       "left.")
        else:
            out.append(f"{_who(b)} left {_earlier_job_words(b.jobs)} on this endpoint, on {where} "
                       f"— {_earlier_fate(app, b)}. stop_endpoint cancels it (every block of this endpoint) and says "
                       "when none is left.")
        if why_not is None:
            out.append("It is on the next block's terms: a yes to them reuses it instead of starting a second block.")
        elif why_not == "terms":
            out.append("Its terms differ from the next block's: a yes to those starts a second block beside it, and "
                       "both bill — to end this one first, call stop_endpoint.")
        elif why_not == "late" and b.deadline is not None:
            out.append(f"It has waited too long to run for its whole walltime: it ends at {_wall_clock(b.deadline)} at "
                       "the latest, whenever it starts. So a yes to the next block's terms starts a second block "
                       "beside it, and both bill — to end this one first, call stop_endpoint.")
        else:   # held, or not read from the scheduler: never reused
            out.append("A yes to the next block's terms starts a second block beside it, and both bill — to end this "
                       "one first, call stop_endpoint.")
    return " ".join(out) + " " if out else ""


def _earlier_mep_note(b: EarlierBlock, scheduler: str | None) -> str:
    """An earlier server's block on a facility multi-user endpoint, from its record alone: hpc-bridge has no scheduler
    channel there, so it is named unverified — and as possibly ended (review round 2: its record is closed only by the
    clock, so it is named until its block cannot still run) —, with the user's own commands."""
    cancel, check, _by_user = _scheduler_cmds(scheduler)
    end = b.walltime_end
    until = (f", at the latest until its walltime ends at {_wall_clock(end)} and the {ALLOWANCE_WORDS}"
             if end is not None else " (its walltime's end is unknown here)")
    where = f", partition {b.partition!r}" if b.partition else ""
    if b.held:   # #212: its check failed on a submit that may have queued its job
        return (f"An earlier hpc-bridge session's block request on this facility endpoint (asked for at "
                f"{_wall_clock(b.confirmed_at)}{where}) may have queued a job: {b.held}, and parsl read no job id, so "
                "a job of it may be queued and billing. hpc-bridge cannot read this facility's scheduler, so this is "
                "not verified; the user looks for it on the facility and cancels it there — stop_endpoint here cannot "
                "cancel it. A yes to the same terms sends a check that submits another job beside it. ")
    if not b.job:
        return (f"An earlier hpc-bridge session asked this facility endpoint for a block at "
                f"{_wall_clock(b.confirmed_at)}{where} and never saw it come up: it may have ended, or never started, "
                "or the facility may still start one for its check, which then bills until the facility's "
                "idle-release. hpc-bridge cannot read this facility's scheduler, so this is not verified; "
                "stop_endpoint here cannot cancel it. ")
    return (f"An earlier hpc-bridge session's block on this facility endpoint is on record: scheduler job {b.job} (up "
            f"at {_wall_clock(b.up_at or b.confirmed_at)}{where}). hpc-bridge cannot read this facility's scheduler, "
            f"so it is not verified: it may have ended already, or may bill until the facility's idle-release{until}. "
            f"The user checks with `{check.format(job=b.job)}` and ends it with `{cancel.format(job=b.job)}` on the "
            "facility; stop_endpoint here cannot cancel it. ")


_EARLIER_UNREAD = ("Nothing was started: what earlier hpc-bridge sessions left billing on this endpoint could not be "
                   "read before its block. Call ensure_endpoint_up again; it reads that first.")
_EARLIER_ASK = ("This yes came before that was said, so nothing was started: ask the user again — with their yes, the "
                "same call starts a second block beside it; stop_endpoint first ends the earlier one. ")


def _earlier_reused_note(b: EarlierBlock) -> str:
    """The answer that confirmed a block by reusing an earlier server's (hpc_bridge.earlier.adopt)."""
    job = b.jobs[0][0] if b.jobs else b.job
    since = f" (up since {_wall_clock(b.up_at)})" if b.up_at is not None and job == b.job else ""
    whose = "this session left" if b.ours else "an earlier hpc-bridge session left running"
    return (f"Reused block job {job}, which {whose} on these terms{since}: no "
            "second block was started; it is this session's block now. ")


def _earlier_beside_note(blocks: list[EarlierBlock], *, pool: bool = False) -> str:
    """Earlier servers' blocks still billing on the endpoint, beside the NEW block a confirming answer started — or,
    `pool`, beside the blocks a campaign's pool starts."""
    # (no row: a facility endpoint's, or one an older version had this one start)
    theirs = [b for b in blocks if b.row is None]
    if theirs and len(theirs) < len(blocks):
        return (_earlier_beside_note([b for b in blocks if b.row is not None], pool=pool)
                + _earlier_beside_note(theirs, pool=pool))
    jobs = [j for b in blocks for j in b.job_ids]
    which = f"block job {jobs[0]} still bills" if len(jobs) == 1 else f"block jobs {', '.join(jobs)} still bill"
    whose, it = _who(next((b for b in blocks if not b.ours), blocks[0])), "it" if len(jobs) == 1 else "them"
    if theirs:
        started = "the blocks this campaign's pool starts" if pool else "this one"
        return (f"{whose}'s {which} on this endpoint, beside {started}: the endpoint started {it}, so "
                f"stop_endpoint cannot end {it} — the user cancels {it} on the facility. ")
    if pool:   # a stop that keeps the campaign (campaigns="keep") spares its pool, never the earlier block
        return (f"{whose}'s {which} on this endpoint, beside the blocks this campaign's pool "
                f"starts: stop_endpoint cancels {it}, and the pool's blocks too unless "
                "it keeps the campaign (campaigns=\"keep\"); say it to the user with these terms. ")
    return (f"{whose}'s {which} beside this one: stop_endpoint cancels every block of this "
            "endpoint, both included. ")


def _earlier_released_note(jobs: list[str]) -> str:
    return (f" Job {jobs[0]} was the block an earlier hpc-bridge session had left running." if len(jobs) == 1 else
            f" Jobs {', '.join(jobs)} were blocks an earlier hpc-bridge session had left running.")


def _earlier_jobs(blocks: list[EarlierBlock]) -> str:
    jobs = [b.job for b in blocks if b.job]
    return f"block job{'s' if len(jobs) > 1 else ''} {', '.join(jobs)}" if jobs else "a block request"


def _earlier_what(blocks: list[EarlierBlock]) -> str:
    return _earlier_jobs(blocks) + (", which an earlier hpc-bridge session started" if any(b.job for b in blocks) else
                                    " an earlier hpc-bridge session made")


def _earlier_cold_lead(blocks: list[EarlierBlock], facility: str | None, eid: str, *, reached: bool | None) -> str:
    """A stop with no endpoint bound went to a recorded one: what it found on record, and what happened — it reached
    that endpoint (`reached`), it tried and could not (False: the answer after it says why), or (None) a facility
    endpoint, where nothing can be cancelled — then that stop's own answer."""
    where = f"{facility!r} (endpoint {eid})" if facility else f"endpoint {eid}"
    if reached is None:
        how = "this is a facility endpoint, where hpc-bridge has no cancel channel: "
    elif reached:
        how = "this stop reached that endpoint over its login endpoint (AMQP, no SSH): "
    else:
        how = "this stop tried to reach that endpoint over its login endpoint (AMQP, no SSH): "
    return (f"No endpoint was bound in this session; hpc-bridge's record names {_earlier_what(blocks)} on {where}, so "
            + how)


def _earlier_cold_leads(where: list[tuple[list[EarlierBlock], str | None, str]]) -> str:
    """`_earlier_cold_lead` for a question of the stop's own (its swarms) asked before it goes to the recorded
    endpoints (blocks, facility, endpoint): one endpoint's words as they are, several named in one lead."""
    if len(where) == 1:
        blocks, facility, eid = where[0]
        return _earlier_cold_lead(blocks, facility, eid, reached=None if any(b.mep for b in blocks) else True)
    named = "; ".join(f"{_earlier_what(blocks)} on " + (f"{facility!r} (endpoint {eid})" if facility else
                                                         f"endpoint {eid}") for blocks, facility, eid in where)
    return f"No endpoint was bound in this session; hpc-bridge's record names {named}, so this stop goes to each: "


def _earlier_connect(facility: str | None) -> str:
    return f"connect_facility({facility!r})" if facility else "connect_facility to its facility"


def _earlier_no_stop(blocks: list[EarlierBlock], first: str) -> str:
    """What ends those of `blocks` that no stop of this version can, now or later: the endpoint started them, so their
    record names no job of hpc-bridge's own (`row`). `first`: what comes before the teardown that an older
    version's normally ends with. Empty: a stop ends them all."""
    out = ""
    for mep in (False, True):
        if not (those := [b for b in blocks if b.row is None and b.mep is mep]):
            continue
        what, it = _earlier_jobs(those), "it" if len(those) == 1 else "them"
        out += (f" The facility endpoint started {what}, and hpc-bridge has no cancel channel there: no stop can end "
                f"{it}. The facility's idle-release does, or the user's own cancel." if mep else
                f" An older hpc-bridge had the endpoint start {what}, and no stop of this version can end {it}: "
                f"the user's own cancel does. Or {first}, then {TEARDOWN_ENDS_OLDER}.")
    return out


def _earlier_teardown_unbound(blocks: list[EarlierBlock]) -> str:
    """A teardown with nothing bound reaches no endpoint: the blocks of servers that are gone, by hpc-bridge's record,
    which may still bill, and the stop that reaches them (review round 1: it had answered `down`). What a running
    server holds, no stop of this session's releases: `_earlier_live_stop` says whose it is."""
    by: dict[str, list[EarlierBlock]] = {}
    for b in blocks:
        by.setdefault(b.endpoint_id, []).append(b)
    named = "; ".join(f"{_earlier_what(bs)} on " + (f"{bs[0].facility!r} (endpoint {eid})" if bs[0].facility else
                                                     f"endpoint {eid}") for eid, bs in by.items())
    out = (f"hpc-bridge's record names {named}: it may still bill, and a teardown with nothing bound reaches no "
           "endpoint, so spend is NOT confirmed stopped.")
    if any(b.row is not None for b in blocks):
        out += (" stop_endpoint() reaches each recorded endpoint over its login endpoint (no SSH) and releases what of "
                "ours is there.")
    return out + _earlier_no_stop(blocks, _earlier_connect(blocks[0].facility if len(by) == 1 else None))


def _earlier_user_cancel(blocks: list[EarlierBlock], scheduler: str | None, host: str | None) -> str:
    cancel, check, _u = _scheduler_cmds(scheduler)
    jobs = [b.job for b in blocks if b.job]
    if not jobs:
        return ""
    on = f"on {host}" if host else "on the login node"
    return (f" The record names job {', '.join(jobs)}: the user checks with `{check.format(job=jobs[0])}` and ends it "
            f"with `{cancel.format(job=' '.join(jobs))}` {on}.")


def _earlier_unreachable(blocks: list[EarlierBlock], facility: str | None, eid: str, host: str | None,
                         why: str) -> str:
    """A recorded block a stop with nothing bound could not reach: named as recorded, not reachable from here, why,
    how to reach it, and the user's own cancel. It stays on record until its walltime (and queue allowance) has passed
    (`earlier._latest_end`): bounded, and never dropped unseen."""
    sched = next((b.scheduler for b in blocks if b.scheduler), None)
    where = f"{facility!r} (endpoint {eid})" if facility else f"endpoint {eid}"
    again = _earlier_connect(facility) + (" (it asks for the login)" if "Globus login" in why else "")
    ours = [b for b in blocks if b.row is not None]
    what = "it" if len(ours) == len(blocks) else _earlier_jobs(ours)
    return (f"Spend is NOT confirmed stopped: hpc-bridge's record names {_earlier_what(blocks)} on {where} — recorded, "
            f"not reachable from here: {why}." + (f" {again}, then stop_endpoint, releases {what}." if ours else "")
            + _earlier_no_stop(blocks, again) + _earlier_user_cancel(blocks, sched, host))


def _earlier_live_stop(blocks: list[EarlierBlock], *, here: bool = True, op: str = "stop") -> str:
    """A recorded block a cold stop (or teardown: `op`) leaves alone: another server of this machine that still runs
    holds it (`here`), or a server of another machine (or another pid namespace sharing the state directory) whose
    state cannot be read here — and whose block the scheduler still lists, or could not be read."""
    what = f"{_earlier_jobs(blocks)} on endpoint {blocks[0].endpoint_id}"
    releases = "" if any(b.mep for b in blocks) else " — that session's stop_endpoint releases it"
    if here:
        whose = (f"belongs to another hpc-bridge session that is still running ({blocks[0].owner}); this {op} leaves "
                 f"another session's work alone{releases}")
        if all(b.row is not None for b in blocks):
            whose += " (or end that session, then call stop_endpoint here)"
    else:
        whose = (f"was started by an hpc-bridge server on another machine ({blocks[0].owner_host or 'unknown'}), or in "
                 "another process namespace sharing this state directory: whether it still runs cannot be told from "
                 f"here, so this {op} leaves it alone{releases}")
    return (f"Spend is NOT confirmed stopped: {what} {whose}."
            + _earlier_no_stop(blocks, f"once that session has ended, {_earlier_connect(blocks[0].facility)}"))


def _earlier_unread_stop(problem: str) -> str:
    return (f"No endpoint was bound in this session, and hpc-bridge's record of the billed blocks earlier sessions "
            f"started could not be read ({problem}): one may still bill. Spend is NOT confirmed stopped — "
            "connect_facility to the facility, then stop_endpoint, releases its blocks.")


def _earlier_unrecorded(why: str) -> str:
    """The answer that confirmed a block whose request could not be recorded for later sessions (hpc_bridge.earlier:
    `rt.unrecorded`): a later session cannot name, reuse or release it."""
    return (f"This block could not be recorded for later sessions: {why.rstrip('.')}. A later hpc-bridge session will "
            "not know it bills, so stop it (stop_endpoint) before you leave. ")


def _earlier_record_off(why: str) -> str:
    """connect_facility, where no record of billed blocks can be kept (the state dir on a network filesystem): what an
    earlier session left is not known here, and what this one starts will not be known to the next."""
    return (f"hpc-bridge cannot record billed blocks for later sessions here: {why.rstrip('.')}. So a block an earlier "
            "session left on this endpoint is not known to this one, and a block this session starts will not be known "
            "to the next: stop it (stop_endpoint) before you leave. ")


def _earlier_record_unread(why: str | None) -> str:
    """The record of billed blocks could not be read (hpc_bridge.earlier: a `record_unread` view) — never "nothing is
    billed" in its place."""
    why = why or "the record of billed blocks could not be read"
    return (f"{why[:1].upper()}{why[1:]}: a block an earlier hpc-bridge session started may still bill on this "
            "endpoint, and nothing new is started here until the record reads again. ")
