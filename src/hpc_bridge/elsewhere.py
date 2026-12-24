"""What a session still has up or running on its OTHER facilities, for an answer about one of them.

What it is: `held(app)` lists every other facility of the session (`FacilityManager`) that may still bill or still
runs something of ours — a compute block, one another server left, commands, batches, campaigns, swarms — and the words
an answer says it in.

How it works: a stop, a teardown and a connect act on ONE facility (`app.here`), and answer for that one alone. The
rest is read from what this process knows and the ledger, nothing is asked of any facility, and it is named beside the
answer:
`EndpointStatus.elsewhere` on a stop's or a teardown's (`name_on`), a sentence on a connect's (`kept_words`). What a
facility the session is not connected to still bills is the ledger's to know, whichever server started it: Jobs-mode
jobs (`EndpointStatus.jobs_elsewhere`, sched_jobs), and the blocks of a campaign tied to no endpoint, which are put in
the same `elsewhere` (`work_queue.beside_untied`).
"""
from __future__ import annotations

import time

from . import calls, earlier, governance, live_work, sched_channel, warmth
from .context import DEFAULT_SHAPE, AppCtx, facility_key
from .models import Elsewhere, EndpointStatus


def others(app: AppCtx) -> list[AppCtx]:
    """The session seen from each of its other facilities (never the local default nothing chose)."""
    return [view for view in app.views() if view.here is not app.here and not view.here.implicit]


def _may_start_one(app: AppCtx, eid: str | None) -> bool:
    """Whether endpoint `eid` may still hold a task of ours it would start a block for, after a stop that could not say
    `down`: a check or a command not known to have ended, or a batch row the service may have queued."""
    return eid is not None and (warmth._unresolved_count(app, eid, ([], None)) > 0
                                or live_work.unknown_note(app) is not None)


def _bills(app: AppCtx, work: live_work.LiveWork, key: str, stop: str) -> dict[str, str]:
    """Of each campaign of the facility tied to no endpoint, by its id: which of its blocks can still bill, until when,
    and what ends them where `stop` does not say it."""
    bills = {}
    for camp in work.untied_at(key):
        if up := governance.can_bill(work.blocks_of(camp), time.time()):
            ends = f"cancel('{camp['id']}', 'abort')"
            how = f"{ends} ends them"
            if not sched_channel._can_reach(app) or app.teardown_task is not None:   # no login channel there
                how = f"connect_facility to {key} with an endpoint hpc-bridge stands up, then {how}"
            bills[str(camp["id"])] = governance.bills_words(up) + ("" if ends in stop else f"; {how}")
    return bills


def _held(app: AppCtx, work: live_work.LiveWork) -> Elsewhere | None:
    """What the facility `app` is on has up or running, as this process last knew it, and as the ledger has it for what
    another server or conversation left there (`work`); None when nothing."""
    now = time.monotonic()
    key = facility_key(app)
    stop = f"stop_endpoint(facility={key!r})"
    rt, eid = app.shapes.get(DEFAULT_SHAPE), app.state.endpoint_id
    state, job = calls._standing_block(app, DEFAULT_SHAPE), calls._standing_job(rt)
    left = warmth._prune_left(app, now)   # a facility endpoint's blocks a stop or a switch let go of
    kept = app.ssh_left.get(eid) if eid is not None else None   # an SSH endpoint's, by a connect or a stop
    warmth._settle_left_behind(app)
    counted = app.left_behind[-1] if app.left_behind else None  # let go of, and still counted in the session's spend
    if state == "cold" and left:
        state, job = warmth._left_block_state(left, now), warmth._left_job(left, now)
    if state == "cold" and kept is not None:
        state, job = ("warm" if kept.up else "provisioning"), kept.job
    if state == "cold" and counted is not None:
        state, job = "warm", counted.job
        if counted.no_stop:   # its endpoint was torn down, or is the facility's: the user's own cancel
            stop = warmth._cancel_words(counted.job, counted.scheduler)
    if state == "cold" and _may_start_one(app, eid):
        state = "provisioning"
    commands = len(warmth._live_task_handles(app, DEFAULT_SHAPE))
    commands += sum(r.inflight for r in ([rt] if rt is not None else []) + warmth._released_waiting(app))
    batches = live_work.at_work(app)
    campaigns = [str(c["id"]) for c in work.campaigns_on(eid) + work.untied_at(key)]
    if state == "cold" and eid is None and campaigns:   # tied to no endpoint, and no stop there has a channel to them
        stop = f"connect_facility to {key}, then " + ", ".join(f"cancel('{c}', 'abort')" for c in campaigns)
    before = earlier.left_here(app)
    swarms = [str(r["id"]) for r in work.swarms_on(eid)]
    if state == "cold" and not (before or commands or batches or campaigns or swarms):
        return None
    found = Elsewhere(facility=key, endpoint_id=eid, block_state=state, block_job_id=job, earlier_blocks=before,
                      commands=commands, batches=batches, campaigns=campaigns, swarms=swarms, stop=stop)
    found._bills = _bills(app, work, key, stop)
    return found


def held(app: AppCtx) -> list[Elsewhere]:
    """What each other facility of the session has up or running (those with nothing are left out)."""
    away = others(app)
    work = live_work.seen(app) if away else live_work.LiveWork()   # one look at the ledger, for all of them
    return [h for view in away if (h := _held(view, work)) is not None]


def _words(h: Elsewhere) -> str:
    block = {"warm": "a compute block that may still bill", "provisioning": "a compute block coming up",
             "cold": None}[h.block_state]
    if block and h.block_job_id:
        block += f" (job {h.block_job_id})"
    before = [f"a compute block another hpc-bridge server left, which may still bill ({b})" for b in h.earlier_blocks]
    commands = f"{h.commands} command{'s' if h.commands != 1 else ''} running" if h.commands else None
    campaigns = [f"{c} ({h._bills[c]})" if c in h._bills else c for c in h.campaigns]
    return f"{h.facility}: " + ", ".join(filter(None, (block, *before, commands, *h.batches, *campaigns, *h.swarms)))


def name_on(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """A stop's or a teardown's answer with what it did not touch: the session's other facilities (`held`)."""
    if found := held(app):
        st.elsewhere = [*st.elsewhere, *found]
        st.notice = (f"{st.notice or ''} The session's other facilities are as they were, still up there: "
                     f"{'; '.join(_words(h) for h in found)}. {' and '.join(h.stop for h in found)} stops it.").strip()
    return st


def kept_words(app: AppCtx, spent: str = "") -> tuple[str, bool]:
    """What a connect says of the session's other facilities, which it leaves as they are: the session spend so far
    (`spent`, where there is one), that each with an endpoint stays connected (one torn down, never brought up or still
    coming up is not named), and what each has up — and whether any has something up (that answer then never says
    nothing is billed)."""
    parts = [f"The session spend so far is {spent}."] if spent else []
    keys = [facility_key(view) for view in others(app) if view.state.endpoint_id is not None]
    if keys:
        one = len(keys) == 1
        parts.append(f"{', '.join(keys)} {'stays' if one else 'stay'} connected: a tool that names no facility is for "
                     f"{facility_key(app)} now, and facility={keys[-1]!r} names {'the other' if one else 'another'}.")
    if found := held(app):
        parts.append(f"Still up there: {'; '.join(_words(h) for h in found)} — "
                     f"{' and '.join(h.stop for h in found)} stops it.")
    return " ".join(parts), bool(found)
