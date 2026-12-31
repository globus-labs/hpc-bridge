"""Phrases several notices share: the idle-release window and its skipped end, clock times, a block's partition and
account, the user's own scheduler commands, what a facility endpoint did not do to a block it let go of, where its
limits are lifted (`personal_route_pointer`), and the bare `hpc-bridge error: …` for a failure no notice explains."""
from __future__ import annotations

import time

from .. import config
from ..context import (
    AppCtx,
    DroppedConfigError,
    LeftBlock,
    _idle_release_s,
    facility_caps,
    facility_meta,
    facility_uep,
)
from ..login import LOGIN_EXPIRED, LoginExpiredError, LoginNeededError, login_expired

# How the busy-session refusal (notices.outcomes._busy_session_outcome) starts: nothing ran, because another command
# holds the session — no answer, so never a verdict (sched_channel._no_answer reads a login-shape outcome by them).
BUSY_INTERNAL_HEAD = "the login channel is busy, not cold"
BUSY_IN_CALL_HEAD = "Nothing was run: session "


def unread_advice() -> str:
    """What to do about a command a swarm's guard could not read. (A new session alone meets the same daemon again.)"""
    first = f"`{config.daemon_command('stop', '--force')}` in a terminal, then " if config.IN_DAEMON else ""
    return ("Send it again, or write it more simply; if this goes on, ask the user to restart hpc-bridge: "
            f"{first}a new session.")


def _idle_window_text(app: AppCtx) -> str:
    """The idle-release window as the agent should relay it: a number only when it is KNOWN. A facility endpoint's
    window is the facility's (its template), and hpc-bridge's own 600 s default is not it (review 2026-09-05 #6a)."""
    idle = _idle_release_s(app)
    if idle is not None:
        return f"~{idle}s"
    return "the facility's own idle window (hpc-bridge has not read one from its template for this config)"

def _uep_exit_s(app: AppCtx) -> int | None:
    """When an idle compute user endpoint of the bound facility endpoint usually exits after its last result, in
    seconds: the fixed idle exit of its published template (`uep_template.uep_exit_of`; Polaris: 10 × 30 s). None:
    nothing fixes it, or it is no facility endpoint."""
    from .. import template_render, uep_template

    if facility_caps(app).owns_template:
        return None
    uep = facility_uep(app)   # (the request MEPFacility._render_ahead makes at connect: kept)
    got = uep_template.uep_exit_of(uep.template_text, {}, runtime=template_render.client_runtime(),
                                   endpoint_version=uep.endpoint_version)
    return got[2] if got else None


def _skipped_end(app: AppCtx) -> str:
    """The clause that follows a text naming a min_blocks-0 block's idle release as its end: S6 saw it skipped after an
    external cancel, the block then held to its user endpoint's exit — at the latest to its walltime
    (`uep_template.skipped_end`)."""
    from .. import uep_template

    return uep_template.skipped_end(_uep_exit_s(app))


def _wall_clock(wall: float) -> str:
    """A wall-clock instant (time.time()) as the user's own clock time and its time zone, `21:35 CDT`, with the date
    when it is not today (`Oct 10 21:24 CDT`). The zone, because the facility's own clock is often in another (ALCF
    Crux's is UTC), and the user may hold the time against what the scheduler prints there."""
    at = time.localtime(wall)
    return time.strftime("%H:%M %Z" if at[:3] == time.localtime()[:3] else "%b %d %H:%M %Z", at).strip()


def _ago(at: float) -> str:
    return f"{max(0, int(time.monotonic() - at))}s ago"


# The user's own commands for a facility's block, by scheduler: end it, check it, list the account's jobs (#178).
_SCHEDULER_CMDS = {
    "slurm": ("scancel {job}", "squeue -j {job}", "squeue -u {user}"),
    "pbs": ("qdel {job}", "qstat {job}", "qstat -u {user}"),
    "lsf": ("bkill {job}", "bjobs {job}", "bjobs -u {user}"),
}
# What a Globus Compute block's scheduler job is called (parsl status_handling `parsl.<executor label>.block-<n>`, plus
# the provider's timestamp): `parsl.GlobusComputeEngine-HighThroughputExecutor.block-0.1760…`, which squeue's default
# NAME column cuts to `parsl.Gl`. It does NOT single out ours: every Globus Compute block of a SHARED mapped account
# (globus-labs maps to glabs-gc) has it, and a facility's own --job-name can override it. Only for a block whose job id
# is unknown — a named job id is always preferred.
_PARSL_NAME_NOTE = ("Globus Compute blocks are named `parsl.GlobusComputeEngine-…` (squeue shows `parsl.Gl`) unless "
                    "the facility renames them, and others on a shared account may show the same prefix: check the "
                    "start time and partition before cancelling")

def _scheduler_cmds(scheduler: str | None) -> tuple[str, str, str]:
    return _SCHEDULER_CMDS.get(str(scheduler or "slurm").lower(), _SCHEDULER_CMDS["slurm"])

def _clock_time(t: float, now: float, *, rel: bool = True) -> str:
    """A time.monotonic() instant (`now` the monotonic clock's present) as the user's own clock time, for a notice the
    agent relays: `21:35 CDT (in ~11 min)` (`_wall_clock`). `rel`: with how far off it is."""
    hhmm = _wall_clock(time.time() + (t - now))
    if not rel:
        return hhmm
    mins = round(abs(t - now) / 60)
    off = "about now" if mins == 0 else (f"in ~{mins} min" if t > now else f"~{mins} min ago")
    return f"{hhmm} ({off})"


def _partition_account(partition: str | None, account: str | None, word: str = "partition") -> str:
    """A block's partition (and account), for a notice — in the facility's word for it (`terms.queue_word`)."""
    where = f"{word} {partition!r}" if partition else f"the default {word}"
    return where + (f", account {account!r}" if account else "")


def _left_block_clause(left: LeftBlock, scheduler: str | None, *, subject: str = "its block") -> str:
    """What a facility endpoint did not do to a block it let go of (a reconnect, a switch): "its block, scheduler job
    N, was not cancelled — no cancel channel on a facility endpoint: it bills until that facility's idle-release
    (`scancel N` on that facility ends it)", the cancel per scheduler. A check still queued is said as one."""
    if left.kind == "check":
        return ("a check of ours was still queued there and was not cancelled — no cancel channel on a facility "
                "endpoint: a block the facility starts for it bills until that facility's idle-release")
    if left.kind == "held":   # #212
        return (f"its block request may have queued a job ({left.held}, and parsl read no job id), which was not "
                "cancelled — no cancel channel on a facility endpoint: the user finds it on that facility and cancels "
                "it there")
    which = f"{subject}, scheduler job {left.job}," if left.job else subject
    end = f" (`{_scheduler_cmds(scheduler)[0].format(job=left.job)}` on that facility ends it)" if left.job else ""
    return (f"{which} was not cancelled — no cancel channel on a facility endpoint: it bills until that facility's "
            f"idle-release{end}")


def personal_route_pointer(app: AppCtx) -> str:
    """The one pointer a facility endpoint's limits carry (Planned/Facility routes, D4): what reaches the same facility
    with everything working. Its personal route where the registry offers one (`AppCtx.personal_route`:
    `connect_facility('<id>', route='personal')`), else the cluster brought as the user's own — under a name of their
    own, since a connect naming the registry's id reaches the registry's entry whatever ssh_host it gives. A switch is a
    new connect, which the user confirms. Consumer-neutral: one wording at every place a facility endpoint refuses or
    limits something (the connect notice, a campaign's terms and abort refusals, submit_job, open_swarm, login_shell, a
    refused shape)."""
    if app.personal_route:
        how = f"connect_facility('{app.personal_route}', route='personal')"
    else:
        how = own_cluster(app.bound_entry.id if app.bound_entry is not None else app.pinned_machine)
    return f"Your own endpoint over SSH lifts these limits: {how} — a switch the user confirms first."


def more_cpus_clause(app: AppCtx, n: int, partition: str | None, *, whole: bool, arg: str, gpus: bool = False) -> str:
    """Why a block's worker gets only `n` CPUs (`usable_cpus` below what the block holds) and how to get more, as a
    clause (no capital, no full stop): the partition's MaxCPUsPerNode; a facility template that sets its own core count
    (no cores_per_node hpc-bridge can send); else a node the registry does not size, where a whole node is sent no core
    count and the template's default applies — ask for `arg` (cores=N, a pool's cores: N), or a partition the
    registry sizes. `whole`: whole_node was asked (the way out drops it). Where the block asks for GPUs (`gpus`) or
    the partition has them, only sized partitions with GPUs are offered, and none is named if there are none (review
    round 2: a GPU partition was offered `shared, debug, wholenode`); CPU work, only sized partitions without GPUs
    (Anvil's `gpu`, sized on 2026-12-09, bills GPUs alone and takes no job that asks for none)."""
    from .. import resources
    from ..terms import queue_word

    parts = facility_meta(app).partitions
    shape = resources.shape_of(parts, partition)
    word = queue_word(app)
    if shape is not None and shape.max_cores_per_node == n:
        return f"{word} '{partition}' lets a job use at most {n} CPUs of a node (MaxCPUsPerNode)"
    takes = facility_uep(app).takes_size_key
    if takes is not None and not takes(resources.CORES):
        return "the facility's template sets that count itself, and hpc-bridge cannot send another"
    gpu_work = gpus or (shape is not None and bool(shape.node_gpus))
    sized = [p.name for p in parts if p.cores and p.name != partition and bool(p.node_gpus) == gpu_work]
    return (f"for more, ask for {arg} (the CPUs the work needs){' without whole_node' if whole else ''}"
            + (f", or a {word} the registry sizes ({', '.join(sized[:6])})" if sized else ""))


def own_cluster(named: str | None) -> str:
    """How to reach a registry facility over SSH where the registry offers no personal route: bring the cluster as your
    own, under a name of your own — a connect naming the registry's id (`named`) reaches the registry's entry, whatever
    ssh_host it gives. Said by `personal_route_pointer` and by a refused `route='personal'` (connect)."""
    return ("bring the cluster as your own with connect_facility('<a name of your own>', ssh_host='<its login host>')"
            + (f", under a name other than '{named}' (that name reaches the registry's facility endpoint)"
               if named else ""))


def _hpc_bridge_error(exc: BaseException) -> str:
    """'hpc-bridge error: <type>: <text>' for a failure no notice explains — but a stored Globus login Globus refuses to
    renew (`login_expired`) gets its remedy instead of the raw token-endpoint tuple."""
    if isinstance(exc, DroppedConfigError | LoginNeededError):  # its text is the whole answer, and what to do instead
        return str(exc)
    if login_expired(exc):
        # the gate before a bootstrap raised it: no SSH was made and nothing was copied or started
        gated = " Nothing was started, and no login was copied to the login node." \
            if isinstance(exc, LoginExpiredError) else ""
        return (f"hpc-bridge error: {type(exc).__name__}: {LOGIN_EXPIRED} — Globus refused to refresh it.{gated} "
                "Nothing is wrong with the facility or its config: the user must log in to Globus again — call "
                "authenticate(force=True) and give the user its link — then retry.")
    return f"hpc-bridge error: {type(exc).__name__}: {exc}"[:500]
