"""The stewards' rotation live check, one rotation (vault `Planned/Stewards - live sweep 2026-12.md`; the user's OK of
2026-12-16: the one-rotation version, at most 25 SU).

    python -m live.rotation [--root DIR] (--dry-run | --yes)

One 1-core job on Anvil personal's `shared` partition, its steward placed, held about 20 h while hpc-bridge rotates
the stewards' credential on the facility home ([[Stewards]] §15: rewritten once the one written last has under
`stewards.ROTATE_LEFT_S`, 28 h, left — about 20 h after a fresh 48 h token's write). What it proves: the credential is
rewritten once, and the steward keeps answering first-hand afterwards, as ONE agent throughout.

Through hpc-bridge's own functions, with stewards on (HPC_BRIDGE_STEWARDS=1, set before hpc-bridge is imported, read
once at its server's start), in a session and an endpoint of its own (`<root>/state/rotation-anvil`,
`hpc-bridge-live-anvil-rotation`: never a sweep's, so a sweep may run beside it):

1. The login node up; the node program's install waited for.
2. The job's terms (submit_job, no spend confirmation): `shared`, 1 core, WALLTIME, `PAYLOAD` — its worst case must be
   at most CAP_SU (the hard cap), and it is booked in the month's ledger (`<root>/spend.json`) at it before the one
   yes (`runs.Billed.submit_job_yes`, behind the job's own budget check). Its steward must be placed (a mailbox), else
   the job is cancelled at once.
3. Every STATUS_EVERY_S, `status(job)`: it keeps the login shape up — the rotation writes only while the login shape
   is up (`stewards._login_up`) — and gives the steward's first-hand words. `credential.exp` on the facility home is
   read every EXP_EVERY_S (hourly), and every EXP_DUE_EVERY_S once the rewrite is due (EXP_DUE_S): it moving on by at
   least MOVED_S is the rewrite. The steward table's agents are counted each time.
4. Done once the rewrite AND a first-hand answer after it have both been seen; else at CANCEL_AT_S after the job
   started running (or QUEUE_WAIT_S still queued): the job is cancelled through hpc-bridge by its own id, and the
   scheduler's record read by that id (sacct: its state and end, its bill) — the bill settled in the ledger.
5. The endpoint torn down. A Ctrl-C (or `kill <pid>`) cancels the job by its id first, shielded.

The Mac is kept awake (`caffeinate -i -w <pid>`) while it runs; every line goes to
`<root>/stewards/rotation-<UTC>.log` (0600, scrubbed) and the result to `rotation-<UTC>.json` beside it. Exit: 0 the
check passed; 1 it failed; 2 refused (nothing submitted); 130 interrupted.
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import os
import re
import signal
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from live import connects, manifest, run, runs, scrub, signin, steward_checks
from live.connects import NoAnswer, Target, _within

FACILITY, ROUTE = "anvil", "personal"
PARTITION = "shared"
CORES = 1
WALLTIME = "23:00:00"            # past the cancel (22.5 h); its worst case, 23.05 SU (+ 3 min), under the hard cap
PAYLOAD = "sleep 86400"          # outlasts the walltime: the cancel, or the walltime, ends it
CAP_SU = 25.0                    # the hard cap (the user, 2026-12-16)
CANCEL_AT_S = 22.5 * 3600        # from when the job is first listed running
QUEUE_WAIT_S = 90 * 60.0         # still queued past it: cancelled (pending is free)
STATUS_EVERY_S = 600.0           # status(job): the login shape kept up, the steward's first-hand words
EXP_EVERY_S = 3600.0             # credential.exp read hourly ...
EXP_DUE_S = 19.5 * 3600          # ... and from when the rewrite is due (ROTATE_EVERY_S 20 h after the first write)
EXP_DUE_EVERY_S = 600.0          # ... every status tick, so the check ends soon after it
MOVED_S = 3600.0                 # credential.exp moved on by at least this: the credential was rewritten
END_WAIT_S = 600.0               # the job leaving the queue after its cancel
END_POLL_S = 30.0
INSTALL_WAIT_S = 600.0
CALL_S = 300.0
ENDPOINT = "hpc-bridge-live-anvil-rotation"   # the check's own endpoint: never a sweep's, never yours
STATE = "rotation-anvil"
LOCK = "rotation.lock"
FIRST_HAND = "Its steward answered just now: running"
EXP_CMD = 'cat "$HOME/.hpc-bridge/counterpart/credential.exp" 2>/dev/null; echo; echo "HPCB_EXP_RC=$?"'
_ENDED = ("done", "failed", "cancelled")
EXIT_OK, EXIT_FAILED, EXIT_REFUSED, EXIT_INTERRUPTED = 0, 1, 2, 130


def _billed_h() -> float:
    """The job's hours as its worst case counts them: WALLTIME and the 3 min a facility may bill past it
    (hpc_bridge.resources.billed_hours)."""
    from hpc_bridge import resources

    return resources.billed_hours(runs._secs(WALLTIME) or 0)



def parse_exp(stdout: str) -> float | None:
    """credential.exp's epoch seconds, from EXP_CMD's output; None when there is none or it is not a number."""
    for line in (stdout or "").splitlines():
        line = line.strip()
        if re.fullmatch(r"\d{9,11}(\.\d+)?", line):
            return float(line)
    return None


def target(entries: dict[str, Any], ssh_host: str | None) -> Target:
    """Anvil's personal route as the check connects it: its own endpoint name and title (ENDPOINT), the local file's
    SSH host."""
    base = entries[FACILITY].route(ROUTE)
    entry = connects.route_entry(base, endpoint_name=ENDPOINT, host=ssh_host)
    return Target(FACILITY, ROUTE, "personal", connect_as=entry.id, entry=entry, host=entry.ssh_host,
                  endpoint_name=ENDPOINT, scheduler=base.compute.scheduler)


def job_kwargs(account: str) -> dict[str, Any]:
    return {"command": PAYLOAD, "account": account, "partition": PARTITION, "cores": CORES, "walltime": WALLTIME,
            "envelope": {"max_jobs": 1, "deadline_hours": 24, "accounts": [account], "partitions": [PARTITION]}}


def terms_differ(terms: Any, account: str) -> list[str]:
    """What of hpc-bridge's job terms is not the job approved: the account, `shared`, one node and task, no GPU, the
    walltime."""
    diff = []
    if terms.account != account:
        diff.append("account")
    if terms.partition != PARTITION:
        diff.append("partition")
    if (terms.nodes or 1) != 1 or (terms.tasks or 1) != 1:
        diff.append("one node, one task")
    if terms.gpus_per_node:
        diff.append("a GPU")
    if runs._secs(terms.walltime) != runs._secs(WALLTIME):
        diff.append("walltime")
    return diff


@dataclass
class Rotation:
    """What the check saw (local): the job, its steward's placement, each status answer's first-hand word, each
    credential.exp read, the agents, the rewrite, the end and the bill — and its verdict."""
    job_id: str | None = None
    native: str | None = None
    placed: bool | None = None
    why_none: str | None = None
    running_at: float | None = None
    exp_first: float | None = None
    exp_last: float | None = None
    rewrite_at: float | None = None
    first_hand_before: float | None = None
    first_hand_after: float | None = None
    agents: int = 0
    statuses: list[dict[str, Any]] = field(default_factory=list)
    exp_reads: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    stopped: str | None = None     # why the loop ended
    end: dict[str, Any] | None = None
    bill: dict[str, Any] | None = None
    closed: bool | None = None
    torn_down: bool | None = None
    interrupted: bool = False
    refused: str | None = None
    worst: float | None = None
    entry: str = ""                # its booking in the month's ledger
    ended_itself: bool = False
    ours_first: tuple[float, float | None] | None = None   # this process's write at the placement (when, expiry)
    other_writes: list[float] = field(default_factory=list)  # credential.exp values another writer left

    def verdict(self) -> tuple[str, list[str]]:
        """pass or fail, and what failed."""
        if self.refused:
            return "refused", [self.refused]
        why = []
        if not self.placed:
            why.append(f"no steward placed ({self.why_none or 'no record'})")
        if self.first_hand_before is None:
            why.append("no first-hand answer before the rewrite")
        if self.rewrite_at is None:
            why.append("credential.exp never moved on: no rewrite seen")
        if self.first_hand_after is None:
            why.append("no first-hand answer after the rewrite")
        if self.agents != 1:
            why.append(f"{self.agents} agents in the steward table (one throughout expected)")
        state = (self.end or {}).get("state")
        if state not in ("CANCELLED", "TIMEOUT", "COMPLETED"):
            why.append(f"the scheduler's record: {state or 'not read'}")
        spent = (self.bill or {}).get("scheduler")
        if spent is not None and spent > CAP_SU + 1e-6:
            why.append(f"billed {spent:.4g} SU, over the {CAP_SU:g} SU cap")
        if self.interrupted:
            why.append("interrupted")
        return ("fail" if why else "pass"), why


async def run_check(api: Any, t: Target, account: str, ledger: runs.Ledger, *, sweep: str,
                    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
                    clock: Callable[[], float] | None = None, out: Callable[[str], None] = print) -> Rotation:
    """The check (the module doc), to its end whatever happens: the job cancelled by its id if it may still be
    listed, the endpoint torn down. `clock` is the wall clock (time.time): a Mac's monotonic clock stops while it
    sleeps, and the job's hours do not."""
    clock = clock or time.time
    app = api.new_app()
    r = Rotation()
    try:
        try:
            await _check(api, app, t, account, ledger, r, sweep, sleep, clock, out)
        except (asyncio.CancelledError, KeyboardInterrupt) as exc:
            r.interrupted = True
            task = asyncio.current_task()
            if isinstance(exc, asyncio.CancelledError) and task is not None:
                task.uncancel()
            out("Interrupted: the job is cancelled by its id first, then the endpoint torn down.")
        except NoAnswer:
            r.errors.append("a call into hpc-bridge gave no answer in time")
        except Exception as exc:  # noqa: BLE001 - kept: the job is cancelled below if it may still be listed
            r.errors.append(f"{type(exc).__name__}: {connects._short(exc, 300)}")
        if r.job_id and r.end is None:
            if not r.ended_itself:
                await _cancel(api, app, r, out)
            await _confirm(api, app, t, r, sleep, clock, out)
        if r.entry:
            try:
                ledger.settle(r.entry, (r.bill or {}).get("scheduler"))
            except (OSError, runs.LedgerError) as exc:
                r.errors.append(f"the ledger could not be saved ({type(exc).__name__})")
    finally:
        runs.revoke(app)
        td, why, held = await connects.shielded(lambda: connects._teardown(api, app, sleep),
                                                f"the teardown of {t.facility} ({t.route})", out)
        r.interrupted = r.interrupted or held
        r.torn_down = getattr(td, "status", None) == "down"
        if not r.torn_down:
            out("WARNING: " + connects._left_running(t, why or f"it answered {getattr(td, 'status', None)}"))
    return r


async def _check(api: Any, app: Any, t: Target, account: str, ledger: runs.Ledger, r: Rotation, sweep: str,
                 sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float],
                 out: Callable[[str], None]) -> None:
    raw: dict[str, Any] = {}
    res = await connects.bring_up(api, app, t, raw, sleep=sleep, clock=clock,
                                  deadline=time.monotonic() + connects.CONNECT_WAIT_S, fresh=False)
    if connects._classify(res) is not None:
        r.refused = f"the login node is not up ({res.phase}): {connects._short(res.notice, 300)}"
        return
    t0 = clock()
    why = "installing"
    while why == "installing" and clock() - t0 <= INSTALL_WAIT_S:
        why = await _within(api.install(app, time.monotonic() + 30), time.monotonic() + CALL_S)
        if why == "installing":
            await sleep(10)
    if why is not None:
        r.refused = f"the node program's install on the facility home: {why}"
        return
    out(f"the node program is in place ({clock() - t0:.0f} s)")
    kw = job_kwargs(account)
    st = await _within(api.job_terms(app, **kw), time.monotonic() + CALL_S)
    terms = getattr(st, "terms", None)
    if getattr(st, "job", None) is not None and getattr(st.job, "job_id", None):   # never expected: cancelled below
        r.job_id, r.native = st.job.job_id, getattr(st.job, "native_id", None)
    if st.phase != "needs_confirmation" or terms is None:
        r.refused = f"submit_job answered {st.phase} before any yes"
        return
    if diff := terms_differ(terms, account):
        r.refused = f"hpc-bridge's terms are not the job approved: {', '.join(diff)}"
        return
    price = steward_checks.job_price(terms, "SU", getattr(app, "facility", None))
    if price is None or price.worst > CAP_SU + 1e-9:
        r.refused = (f"its worst case {price.worst if price else 'not known'} SU is over the {CAP_SU:g} SU cap"
                     if price else "its worst case is not known in SU")
        return
    r.worst = price.worst
    # booked in the month at its worst before the yes (its own approval, not the runner's 20 a month: the user's
    # yes of 2026-12-16 names this job and its cap)
    r.entry = ledger.reserve(facility=FACILITY, route=f"{ROUTE}-rotation", sweep=sweep,
                                          month=dt.datetime.now(dt.UTC).strftime("%Y-%m"), unit="SU",
                                          worst=price.worst)
    runs.approve_job(app, runs.Approval(FACILITY, f"{ROUTE}-rotation", "SU", price.worst, CAP_SU))
    try:
        st = await _within(api.submit_job_yes(app, **kw), time.monotonic() + CALL_S)
    finally:
        runs.revoke_job(app)
    if getattr(st, "job", None) is not None and getattr(st.job, "job_id", None):
        r.job_id, r.native = st.job.job_id, getattr(st.job, "native_id", None)
        cancel = runs.cancel_command(t.scheduler, r.native)
        out(f"the job is {r.native} ({r.job_id})" + (f"; to end it by hand: `{cancel}`" if cancel else ""))
    if st.phase not in ("queued", "running") or not r.job_id:
        r.errors.append(f"submit_job answered {st.phase}: {connects._short(getattr(st, 'notice', ''), 300)}")
        return
    box = api.box(app, "job", r.job_id) or {}
    r.placed, r.why_none = bool(box.get("mailbox")), box.get("why_none")
    if not r.placed:
        r.stopped = f"no steward placed ({r.why_none or 'no record'}): cancelled at once"
        out(r.stopped)
        return
    await _watch(api, app, r, sleep, clock, out)


async def _watch(api: Any, app: Any, r: Rotation, sleep: Callable[[float], Awaitable[Any]],
                 clock: Callable[[], float], out: Callable[[str], None]) -> None:
    """The loop: status every STATUS_EVERY_S, credential.exp on its schedule, the agents counted; done once the
    rewrite and a first-hand answer after it are both seen, or at the cancel time."""
    assert r.job_id is not None
    submitted = clock()
    next_exp = clock()
    while True:
        now = clock()
        try:
            st = await _within(api.job_status(app, r.job_id), time.monotonic() + CALL_S)
            info = getattr(st, "job", None)
            state = (str(getattr(info, "state", "") or "").split() or [""])[0]
            first = FIRST_HAND in " ".join(str(getattr(st, "notice", "") or "").split())
            r.statuses.append({"t": now, "phase": st.phase, "state": state or None, "first_hand": first})
            if state == "RUNNING" and r.running_at is None:
                r.running_at = now
                out(f"the job is running ({(now - submitted) / 60:.0f} min after the yes)")
            if first:
                if r.rewrite_at is None:
                    r.first_hand_before = r.first_hand_before or now
                elif now > r.rewrite_at and r.first_hand_after is None:
                    r.first_hand_after = now
                    out("its steward answered first-hand after the rewrite")
            if st.phase in _ENDED:
                r.stopped, r.ended_itself = f"the job ended on its own ({st.phase})", True
                return
            if st.phase not in ("queued", "running"):
                r.errors.append(f"status answered {st.phase}")
        except NoAnswer:
            r.errors.append(f"status gave no answer in time at +{(now - submitted) / 3600:.2f} h")
        except Exception as exc:  # noqa: BLE001 - kept; it looks again at the next tick
            r.errors.append(f"status: {type(exc).__name__}: {connects._short(exc, 200)}")
        try:
            r.agents = max(r.agents, len({row.get("agent") for row in api.rows(app, "job", r.job_id)
                                          if row.get("started_at") is not None}))
        except Exception as exc:  # noqa: BLE001 - kept; counted again at the next tick
            r.errors.append(f"the steward table: {type(exc).__name__}")
        if now >= next_exp and r.running_at is not None:
            await _read_exp(api, app, r, now, sleep, clock, out)
            due = now - r.running_at >= EXP_DUE_S
            next_exp = now + (EXP_DUE_EVERY_S if due else EXP_EVERY_S)
        if r.rewrite_at is not None and r.first_hand_after is not None:
            r.stopped = "the rewrite and a first-hand answer after it were both seen"
            return
        if r.running_at is None and now - submitted >= QUEUE_WAIT_S:
            r.stopped = f"still queued after {QUEUE_WAIT_S / 60:.0f} min"
            return
        if r.running_at is not None and now - r.running_at >= CANCEL_AT_S:
            r.stopped = f"{CANCEL_AT_S / 3600:g} h running without both seen"
            return
        await sleep(STATUS_EVERY_S)


async def _read_exp(api: Any, app: Any, r: Rotation, now: float, sleep: Callable[[float], Awaitable[Any]],
                    clock: Callable[[], float], out: Callable[[str], None]) -> None:
    """credential.exp on the facility home, over the login shape (free): its first value is the placement's write;
    one that has moved on by MOVED_S is the rewrite."""
    try:
        sh = await connects._login(api, app, EXP_CMD, sleep, clock)
    except Exception as exc:  # noqa: BLE001 - kept; read again on schedule
        r.errors.append(f"credential.exp: {type(exc).__name__}")
        return
    exp = parse_exp(sh.stdout or "") if sh.phase == "complete" else None
    ours = api.written(app)
    r.exp_reads.append({"t": now, "exp": exp, "ours": list(ours) if ours else None})
    if exp is None:
        return
    if r.exp_first is None:
        r.exp_first, r.ours_first = exp, ours
        out(f"credential.exp: {_iso(exp)} (the placement's write)")
    elif exp - r.exp_first >= MOVED_S and r.rewrite_at is None:
        # the facility home's credential is one file: a sweep's placement or another process's swarm writes it too.
        # The rewrite counts only where it is THIS process's later write (its rotation), as the file now holds it
        mine = (ours is not None and r.ours_first is not None and ours[0] > r.ours_first[0]
                and ours[1] is not None and abs(float(ours[1]) - exp) <= 5.0)
        if mine:
            r.rewrite_at = now
            out(f"credential.exp moved on: {_iso(r.exp_first)} → {_iso(exp)} (+{(exp - r.exp_first) / 3600:.1f} h), "
                "this check's own rotation: the credential was rewritten")
        elif exp not in r.other_writes:
            r.other_writes.append(exp)
            out(f"credential.exp moved to {_iso(exp)}, but not by this check's rotation (another writer on the "
                "facility home): not counted")
    r.exp_last = exp


def _iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t, dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


async def _cancel(api: Any, app: Any, r: Rotation, out: Callable[[str], None]) -> None:
    """The job cancelled through hpc-bridge by its own id, shielded (a Ctrl-C waits for it)."""
    assert r.job_id is not None
    job_id = r.job_id
    st, why, held = await connects.shielded(lambda: _within(api.cancel_job(app, job_id), time.monotonic() + CALL_S),
                                            "the job's cancel", out)
    r.interrupted = r.interrupted or held
    out(f"cancel('{r.job_id}', 'abort'): {getattr(st, 'status', why or st)}")


async def _confirm(api: Any, app: Any, t: Target, r: Rotation, sleep: Callable[[float], Awaitable[Any]],
                   clock: Callable[[], float], out: Callable[[str], None]) -> None:
    """The scheduler's own record of the job by its id once it has left the queue (sacct: its state and end), then
    its bill (its billing × elapsed, Anvil's one billing unit an SU), and the steward table and mailbox after."""
    if not (r.native and runs.JOB_ID.fullmatch(r.native)):
        return
    t0 = clock()
    try:
        while True:
            sh = await connects._login(api, app, steward_checks.end_cmd(t.scheduler, r.native), sleep, clock)
            got = steward_checks.parse_end(t.scheduler, r.native, sh.stdout or "") if sh.phase == "complete" else {}
            if (got.get("read") and got.get("left")) or clock() - t0 >= END_WAIT_S:
                r.end = got
                break
            await sleep(END_POLL_S)
        price = runs.Price("SU", r.worst or CAP_SU, _billed_h(), 1)
        blk = runs.Block(t.facility, t.route, t.scheduler, r.native, price)
        acct, why = await runs.read_accounting(api, app, blk, {}, sleep, clock, wait_s=END_WAIT_S)
        r.bill = {"scheduler": runs.charge(acct, "SU") if acct is not None else None, "why": why or None,
                  "worst": r.worst}
        if r.job_id:
            st = await _within(api.job_status(app, r.job_id), time.monotonic() + CALL_S)   # its close_ended runs
            r.statuses.append({"t": clock(), "phase": st.phase, "first_hand": False, "after_end": True})
            r.agents = max(r.agents, len({row.get("agent") for row in api.rows(app, "job", r.job_id)
                                          if row.get("started_at") is not None}))
            r.closed = (api.box(app, "job", r.job_id) or {}).get("closed_at") is not None
    except (asyncio.CancelledError, KeyboardInterrupt):
        r.interrupted = True
    except Exception as exc:  # noqa: BLE001 - kept: the record not read
        r.errors.append(f"the scheduler's record: {type(exc).__name__}: {connects._short(exc, 200)}")
    out(f"the scheduler: {(r.end or {}).get('state') or 'not read'}; billed "
        f"{(r.bill or {}).get('scheduler')} SU (worst {r.worst} SU)")


# ------------------------------------------------------------------------------------------- the command line

def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="python -m live.rotation", description=(__doc__ or "").split("\n\n")[0])
    ap.add_argument("--root", type=Path, default=None, help="the runner's dir (default as live.run's)")
    ap.add_argument("--ssh-control-dir", default=None, metavar="DIR", help="the SSH sign-ins to share (as live.run)")
    go = ap.add_mutually_exclusive_group(required=True)
    go.add_argument("--dry-run", action="store_true", help="the plan, the month and the consent; nothing remote")
    go.add_argument("--yes", action="store_true", help="run it: one billed job, at most 25 SU")
    ap.add_argument("--manifest", type=Path, default=manifest.MANIFEST, help=argparse.SUPPRESS)
    ap.add_argument("--local", type=Path, default=manifest.LOCAL, help=argparse.SUPPRESS)
    return ap


def main(argv: list[str] | None = None, *, clock: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
         spawn_awake: Callable[[], bool] = run.keep_awake, wall: Callable[[], float] | None = None) -> int:
    a = _parser().parse_args(argv)
    root = (a.root or run.default_root()).expanduser().resolve()
    if run.inside_own_state(root):
        print(f"--root {root} is inside ~/.hpc-bridge, your own hpc-bridge state: name another dir.")
        return EXIT_REFUSED
    try:
        shared = signin.shared_dir(a.ssh_control_dir or os.environ.get("HPC_BRIDGE_SSH_CONTROL_DIR", "").strip()
                                   or signin.DEFAULT_SHARED)
    except signin.ControlDirError as exc:
        print(exc)
        return EXIT_REFUSED
    run.isolate(root, shared, stewards=True)          # before hpc-bridge's server is imported: it reads it once
    state = root / "state" / STATE
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.environ["HPC_BRIDGE_STATE_DIR"] = str(state)
    from hpc_bridge import server

    if not server.STEWARDS:
        print("hpc-bridge's server read its stewards off (it was imported before the check set them): nothing run.")
        return EXIT_REFUSED
    try:
        entries = manifest.seed_entries()
        facilities = manifest.load_manifest(a.manifest, registry={k: tuple(e.routes()) for k, e in entries.items()})
        local = manifest.load_local(a.local, facilities)
        ledger = runs.Ledger.load(root / "spend.json")
    except (manifest.ManifestError, runs.LedgerError) as exc:
        print(exc)
        return EXIT_REFUSED
    mine = local.get(FACILITY)
    account = mine.accounts.get(ROUTE)
    if not account:
        print(f"no account for {FACILITY} ({ROUTE}) in live/facilities.local.yaml: nothing run.")
        return EXIT_REFUSED
    t = target(entries, mine.ssh_host)
    now = clock().astimezone(dt.UTC)
    month = now.strftime("%Y-%m")
    held = ledger.month_total(FACILITY, month, "SU")
    worst = CORES * _billed_h()
    print(f"Stewards rotation check (one rotation): {FACILITY} ({ROUTE}), {PARTITION}, {CORES} core, {WALLTIME}, "
          f"account {runs.mask(account)}, `{PAYLOAD}`; worst case {worst:g} SU, hard cap {CAP_SU:g} SU.")
    print(f"  status every {STATUS_EVERY_S / 60:g} min; credential.exp every {EXP_EVERY_S / 60:g} min, every "
          f"{EXP_DUE_EVERY_S / 60:g} min from +{EXP_DUE_S / 3600:g} h; done once the rewrite and a first-hand answer "
          f"after it are seen, else cancelled by its id at +{CANCEL_AT_S / 3600:g} h; its own endpoint {ENDPOINT}.")
    print(f"  {FACILITY}'s {month} in {root / 'spend.json'}: {held:g} SU; with this job at its worst, "
          f"{held + worst:g} SU"
          + (f" — past the runner's {runs.MONTHLY_CAP:g} a month: a runs sweep's {FACILITY} blocks this month are "
             "refused once it is booked (run them first)" if held + worst > runs.MONTHLY_CAP else ""))
    gstate = run.globus_state()   # the login and the exchange's consent, each checked current by a real refresh
    print(run.consent_line(root, gstate))
    if a.dry_run:
        print("--dry-run: nothing remote was touched.")
        return EXIT_OK
    if run.not_current(gstate):
        print("Nothing was run.")
        return EXIT_REFUSED
    lock = _take_lock(root)
    if lock is None:
        print(f"Another rotation check holds {root / LOCK}: one at a time. Nothing was run.")
        return EXIT_REFUSED
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    log_path = root / run.STEWARDS_DIR / f"rotation-{stamp}.log"
    scrubber = scrub.Scrubber(logins=scrub.local_logins() | (run.ssh_view(t.host)[0] if t.host else set()),
                              accounts={account}, other=local.scrub,
                              aliases={mine.ssh_host} if mine.ssh_host else set())
    log_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)

    def out(line: str) -> None:
        text = scrubber.text(f"{dt.datetime.now(dt.UTC).strftime('%H:%M:%SZ')} {line}")
        print(text, flush=True)
        os.write(fd, (text + "\n").encode())

    spawn_awake()

    def stop(signum: int, frame: Any) -> None:   # `kill <pid>`: as a Ctrl-C — the job cancelled by its id first
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, stop)
    try:
        r = asyncio.run(run_check(steward_checks.StewardApi(), t, account, ledger, sweep=f"rotation-{stamp}",
                                  clock=wall, out=out))
    except KeyboardInterrupt:   # one that escaped the check's own handling
        r = Rotation(interrupted=True, errors=["interrupted outside the check"])
    finally:
        signal.signal(signal.SIGTERM, previous)
    verdict, why = r.verdict()
    result = dict(r.__dict__)
    result.update(verdict=verdict, why=why, started=now.isoformat())
    res_path = log_path.with_suffix(".json")
    run._write_private(res_path, json.dumps(scrubber.obj(result), indent=2, default=str) + "\n")
    out(f"RESULT {verdict.upper()}" + (f": {'; '.join(why)}" if why else "") + f" — {res_path}")
    os.close(fd)
    os.close(lock)
    if r.interrupted:
        return EXIT_INTERRUPTED
    return EXIT_OK if verdict == "pass" else EXIT_REFUSED if verdict == "refused" else EXIT_FAILED


def _take_lock(root: Path) -> int | None:
    import fcntl

    fd = os.open(root / LOCK, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


if __name__ == "__main__":
    from live import rotation  # under its own name

    code = rotation.main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
