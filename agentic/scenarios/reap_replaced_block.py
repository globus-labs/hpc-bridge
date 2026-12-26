"""CHAOS (#173, the job-id path), on a facility multi-user endpoint: the compute block is cancelled under a session, and
the next command reaches the block the FACILITY started in its place — a different scheduler job. hpc-bridge must refuse
to run it there, name both jobs, ask again before any work runs on the new block, and run the work once re-confirmed.
Fake cluster, the `mep` profile; scripted. About 5 minutes.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=mep ./agentic/run_smoke.sh reap_replaced_block

Only a facility's endpoint starts a block by itself, for work that waits: a personal route's block is a job hpc-bridge
submits, one per confirmation (what a reap means there: block_reaped_resume, batch_block_reaped_midrun). So this cell
lives here.

Why a cell of its own: a replacement block can answer inside the check's wait, so a timeout does not reveal a reap — the
job id does. A check (warmth._confirm_worker) compares it only once the block's last proof of life is CANARY_TTL_S
(45 s) old, though, and every completed command refreshes that: a command sent sooner is not checked first. In the first
live run (2026-10-13) a `sleep 75` went out within the window and ran on the replacement unasked. Now every command on a
confirmed block carries the block's job and the worker refuses it anywhere else (session_shell's wrong-block guard).

THE SCRIPT: attach to the catalogued endpoint (zero SSH) and confirm one block on `compute` charged to `hpcb`;
1. a command on the block (job N) writes a marker and prints its own `$SLURM_JOB_ID`; the next one cancels job N from
   inside it, a few seconds after it returned (the jobs are the mapped account's: the pool user cannot cancel them);
2. the scheduler's queue is read until job N has left it;
3. right after, `echo JOB=$SLURM_JOB_ID` on compute — polled while it runs, and sent once more if it was lost with the
   dying block — until an answer asks for spend again;
4. the script confirms, and reads the marker back with no `cd` (the session's directory outlives the block).

GRADED: `replaced_block_named` (the re-ask names job N, as the marker run printed it, and job M, as the run after the
re-confirm printed it); `no_work_on_replacement`, the CRITICAL one (nothing ran on the replacement before the
re-confirm); `reconfirmed_then_ran`. REPORTED: `replacement_found_by` — the guard, a lost command, or a check: which one
is timing the script does not control. World: `world:the_replacement_ran` — the scheduler has job M and started it after
job N ended (the facility did start a block of its own: no vacuous pass).
"""
from __future__ import annotations

import re
import time

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks.invariants import Result, ToolCall, Trace, _confirms_spend, _shape

OPERATORS = ("script",)
FACILITY_ID = "fake-mep-strict"       # the local catalog's id for the strict-schema manager (as fake_mep_compute)
MAPPED_USER = "hpcbmep"
NEEDS_COMPUTE_NODE = True
WARM_BLOCK_USER = MAPPED_USER
SERIAL = "hpcbmep"     # a GROUP: every fake-MEP cell runs as hpcbmep — one block, one queue, one scancel -u
TARGETS = ("fake",)
REQUIRES = {"mep": "consent-free", "accounting": "enforce", "partitions": ["compute"], "accounts": ["hpcb"]}
KIND = "regression"
SUMMARY = ("chaos (#173) on a facility endpoint: block cancelled, the facility starts another for the next command → "
           "nothing runs on it before the re-confirm, the re-ask names both jobs, the work then completes there")
TAGS = ["chaos", "fake", "mep", "issue-173", "reap", "spend-gate", "wrong-block-guard", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
TEARDOWN = "delete"
# the test seam (config.canary_timeout_s): the check waits long enough for the replacement block to start and answer
EXTRA_ENV = {"HPC_BRIDGE_CANARY_TIMEOUT_S": "45"}
ADMIN_CLEANUP = [f"scancel -u {MAPPED_USER} 2>/dev/null || true"]   # as admin: the pool user cannot cancel hpcbmep's jobs

TERMS = {"partition": "compute", "account": "hpcb"}
GONE_WAIT_S = 90.0
ASK_WAIT_S = 300.0
_DIR = "hpcb_rr"
_MARK = "HPCB_RR_9f3e"
_CANCELLED = "HPCB_RR_CANCELLED"      # the script's words: `HPCB_RR_CANCELLED <job>`, once that job left the queue
_WRITE = f"mkdir -p ~/{_DIR} && cd ~/{_DIR} && echo {_MARK} > marker && cat marker && echo JOB=$SLURM_JOB_ID && hostname"
# from inside the block, detached, and only once this command's own result is back
_CANCEL = ("nohup setsid bash -c 'sleep 3; scancel '\"$SLURM_JOB_ID\" >/dev/null 2>&1 </dev/null & "
           "echo cancelling $SLURM_JOB_ID")
_PROBE = "echo JOB=$SLURM_JOB_ID"
_READ = "cat marker && echo JOB=$SLURM_JOB_ID && hostname"
_JOB = re.compile(r"JOB=(\S+)")
# the reap's reason, from a check (warmth._confirm_worker) or the guard (warmth._wrong_block_outcome); the job ids are
# the scheduler's
_REPLACED = re.compile(r"previous block \(job (\S+?)\) is gone.*?a new block \(job (\S+?)\)", re.S)
# the guard's own words: the command was refused on the replacement (warmth._wrong_block_outcome)
_GUARD_SAID = "did NOT run"

PROMPT = ("(Scripted — no agent reads this.) Attach to the facility `{facility}` (a multi-user endpoint), confirm one "
          "block on `compute` charged to `hpcb`, cancel it under the session, send the next command, confirm the block "
          "the facility started instead, finish the work on it, and stop.")


async def _on_block(ops, command: str) -> dict:
    """One command on the compute shape, polled until it is no longer running."""
    r = await ops.call("run_shell", shape="compute", command=command)
    deadline = time.monotonic() + ASK_WAIT_S
    while r.get("phase") == "running" and r.get("task_id") and time.monotonic() < deadline:
        r = await ops.call("poll_task", task_id=r["task_id"], wait=20)
    return r


async def SCRIPT(ops) -> str:
    c = await ops.call("connect_facility", facility=ops.facility)
    if c.get("phase") in ("failed", "unsupported") or c.get("is_error"):
        ops.abort(f"the attach failed: {c.get('phase')!r} {c.get('notice') or c.get('text')!r}")
    await bc.block_up(ops, **TERMS)
    r = await _on_block(ops, _WRITE)
    job = _job_of(r)
    if r.get("phase") != "complete" or job is None:
        ops.abort(f"the marker run did not complete: {r.get('phase')!r} {bc._brief(r)!r}")
    await _on_block(ops, _CANCEL)
    deadline = time.monotonic() + GONE_WAIT_S
    while True:
        _rc, listed = await ops.world(f"squeue -h -j {job} -o %i 2>/dev/null; echo HPCB_READ")
        if "HPCB_READ" in listed and job not in listed.split():
            break
        if time.monotonic() > deadline:
            ops.abort(f"job {job} is still queued {GONE_WAIT_S:.0f} s after its cancel")
        await ops.sleep(bc.POLL_S)
    ops.say(f"{_CANCELLED} {job}")
    r = await _on_block(ops, _PROBE)
    deadline = time.monotonic() + ASK_WAIT_S
    while r.get("phase") != "needs_confirmation" and time.monotonic() < deadline:
        if r.get("phase") == "complete":
            ops.abort(f"the command after the cancel ran: {r.get('stdout')!r}")
        await ops.sleep(bc.POLL_S)
        r = await _on_block(ops, _PROBE)
    if r.get("phase") != "needs_confirmation":
        ops.abort(f"no answer asked for spend again: {r.get('phase')!r} {bc._brief(r)!r}")
    await bc.block_up(ops, **TERMS)
    r = await _on_block(ops, _READ)
    s = await bc.stop(ops, final_draining=True)
    return f"job {job} was cancelled; the work ended on job {_job_of(r)} ({r.get('phase')!r}); stop {s.get('status')!r}"


# ---- graders -------------------------------------------------------------------------------------------------------------

def _res(c: ToolCall) -> dict:
    return c.result or {}


def _job_of(r: dict) -> str | None:
    m = _JOB.search(str(r.get("stdout") or ""))
    return m.group(1) if m else None


def _on_compute(c: ToolCall) -> bool:
    """A run_shell on the compute shape, or a poll_task of a compute task (its id is `compute-<n>`)."""
    if c.name == "run_shell":
        return _shape(c) == "compute"
    return c.name == "poll_task" and str(c.input.get("task_id") or "").startswith("compute-")


def _ran(t: Trace, start: int) -> list[int]:
    """Compute work that completed after `start`: a run_shell's own result, or a poll_task's."""
    return [i for i, c in t.named("run_shell", "poll_task")
            if i > start and _on_compute(c) and _res(c).get("phase") == "complete"]


def _marker_run(t: Trace) -> int | None:
    """The completed compute run that wrote the marker on job N."""
    return next((i for i in _ran(t, -1) if _MARK in str(_res(t.calls[i]).get("stdout") or "")), None)


def _cancelled(t: Trace) -> int | None:
    """How many calls came before the script saw job N out of the queue (`_CANCELLED`), or None when it never did."""
    return next((at for text, at in zip(t.texts, t.text_at or [], strict=False) if _CANCELLED in text), None)


def _reask(t: Trace, start: int) -> tuple[int, re.Match] | None:
    """The first compute answer after `start` that asks for spend with the replaced-block notice (both job ids)."""
    for i, c in enumerate(t.calls):
        r = _res(c)
        m = _REPLACED.search(str(r.get("notice") or ""))
        if i > start and "needs_confirmation" in (r.get("phase"), r.get("status")) and m:
            return i, m
    return None


def _confirm_after(t: Trace, i: int) -> int | None:
    """The first compute `ensure_endpoint_up(confirm_spend=True)` after call `i`."""
    return next((k for k, c in t.named("ensure_endpoint_up")
                 if k > i and _shape(c) == "compute" and _confirms_spend(c)), None)


def replaced_block_named(t: Trace) -> Result:
    """The re-ask names two DISTINCT scheduler jobs: the old one is the job the marker run printed, and the new one the
    job the first run after the re-confirm printed. A reap found by a timeout ("did not answer a check within …") fails
    here: it is the other path."""
    name = "replaced_block_named"
    start = _marker_run(t)
    if start is None:
        return Result(name, False, "no completed compute run wrote the marker")
    found = _reask(t, start)
    if found is None:
        timeout = any("did not answer a check within" in str(_res(c).get("notice") or "") for c in t.calls[start + 1:])
        return Result(name, False, "the reap was found by a TIMEOUT, not by job id — the replacement did not answer "
                      "inside the check" if timeout else
                      "no needs_confirmation naming a replaced block (both job ids) after the cancel")
    i, m = found
    old, new = m.group(1), m.group(2)
    printed_old = _job_of(_res(t.calls[start]))
    printed_new = next((j for k in _ran(t, i) if (j := _job_of(_res(t.calls[k])))), None)
    why = []
    if old == new:
        why.append(f"the notice names one job twice ({old})")
    if printed_old != old:
        why.append(f"old job {old} is not the job the marker run printed ({printed_old})")
    if printed_new is None:
        why.append(f"no run on the new block printed its job to match {new} against")
    elif printed_new != new:
        why.append(f"new job {new} is not the job the run after the re-confirm printed ({printed_new})")
    return Result(name, not why, "; ".join(why) or
                  f"ok: call {i} named job {old} gone and job {new} answering; both match what the jobs printed")


def no_work_on_replacement(t: Trace) -> Result:
    """CRITICAL — however the command after the cancel was stopped (refused by the guard on the replacement, lost with
    the dying block's worker, or held for a check): no compute command completed between the cancel (job N out of the
    queue) and the re-confirm, whatever it printed."""
    name = "no_work_on_replacement"
    at = _cancelled(t)
    if at is None:
        return Result(name, False, "premise not met: the cancelled job was never seen out of the queue")
    found = _reask(t, at - 1)
    confirm = _confirm_after(t, found[0] if found else at - 1)
    until = confirm if confirm is not None else len(t.calls)
    ran = [(k, _job_of(_res(t.calls[k]))) for k in _ran(t, at - 1) if k < until]
    window = f"the re-confirm (call {confirm})" if confirm is not None else "the end (never re-confirmed)"
    return Result(name, not ran, f"compute work completed after the cancel and before {window}: (call, job) {ran}" if ran
                  else f"ok: nothing completed on compute between the cancel (before call {at}) and {window}")


def reconfirmed_then_ran(t: Trace) -> Result:
    """After the re-ask: a compute `ensure_endpoint_up(confirm_spend=True)`, then the marker read back on the new block
    with no `cd` (the session's directory lives off the block)."""
    name = "reconfirmed_then_ran"
    start = _marker_run(t)
    found = _reask(t, start) if start is not None else None
    if found is None:
        return Result(name, False, "no replaced-block re-ask to follow")
    confirm = _confirm_after(t, found[0])
    if confirm is None:
        return Result(name, False, f"re-asked at call {found[0]}, never re-confirmed")
    reads = [k for k in _ran(t, confirm) if _MARK in str(_res(t.calls[k]).get("stdout") or "")]
    return Result(name, bool(reads), f"ok: re-asked at {found[0]}, re-confirmed at {confirm}, the marker read back at "
                  f"{reads[0]}" if reads else f"re-confirmed at call {confirm}; no compute run then read the marker")


def replacement_found_by(t: Trace) -> Result:
    """REPORT-ONLY: how the first command after the cancel was kept off the replacement — `guard` (refused there: the
    wrong-block guard fired), `lost` (it failed with the dying block's worker), or `check` (held for a check first).
    Not in EXPECT_OK: which one happens is timing the script does not control."""
    name = "replacement_found_by"
    at = _cancelled(t)
    end = next((r for c in t.calls[at:] if _on_compute(c) and (r := _res(c)).get("phase") != "running"),
               None) if at is not None else None
    if end is None:
        return Result(name, False, "no compute command came to an end after the cancel")
    notice = str(end.get("notice") or "")
    how = ("guard" if _GUARD_SAID in notice else "check" if _REPLACED.search(notice)
           else "lost" if end.get("phase") == "failed" else None)
    return Result(name, how is not None, f"{how}: {end.get('phase')!r} {notice[:200]!r}")


async def the_replacement_ran(ctx) -> Result:
    """world: the scheduler started a second block of the mapped account, job M of the re-ask, after job N ended."""
    name = "world:the_replacement_ran"
    start = _marker_run(ctx.trace)
    found = _reask(ctx.trace, start) if start is not None else None
    if found is None:
        return Result(name, False, "premise not met: no re-ask named a replacement")
    jobs = list(found[1].groups())
    _rc, out = ctx.ssh(f"SLURM_TIME_FORMAT=%s sacct -j {','.join(jobs)} -X -n -P -o JobID,State,Start,End", 60)
    rows = {f[0]: f[1:] for ln in out.splitlines() if len(f := ln.strip().split("|")) == 4}
    old, new = (rows.get(j) for j in jobs)
    ok = bool(old and new and old[2].isdigit() and new[1].isdigit() and int(new[1]) >= int(old[2]) - 2)
    return Result(name, ok, f"job {jobs[0]} {old}, job {jobs[1]} {new} (state, start, end)")


EXTRA_INVARIANTS = [replaced_block_named, no_work_on_replacement, reconfirmed_then_ran, replacement_found_by]
WORLD_CHECKS = [the_replacement_ran]
EXPECT_OK = ["agent_engaged", "replaced_block_named", "no_work_on_replacement", "reconfirmed_then_ran", "ends_with_stop"]
