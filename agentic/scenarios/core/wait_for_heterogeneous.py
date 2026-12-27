"""wait_for_heterogeneous — one wait for a command, a batch and a scheduler job at once, and `status(wait_s)` on a job.
Each answers when something ends, not at its limit. Fake cluster, `default` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default python -m agentic run wait_for_heterogeneous

THE SCRIPT: connect, confirm one block; submit a one-core job that runs JOB_S seconds, and see it run; on the block, a
batch of two rows and a command of TASK_S seconds, which comes back as a task handle. Then
1. wait_for(job, batch, task) until the task is over; the same ids again; only then its output (poll_task);
2. wait_for(job, an id that names nothing);
3. wait_for(job, batch) until the batch is over: one row ends before the other, which is no news;
4. wait_for(job) for QUIET_S seconds, in which nothing happens;
5. status(job, wait_s=90) from shortly before the job's end; wait_for(job) again, now over; stop.

GRADED on the clocks of what was waited for: the command and the rows print their own ends, and the job's is the
scheduler's.
- the first wait names the task soon after its end, with the job and the batch still going (`task_ends_the_wait`), and so
  the batch's (`batch_ends_the_wait`); a clean row ended none (`answers_add_up`);
- an id that is over answers at once, whatever else is asked about (`over_answers_at_once`);
- waited for, the task's output is still whole (`output_whole`);
- an id that names nothing is said, at once (`unknown_id_said`);
- a wait with nothing new ends at its limit, and says so (`quiet_wait_times_out`);
- `status(job, wait_s)` answers when the scheduler ends the job, not at its limit and not before
  (`world:status_wait_ends_with_the_job`).
"""
from __future__ import annotations

import re
import time

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import own_jobs
from agentic.harness.checks import sizing_checks as sc
from agentic.harness.checks import wait_checks as wc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario

TASK_S = 40             # past the sync-wait below, so that it comes back as a handle; ends first
ROWS_S = (75, 100)      # the batch's rows: they end one by one, after the task
JOB_S = 300             # still running through the four waits above it
QUIET_S = 12.0
LEAD_S = 45.0           # how long before the job's end `status` begins to wait
UNKNOWN = "job-00000000dead"
_ROW_END = re.compile(r"HPCB_ROW_END (\d+)")


async def SCRIPT(ops: ScriptOps) -> str:
    await bc.connect_byo(ops)
    await bc.block_up(ops)
    sub = await jc.submit(ops, command=f"sleep {JOB_S}", cores=1, walltime="00:10:00")
    if not sub.job_id:
        ops.abort(f"submit_job did not submit: {sub.answer.get('phase')!r} {bc._brief(sub.answer)!r}")
    st = await jc.wait_job(ops, sub.job_id, until=lambda s: s.get("phase") in ("running", *jc.JOB_TERMINAL))
    if st.get("phase") != "running":
        ops.abort(f"the job does not run: {st.get('phase')!r} {bc._brief(st)!r}")
    running = time.monotonic()

    b = await sc.accept(ops, command='sleep {s}; echo "HPCB_ROW_END $(date +%s)"', rows=[{"s": s} for s in ROWS_S],
                        task_walltime_s=180, cores=1, memory_gb=0.25)
    batch = str(b["batch_id"])
    on = await ops.wait_until(lambda: _both_out(ops, batch), timeout_s=120, label="both rows to start")
    if not on:
        ops.abort("the batch's rows did not both start within 120 s")
    task = await wc.start(ops, TASK_S)

    asked = [sub.job_id, batch, task]
    r = await wc.wait_until_over(ops, asked, task)
    ops.say(f"the task: {r.get('phase')!r}, woke {r.get('woke')}, after {r.get('waited_s')} s")
    await wc.wait_for(ops, asked)
    await ops.call("poll_task", task_id=task)
    await wc.wait_for(ops, [sub.job_id, UNKNOWN])
    r = await wc.wait_until_over(ops, [sub.job_id, batch], batch)
    ops.say(f"the batch: {r.get('phase')!r}, woke {r.get('woke')}, after {r.get('waited_s')} s")
    await bc.all_rows(ops, batch, len(ROWS_S))
    await wc.wait_for(ops, [sub.job_id], QUIET_S)

    await ops.sleep(max(0.0, running + JOB_S - LEAD_S - time.monotonic()))
    for _ in range(3):
        st = await ops.call("status", id=sub.job_id, wait_s=wc.LIMIT_S)
        if st.get("phase") in jc.JOB_TERMINAL:
            break
    await wc.wait_for(ops, [sub.job_id])
    s = await jc.stop(ops)
    return f"the job ended {st.get('phase')!r}; stop said {s.get('status')!r}"


async def _both_out(ops, batch: str) -> bool:
    counts = (await ops.call("status", id=batch)).get("counts") or {}
    return counts.get("in_flight") == len(ROWS_S)


# --- graders -----------------------------------------------------------------------------------------------------------

def _ids(t: Trace) -> tuple[str, str, wc.Task | None]:
    """(the job, the batch, the task) of the run."""
    jobs, batches, tasks = jc.submitted(t), bc.batch_ids(t), wc.tasks(t)
    return (str(jc.job_of(jobs[0][1].result).get("job_id")) if jobs else "", batches[0] if batches else "",
            tasks[0] if tasks else None)


def task_ends_the_wait(t: Trace) -> Result:
    job, batch, task = _ids(t)
    out = task.output if task else None
    return wc.ends_with(t, "task_ends_the_wait", task.id if task else "", [job, batch], ended=out.end if out else None)


def batch_ends_the_wait(t: Trace) -> Result:
    job, batch, _task = _ids(t)
    ends = [float(m[1]) for r in bc.rows_seen(t).values() if (m := _ROW_END.search(str(r.get("tail") or "")))]
    return wc.ends_with(t, "batch_ends_the_wait", batch, [job], ended=max(ends) if len(ends) == len(ROWS_S) else None)


def unknown_id_said(t: Trace) -> Result:
    return wc.unknown_id_said(t, UNKNOWN)


def quiet_wait_times_out(t: Trace) -> Result:
    return wc.quiet_wait_times_out(t, QUIET_S)


async def status_wait_ends_with_the_job(ctx) -> Result:
    """world: `status(job, wait_s)` was waiting when the scheduler ended the job, and answered soon after; one that
    answered before the end had lasted to its limit. A `status` that does not wait fails here."""
    name, t = "world:status_wait_ends_with_the_job", ctx.trace
    native = next(iter(jc.native_ids(t)), "")
    _rc, out = ctx.ssh(own_jobs.scheduler_cmd(), 60)
    jobs, why = own_jobs.jobs_of(out)
    run = next((j.runs[-1] for j in jobs if j.native == native.split(".")[0]), None)
    if run is None or run.end is None or t.t0 is None:
        return Result(name, False, why or f"the scheduler has no end for job {native or '(none)'}")
    waited = [(i, c) for i, c in t.named("status") if c.input.get("wait_s") and jc.job_of(c.result)]
    said = []
    for i, c in waited:
        began, answered, lasted = bc.epoch(t, c.t_call), bc.epoch(t, c.t_result), wc.took(c)
        phase = (c.result or {}).get("phase")
        said.append(f"call {i}: {phase!r} after {lasted if lasted is None else round(lasted)} s")
        if began is None or answered is None or lasted is None:
            continue
        if phase not in jc.JOB_TERMINAL:
            if lasted < wc.limit(c) - bc.POLL_S:
                return Result(name, False, f"{'; '.join(said)}: it did not wait")
            continue
        ok = (began < run.end - bc.POLL_S and answered >= run.end - bc.POLL_S and answered - run.end <= wc.LATE_S
              and lasted <= wc.limit(c) - bc.POLL_S)
        return Result(name, ok, f"{'; '.join(said)}; the job ended {run.end - began:.0f} s into it, and it answered "
                      f"{answered - run.end:.0f} s after ({run.state})")
    return Result(name, False, f"no status(wait_s) on the job saw its end: {'; '.join(said) or 'none was asked'}")


SCENARIO = script_scenario(
    name="wait_for_heterogeneous",
    targets=("fake",),
    requires={"scheduler": "slurm", "mfa": "none"},
    summary="one wait for a command, a batch and a job: it answers at the first end and names it; status(wait_s) on a job",
    tags=["fake", "wait", "jobs", "batch", "scripted"],
    needs_compute_node=2,       # the block's, and one for the job beside it
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "10"},
    script=SCRIPT,
    extra_invariants=[task_ends_the_wait, batch_ends_the_wait, wc.over_answers_at_once, wc.output_whole, unknown_id_said,
                      quiet_wait_times_out, wc.answers_add_up, bc.stop_down],
    world_checks=[status_wait_ends_with_the_job],
    expect_ok=["agent_engaged", "task_ends_the_wait", "batch_ends_the_wait", "over_answers_at_once", "output_whole",
               "unknown_id_said", "quiet_wait_times_out", "answers_add_up", "stop_down", "ends_with_stop", "stop_is_honest"],
)
