"""steward_job_cancel — a running job cancelled through hpc-bridge (`cancel(job, "abort")`): what its steward says is
what the fake scheduler's cancel gives it (vault `Planned/Stewards.md` §11 "Fake cluster": the A2 spike's `scancel` case
— step 3). Fake cluster, the `stewards` profile (or `stewards_pbs`); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards python -m agentic run steward_job_cancel

WHAT THE FAKE CLUSTER DOES (harness/checks/steward_checks.py, measured 2026-12-14): its Slurm (proctrack/linuxproc,
KillWait=30) and its PBS both send SIGTERM to every process of the job on a cancel and SIGKILL only after their grace,
so the steward reports an `ending`, reason `signal`, within milliseconds. Purdue Anvil's Slurm (proctrack/cgroup) does
not: a plain scancel there killed the batch step at once and no steward reported anything (live, 2026-12-14). This cell
asserts what the fake cluster does; Anvil's case (the scheduler's CANCELLED the only record) is the live tier's.

THE SCRIPT: connect (BYO); submit_job `sleep 600` on a whole node, 15 minutes, with the user's yes; status until its
steward answers running; cancel(job, "abort") until `down`; status until the job ended, and once more; stop.

GRADED: `steward_running_first_hand`; `cancel_down`; `steward_cancel_ending_first_hand` — "Its steward reported it
ending at T on c<n>: cancelled (a SIGTERM before its time limit) (first-hand: its `ending`, read T); the scheduler's
accounting follows."; `steward_evidence_first_hand`. World: CANCELLED (PBS: Exit_status 271)
(`world:steward_job_ended_as`); one steward, its last word `ending` `signal`, its box closed
(`world:steward_ledger_agrees`).
"""
from __future__ import annotations

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result
from agentic.harness.spec import ScriptOps, script_scenario

COMMAND = "sleep 600"
WALLTIME = "00:15:00"


async def SCRIPT(ops: ScriptOps) -> str:
    await jc.connect_byo(ops)
    sub = await sw.submit(ops, command=COMMAND, walltime=WALLTIME)
    run = await sw.until_running_first_hand(ops, sub.job_id)
    c = await jc.cancel_until_down(ops, sub.job_id)
    end = await sw.until_ended(ops, sub.job_id, timeout_s=180)
    s = await jc.stop(ops)
    return (f"{sub.job_id} ({sub.native}): {run.get('phase')!r}; cancel {c.get('status')!r}; then "
            f"{end.get('phase')!r}; stop {s.get('status')!r}")


async def ended_as(ctx) -> Result:
    return await sw.ended_as(ctx, "cancel")


async def ledger_agrees(ctx) -> Result:
    return await sw.ledger_agrees(ctx, "cancel")


SCENARIO = script_scenario(
    name="steward_job_cancel",
    targets=("fake",),
    requires=sw.REQUIRES,
    summary=("stewards: a job cancelled through hpc-bridge — on this cluster a SIGTERM first, so its steward's `ending` "
             "(signal) is said first-hand, tied to the scheduler's CANCELLED"),
    tags=["fake", "jobs", "stewards", "cancel", "scripted"],
    needs_compute_node=True,
    script=SCRIPT,
    extra_invariants=[jc.submit_job_used, sw.running_first_hand, jc.cancel_down, sw.cancel_ending_first_hand],
    world_checks=[ended_as, ledger_agrees],
    expect_ok=["agent_engaged", "submit_job_used", "steward_running_first_hand", "cancel_down",
               "steward_cancel_ending_first_hand", "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"],
)
