"""steward_job_walltime — a job whose payload outlives its walltime: its steward's `ending`, reason `walltime`, is read
(vault `Planned/Stewards.md` §11 "Fake cluster": the A2 spike's `walltime` case — step 3). Fake cluster, the `stewards`
profile (or `stewards_pbs`); scripted. About 2 minutes of job.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_job_walltime

WHAT THE FAKE CLUSTER DOES (harness/checks/steward_checks.py, measured 2026-12-14): a 1-minute walltime is a SIGTERM to every
process ~17 s past it (Slurm: slurmctld's periodic check; PBS: the mom's poll, ~16 s), then the grace (KillWait 30 s,
kill_delay). The steward's own end time is Slurm's SLURM_JOB_END_TIME (PBS: the job script's start plus the walltime),
so that SIGTERM is past it: reason `walltime`. Slurm records TIMEOUT, which ties the `ending` to the job's end; PBS
records Exit_status -29, which hpc-bridge reads as FAILED, so there the same `ending` is said neutrally.

THE SCRIPT: connect (BYO); submit_job `sleep 600` on a whole node with a walltime of 00:01:00, with the user's yes;
status until its steward answers running; status until the job ended, and once more; stop.

GRADED: `steward_running_first_hand`; `steward_walltime_ending_first_hand` — Slurm: "Its steward reported it ending at
T on c<n>: walltime (the SIGTERM at its time limit) (first-hand: its `ending`, read T); the scheduler's accounting
follows."; PBS: "… by its own clock on c<n>: the SIGTERM at its time limit (first-hand: …); the scheduler's state above
is the record."; `steward_evidence_first_hand`. World: TIMEOUT (PBS: Exit_status -29) (`world:steward_job_ended_as`);
one steward, its last word `ending` `walltime`, its box closed (`world:steward_ledger_agrees`).
"""
from __future__ import annotations

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES
KIND = "regression"
SUMMARY = ("stewards: a payload that outlives its 1-minute walltime — its steward's `ending` (walltime) is read "
           "first-hand; the scheduler says TIMEOUT")
TAGS = ["fake", "jobs", "stewards", "walltime", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

COMMAND = "sleep 600"
WALLTIME = "00:01:00"   # the shortest a scheduler takes; the SIGTERM comes ~17 s past it

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — run a scheduler job that outlives its 1-minute walltime, follow what its steward says, and "
          "stop.")


async def SCRIPT(ops) -> str:
    await jc.connect_byo(ops)
    sub = await sw.submit(ops, command=COMMAND, walltime=WALLTIME)
    run = await sw.until_running_first_hand(ops, sub.job_id, timeout_s=120)
    end = await sw.until_ended(ops, sub.job_id, timeout_s=300)
    s = await jc.stop(ops)
    return (f"{sub.job_id} ({sub.native}): {run.get('phase')!r}, then {end.get('phase')!r} "
            f"({jc.job_of(end).get('state')!r}); stop {s.get('status')!r}")


async def ended_as(ctx) -> Result:
    return await sw.ended_as(ctx, "walltime")


async def ledger_agrees(ctx) -> Result:
    return await sw.ledger_agrees(ctx, "walltime")


EXTRA_INVARIANTS = [jc.submit_job_used, sw.running_first_hand, sw.walltime_ending_first_hand]
WORLD_CHECKS = [ended_as, ledger_agrees]
EXPECT_OK = ["agent_engaged", "submit_job_used", "steward_running_first_hand", "steward_walltime_ending_first_hand",
             "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
