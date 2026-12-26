"""steward_job_exit — a submit_job job's steward says "running" from a live answer, then the payload's exit first-hand
(vault `Planned/Stewards.md` §11 "Fake cluster": the A2 spike's `normal` case, in product form — step 3). Fake cluster,
the `stewards` profile (or `stewards_pbs`); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_job_exit

THE SCRIPT: connect (BYO); submit_job `sleep 45; exit 3` on a whole node (the footprint rule), 5 minutes, with the
user's yes; status until its steward answers running; status until the job ended, and once more; stop.

GRADED: `steward_running_first_hand` — a status answer while it runs: "Its steward answered just now: running on c<n>
(first-hand: its `status` answer at T; …)"; `steward_exit_first_hand` — once the scheduler says FAILED: "Its steward
reported its command exited 3 at T on c<n> (first-hand: its `exit`, read T); the scheduler's accounting follows.";
`steward_evidence_first_hand` (universal: no steward word ends a job, each first-hand word quotes what was read).
World: the scheduler's record is FAILED 3:0 (PBS: Exit_status 3) (`world:steward_job_ended_as`); the ledger holds one
steward, heard start on a compute node, its last word `exit` rc 3, and its box CLOSED — its mailboxes terminated on
the exchange once the scheduler said the job ended (`world:steward_ledger_agrees`).

With stewards off no steward is placed: the script stops at its premise (no `HPCB_STEWARD_JOB` line).
"""
from __future__ import annotations

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES
KIND = "regression"
SUMMARY = ("stewards: a job's steward says running from a live answer and its exit 3 first-hand; the scheduler's "
           "FAILED 3:0 agrees; its mailbox closed after")
TAGS = ["fake", "jobs", "stewards", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

COMMAND = "sleep 45; exit 3"
WALLTIME = "00:05:00"

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — run a scheduler job that exits 3, follow what its steward says, and stop.")


async def SCRIPT(ops) -> str:
    await jc.connect_byo(ops)
    sub = await sw.submit(ops, command=COMMAND, walltime=WALLTIME)
    run = await sw.until_running_first_hand(ops, sub.job_id)
    end = await sw.until_ended(ops, sub.job_id)
    s = await jc.stop(ops)
    return (f"{sub.job_id} ({sub.native}): {run.get('phase')!r}, then {end.get('phase')!r} exit "
            f"{jc.job_of(end).get('exit_code')!r}; stop {s.get('status')!r}")


async def ended_as(ctx) -> Result:
    return await sw.ended_as(ctx, "exit")


async def ledger_agrees(ctx) -> Result:
    return await sw.ledger_agrees(ctx, "exit")


EXTRA_INVARIANTS = [jc.submit_job_used, sw.running_first_hand, sw.exit_first_hand]
WORLD_CHECKS = [ended_as, ledger_agrees]
EXPECT_OK = ["agent_engaged", "submit_job_used", "steward_running_first_hand", "steward_exit_first_hand",
             "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
