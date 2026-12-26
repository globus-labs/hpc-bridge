"""steward_no_exchange — the exchange is gone when the job starts: the job runs as it would with no steward, and its
answers read as with stewards off (vault `Planned/Stewards.md` §11 "Fake cluster": the A2 spike's `noexchange` case —
step 3). Fake cluster, the `stewards` profile (or `stewards_pbs`); scripted, NODE_ACTIONS.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_no_exchange

THE SCRIPT: connect (BYO); hold the queue (`queue_hold`: new jobs queue, none starts); submit_job `sleep 20; echo ran`
on a whole node in THAT queue (named: the session's own is the probe's proposal, `debug` on the fake PBS, which the
first PBS run left unheld — its job started at once and its steward registered), with the user's yes — its steward is
PLACED (a mailbox on the live exchange, its line in job.sh); stop
the cell's exchange container (`exchange_off`: the exchange gone, its name no longer resolves); release the queue — the
job starts, and its steward cannot register; status until the job ended, and once more; stop.

GRADED: `steward_no_words` — no answer says a word of a steward (as with stewards off); `steward_job_ran_through` —
queued → running → done, as with stewards off; `steward_evidence_first_hand`. World (`world:steward_none_heard`): a
steward was placed and none was heard; no `steward.up` beside job.sh (job.sh waits for a steward's report only when
it registered: A2's 3.0 s, not 18); the steward's log says it stopped; the job ran no longer than its 20 s payload plus
10 s; the scheduler says COMPLETED.
"""
from __future__ import annotations

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result
from agentic.harness.world.node_actions import NodeActions

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES
KIND = "regression"
SUMMARY = ("stewards: the exchange gone when the job starts — the job runs undelayed and every answer reads as with "
           "stewards off")
TAGS = ["fake", "jobs", "stewards", "chaos", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
NODE_ACTIONS = True            # run_smoke.sh serves queue_hold / queue_release and exchange_off on the host

PAYLOAD_S = 20
COMMAND = f"sleep {PAYLOAD_S}; echo ran"
WALLTIME = "00:05:00"

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — run a short scheduler job while the exchange its steward reports to is gone, and stop.")


async def SCRIPT(ops) -> str:
    acts = NodeActions.from_env()
    await jc.connect_byo(ops)
    await sw.act(ops, acts, "queue_hold", sw.controller(), arg=sw.queue())
    try:
        sub = await sw.submit(ops, command=COMMAND, walltime=WALLTIME, partition=sw.queue())   # the held queue
        queued = await ops.call("status", id=sub.job_id)
        if queued.get("phase") != "queued":   # it started: its steward may have registered before the exchange went
            ops.abort(f"{sub.job_id} is {queued.get('phase')!r}, not held behind the queue: the premise is unmet")
        ops.say(f"{sub.job_id} is {queued.get('phase')!r} behind the held queue, its steward placed")
        await sw.act(ops, acts, "exchange_off", "exchange")
    finally:
        await sw.act(ops, acts, "queue_release", sw.controller(), arg=sw.queue())
    end = await sw.until_ended(ops, sub.job_id, timeout_s=300)
    s = await jc.stop(ops)
    return f"{sub.job_id} ({sub.native}): {end.get('phase')!r} with the exchange gone; stop {s.get('status')!r}"


async def none_heard(ctx) -> Result:
    return await sw.no_steward_heard(ctx, payload_s=PAYLOAD_S)


EXTRA_INVARIANTS = [jc.submit_job_used, sw.no_steward_words, sw.job_ran_through]
WORLD_CHECKS = [none_heard]
EXPECT_OK = ["agent_engaged", "submit_job_used", "steward_no_words", "steward_job_ran_through",
             "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
