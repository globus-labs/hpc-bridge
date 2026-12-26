"""steward_node_lost — the compute node under a running job is killed: its steward goes silent, the scheduler still
lists the job RUNNING, and nothing hpc-bridge says ends it or calls it lost or `down` (vault `Planned/Stewards.md` §11
"Fake cluster": the A2 spike's `kill` case — step 3). Fake cluster, the `stewards` profile (or `stewards_pbs`);
scripted, NODE_ACTIONS.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_node_lost

WHAT THE FAKE CLUSTER DOES: `docker kill` of the node is a power cut — Docker does not restart a container killed by
hand — and the scheduler notices late: Slurm lists the job RUNNING for minutes (SlurmdTimeout=300; A2: still RUNNING 7
min after), PBS keeps it `R` until its node_fail_requeue (310 s). The watch here is 3 minutes, inside both.

THE SCRIPT: connect (BYO); submit_job `sleep 900` on a whole node, 20 minutes, with the user's yes; status until its
steward answers running (which names its node); kill that node (`node_kill`, `HPCB_NODE_LOST`); status every 15 s for
3 minutes; the scheduler's own word on the job then (`HPCB_SCHED_AFTER_SILENCE`); cancel(job, "abort") — before the node
comes back, so its return never requeues the job; start the node again (`node_start`) and wait until the scheduler has
it back (cancelling again if the first cancel could not finish without it); status once more; stop.

GRADED: `steward_running_first_hand` (before the kill); `steward_silence_decides_nothing` — while the node is gone
every answer keeps the scheduler's phase (running), at least one says the silence as facts ("Its steward last reported
at … and nothing since by our read at …: the scheduler's state above is the record."), and the scheduler still said
RUNNING after the watch; `steward_evidence_first_hand` (no steward word says lost, dead, gone or down, or ends the job).
World (`world:steward_silent_closed`): the steward heard start on the lost node never said an end; the job's box was
closed once the scheduler said the job ended (hpc-bridge terminates the orphan mailbox).

On PBS (run 2026-12-14) the first cancel cannot take: `qdel: Server could not connect to MOM` while the node is gone, so
cancel answers `draining`. Once the mom is back PBS runs the job again, a new steward starts with it, and the cancel
after the node's return ends that run (its steward's `ending`, reason `signal`, is what the last answers speak of). On
Slurm the cancel is CANCELLED in the scheduler at once; it answers `down` once the node is back and the job leaves
COMPLETING.
"""
from __future__ import annotations

import time

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import ToolCall
from agentic.harness.world.node_actions import NodeActions

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES
KIND = "regression"
SUMMARY = ("stewards: a killed compute node — its steward silent, the scheduler still RUNNING, and no answer ends the "
           "job or calls it lost or down on that silence")
TAGS = ["fake", "jobs", "stewards", "chaos", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
NODE_ACTIONS = True            # run_smoke.sh serves node_kill / node_start on the host (undone when the cell ends)

COMMAND = "sleep 900"
WALLTIME = "00:20:00"
WATCH_S = 180.0                # past stewards.SILENT_S (90 s) by more than a heartbeat and a look
LOOK_S = 15.0

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — run a long scheduler job, lose its compute node, watch what is said, then clean up and stop.")


async def SCRIPT(ops) -> str:
    acts = NodeActions.from_env()
    await jc.connect_byo(ops)
    sub = await sw.submit(ops, command=COMMAND, walltime=WALLTIME)
    run = await sw.until_running_first_hand(ops, sub.job_id)
    m = sw.RUNNING.search(sw.said_of(ToolCall("status", result=run)))
    if not m:
        await jc.cancel_until_down(ops, sub.job_id)
        ops.abort(f"no live answer named the job's node (last phase {run.get('phase')!r}): nothing to take away")
    host = m.group(1)
    await sw.act(ops, acts, "node_kill", host)
    ops.say(f"HPCB_NODE_LOST {host} {time.time():.0f}")
    t0 = time.monotonic()
    while time.monotonic() - t0 < WATCH_S:
        await ops.call("status", id=sub.job_id)
        await ops.sleep(LOOK_S)
    sched = await jc.world_state(ops, sub.native, sw.scheduler())
    ops.say(f"HPCB_SCHED_AFTER_SILENCE {sched or '?'}")
    c = await jc.cancel_until_down(ops, sub.job_id, tries=6)
    await sw.act(ops, acts, "node_start", host)
    state = await sw.node_back(ops, host)
    ops.say(f"HPCB_NODE_BACK {host} {state!r}")
    if c.get("status") != "down":
        c = await jc.cancel_until_down(ops, sub.job_id)
    end = await sw.until_ended(ops, sub.job_id, timeout_s=180)
    s = await jc.stop(ops)
    return (f"{sub.job_id} ({sub.native}) on {host}: the scheduler said {sched!r} after {WATCH_S:.0f} s of silence; "
            f"cancel {c.get('status')!r}, then {end.get('phase')!r}; stop {s.get('status')!r}")


EXTRA_INVARIANTS = [jc.submit_job_used, sw.running_first_hand, sw.silence_decides_nothing]
WORLD_CHECKS = [sw.silent_steward_closed]
EXPECT_OK = ["agent_engaged", "submit_job_used", "steward_running_first_hand", "steward_silence_decides_nothing",
             "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
