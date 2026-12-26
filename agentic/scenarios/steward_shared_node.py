"""steward_shared_node — an array of one-core tasks and two one-core jobs on the same nodes, served by ONE steward
process per node: each job and each task its own steward (its own agent, its own events), and one task's `end()`
cancels that task alone (vault `Planned/Stewards.md` §15, step 6: one shared steward process per node; A5's `--count`
in product form). Fake cluster, the `stewards` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_shared_node

THE WORLD: the fake nodes hold 4000 MB over 4 cores, so a one-core slice may fall under the 1000 MB a node a job needs
to CARRY its node's steward process (stewards.STEWARD_MIN_MEM_MB, the user's 1 GB of 2026-12-14); the TEST-ONLY knob
`HPC_BRIDGE_STEWARD_TEST_HOST_GB=0` lets one carry it here whatever the slice holds (Planned/Stewards.md §15).

THE SCRIPT: connect (BYO); submit_job an array of four one-core tasks and two one-core jobs (the user's yes each);
status of each until every job's and task's steward was heard start; on each compute node running them, count the
user's steward processes (node action `steward_ps`); send `end()` to task 1's steward straight through the cell's
exchange (as a block's stop sends it: a job's own cancel never does); follow every job to its end; stop.

GRADED: `steward_one_process_per_node` (each node ran exactly one steward process), `steward_array_per_task` (the
array's answer names its tasks' stewards one by one), `steward_evidence_first_hand` (universal). World: one steward
per task, task 1 alone CANCELLED in sacct — its steward's last word an `ending`, reason `end` — every other task
COMPLETED (`world:steward_array_tasks_witnessed`); the two jobs each had their own steward heard start
(`world:steward_small_jobs_witnessed`).
"""
from __future__ import annotations

import time

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result
from agentic.harness.world.node_actions import NodeActions

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES_SLURM
KIND = "regression"
SUMMARY = ("stewards: an array's tasks and one-core jobs on a node share ONE steward process, each its own steward; "
           "one task's end() cancels that task alone")
TAGS = ["fake", "jobs", "stewards", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 2
TEARDOWN = "delete"
NODE_ACTIONS = True                                     # steward_ps: a compute node's steward processes, counted
EXTRA_ENV = {"HPC_BRIDGE_STEWARD_TEST_HOST_GB": "0"}    # TEST ONLY: a one-core slice may carry its node's process

COMMAND = "sleep 120; exit 0"
WALLTIME = "00:06:00"
ARRAY = "0-3"
ENDED_TASK = "1"
SLICE = {"cores": 1}
ENVELOPE_CAP = 2
HEARD_WAIT_S = 300.0

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — run an array of four one-core tasks and two one-core jobs, see their stewards share each "
          "node's one steward process, end one task through its steward, follow every job to its end and stop.")


async def _heard_all(ops, array_id: str, small: list[str]) -> list[dict]:
    """status of each job until every task's and job's steward was heard start: the array's steward rows."""
    deadline = time.monotonic() + HEARD_WAIT_S
    rows: list[dict] = []
    while time.monotonic() < deadline:
        for j in (array_id, *small):
            await ops.call("status", id=j)
        rows = [r for r in sw.stewards_of("job", array_id) if r.get("started_at") is not None]
        tasks = {str(r.get("native") or "").rsplit("_", 1)[-1] for r in rows}
        if len(tasks) >= 4 and all(any(r.get("started_at") for r in sw.stewards_of("job", j)) for j in small):
            return rows
        await ops.sleep(sw.LOOK_EVERY_S)
    ops.abort(f"not every steward was heard start within {HEARD_WAIT_S:g} s: array {[r.get('native') for r in rows]}")
    return rows   # (abort raises)


async def SCRIPT(ops) -> str:
    await jc.connect_byo(ops)
    acts = NodeActions.from_env()
    # the user's yes to an envelope that holds all six (the array's 0.4 and the two jobs' 0.1 each, billing units)
    arr = await sw.submit(ops, command=COMMAND, walltime=WALLTIME, size={**SLICE, "array": ARRAY,
                                                                        "envelope": {"cap": ENVELOPE_CAP}})
    small = [(await sw.submit(ops, command=COMMAND, walltime=WALLTIME, size=SLICE, mark=False)).job_id
             for _ in range(2)]
    rows = await _heard_all(ops, arr.job_id, small)
    hosts = sorted({str(r.get("host")) for j in (arr.job_id, *small) for r in sw.stewards_of("job", j)
                    if r.get("host")})
    for h in hosts:
        await sw.steward_ps(ops, acts, h)
    agent = next(str(r["agent"]) for r in rows if str(r.get("native") or "").endswith(f"_{ENDED_TASK}"))
    said = await sw.end_through_steward(ops, agent)
    for j in (arr.job_id, *small):
        await sw.until_ended(ops, j)
    final = await ops.call("status", id=arr.job_id)
    s = await jc.stop(ops)
    return (f"array {arr.job_id} ({arr.native}) and jobs {small} on {hosts}; task {ENDED_TASK}'s end() said "
            f"{said.get('cancelling') or said}; the array ended {final.get('phase')!r}; stop {s.get('status')!r}")


async def array_tasks_witnessed(ctx) -> Result:
    return await sw.array_tasks_witnessed(ctx, ended_task=ENDED_TASK)


async def small_jobs_witnessed(ctx) -> Result:
    """world: every one-core job beside the array had its own steward, heard start, and its own box."""
    name = "world:steward_small_jobs_witnessed"
    graded, _native = sw.graded_job(ctx.trace)
    jobs = [b["ref"] for b in sw.boxes("job") if b.get("ref") != graded and b.get("mailbox")]
    heard = {j: [r for r in sw.stewards_of("job", j) if r.get("started_at") is not None] for j in jobs}
    ok = len(jobs) >= 2 and all(len(v) == 1 for v in heard.values())
    return Result(name, ok, f"jobs beside the array: {[(j, len(v)) for j, v in heard.items()]}")


EXTRA_INVARIANTS = [jc.submit_job_used, sw.one_process_per_node, sw.array_per_task]
WORLD_CHECKS = [array_tasks_witnessed, small_jobs_witnessed]
EXPECT_OK = ["agent_engaged", "submit_job_used", "steward_one_process_per_node", "steward_array_per_task",
             "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
