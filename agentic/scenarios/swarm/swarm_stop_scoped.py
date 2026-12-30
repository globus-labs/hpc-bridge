"""swarm_stop_scoped — only the swarm's coordinator ends its job, and its stop ends only that (swarm phase 4, vault
`Planned/Agent swarms.md` §8–§9, §13 "Phase 4"). Fake cluster, the `aurora` profile; scripted.

What it is: the user has a job of their own running, submitted from their own terminal (hpc-bridge never saw it). The
coordinator opens a 2-node shared swarm and gives a worker a node. Then the worker cancels the swarm, and the swarm's job
by its own id: each is refused with nothing ended (only the coordinator ends either). The worker gives its node back: the
job runs on. Finally the coordinator's `stop_endpoint(swarms="cancel")` ends the swarm's job (`down`), and the
scheduler's own listing still shows the user's job.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora python -m agentic run swarm_stop_scoped

GRADED: `swarm_stop_scoped`, `swarm_one_job`.

With a stop that ends the user's jobs wholesale (`qdel -u`), or a worker's cancel that ends the swarm or its job:
`swarm_stop_scoped` fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.spec import ScriptOps, script_scenario

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}


async def SCRIPT(ops: ScriptOps) -> str:
    await sc.connect(ops)
    await sc.own_job(ops)                                             # from the user's own terminal
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    a1 = await sc.assign(ops, COORD, sid, "w1")
    h1 = a1.get("handle")
    await sc.wait_up(ops, COORD, sid)
    await sc.on_node(ops, W1, h1, "hostname")
    await sc.as_agent(ops, W1, "cancel", id=sid, mode="abort")                      # a worker: refused
    job_id = str((op.get("job") or {}).get("job_id") or "")
    if job_id:
        await sc.as_agent(ops, W1, "cancel", id=job_id, mode="abort")               # nor its job, by its id: refused
    await sc.as_agent(ops, W1, "cancel", id=h1)                                     # a node given back
    await sc.as_agent(ops, COORD, "status", id=sid)                                 # the job runs on
    await sc.listing(ops, COORD)
    s = await sc.as_agent(ops, COORD, "stop_endpoint", swarms="cancel")
    for _ in range(8):
        if s.get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
        s = await sc.as_agent(ops, COORD, "stop_endpoint", swarms="cancel")
    await sc.listing(ops, COORD)                                                    # the user's job is still there
    return f"swarm {sid}: the wrong ways refused; the stop {s.get('status')!r}"


SCENARIO = script_scenario(
    name="swarm_stop_scoped",
    targets=("fake",),
    requires={**sc.REQUIRES, "min_nodes": 3},   # the user's own job on one node, the swarm's two beside it
    summary="swarm phase 4: a worker's cancels of the swarm and of its job are refused; the stop ends that job only",
    tags=["fake", "swarm", "stop", "scripted"],
    needs_compute_node=3,
    sign_in=sc.SIGN_IN,
    cleanup=sc.CLEANUP,
    script=SCRIPT,
    extra_invariants=[sc.stop_scoped, sc.one_job],
    expect_ok=["agent_engaged", "swarm_stop_scoped", "swarm_one_job"],
)
