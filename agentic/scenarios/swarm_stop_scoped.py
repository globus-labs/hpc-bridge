"""swarm_stop_scoped — only the swarm's own stop ends its job, and the stop ends only that (swarm phase 4, vault
`Planned/Agent swarms.md` §8–§9, §13 "Phase 4"). Fake cluster, the `aurora` profile; scripted.

What it is: the user has a job of their own running, submitted from their own terminal (hpc-bridge never saw it). The
coordinator opens a 2-node shared swarm and gives a worker a node. Then, each refused with nothing ended: the worker
cancels the swarm (only its coordinator ends it), and the coordinator cancels the swarm's job through Jobs mode (a
swarm's job is ended by its swarm, never as a job). The worker gives its node back: the job runs on. Finally
`stop_endpoint(swarms="cancel")` ends the swarm's job (`down`), and the scheduler's own listing still shows the user's
job.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_stop_scoped

GRADED: `swarm_stop_scoped`, `swarm_one_job`.

With a stop that ends the user's jobs wholesale (`qdel -u`), or a cancel that ends the swarm's job from a worker or as a
plain job: `swarm_stop_scoped` fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 3}   # the user's own job on one node, the swarm's two beside it
KIND = "regression"
SUMMARY = "swarm phase 4: a worker's cancel and a Jobs-mode cancel are refused; the stop ends the swarm's job only"
TAGS = ["fake", "swarm", "stop", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 3
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm beside the user's own job, try to end it the wrong ways, then stop it.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    await sc.own_job(ops)                                             # from the user's own terminal
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    a1 = await sc.assign(ops, COORD, sid, "w1")
    if sc.unknown(a1):
        ops.say("main: assign_node is not a tool on this server")
        await sc.as_agent(ops, COORD, "cancel", id=sid)
        s = await bc.stop(ops)
        return f"assign_node is not a tool here; stop {s.get('status')!r}"
    h1 = a1.get("handle")
    await sc.wait_up(ops, COORD, sid)
    await sc.on_node(ops, W1, h1, "hostname")
    await sc.as_agent(ops, W1, "cancel", id=sid, mode="abort")                      # a worker: refused
    job_id = str((op.get("job") or {}).get("job_id") or "")
    if job_id:
        await sc.as_agent(ops, COORD, "cancel", id=job_id, mode="abort")            # as a plain job: refused
    await sc.as_agent(ops, W1, "cancel", id=h1)                                     # a node given back
    await sc.as_agent(ops, COORD, "status", id=sid)                                 # the job runs on
    await sc.listing(ops, COORD)
    s = await ops.call("stop_endpoint", swarms="cancel")
    for _ in range(8):
        if s.get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
        s = await ops.call("stop_endpoint", swarms="cancel")
    await sc.listing(ops, COORD)                                                    # the user's job is still there
    return f"swarm {sid}: the wrong ways refused; the stop {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.stop_scoped, sc.one_job]
EXPECT_OK = ["agent_engaged", "swarm_stop_scoped", "swarm_one_job"]
