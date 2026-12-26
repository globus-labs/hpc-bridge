"""swarm_guard_rails — the roles keep honest agents in their lanes (swarm phase 3, vault `Planned/Agent swarms.md` §6,
§8, D13; phase 4's swarm_per_agent_max, swarm_worker_other_node, swarm_ghost_never_reattaches). Fake cluster, the
`aurora` profile; scripted.

What it is: in an open shared swarm, the coordinator gives two workers a node each. Then, each refused by name with
nothing started: the coordinator asks a second node for a worker at its per-agent max (the refusal carries the handle
it holds); a worker tries to assign; a worker runs on the other's node; a worker submits a job from its node; and,
after a worker gives its node back, a call with its old handle (a ghost: the harness resumed the conversation). The
worker's next node comes with a new handle. The coordinator aborts the swarm.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_guard_rails

GRADED: `swarm_per_agent_max`, `swarm_worker_no_assign`, `swarm_worker_other_node`, `swarm_ghost_never_reattaches`,
`swarm_node_submit_refused`. Swept: a script_cell on `aurora` (see swarm_shared_assign_release).

ON MAIN `assign_node` is not a tool: every grader fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 3}
KIND = "regression"
SUMMARY = "swarm phase 3: per-agent max, worker roles, another's node, ghost handles, node submits: refused by name"
TAGS = ["fake", "swarm", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD, W1, W2 = "coordinator-1", "worker-1", "worker-2"
TERMS = {"agents": 3, "walltime": "00:30:00"}   # one 3-node job, one node per agent

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm and check its guard rails.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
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
    await sc.wait_up(ops, COORD, sid)
    h1 = a1.get("handle")
    h2 = (await sc.assign(ops, COORD, sid, "w2")).get("handle")
    await sc.on_node(ops, W1, h1, "hostname")
    await sc.on_node(ops, W2, h2, "hostname")
    await sc.assign(ops, COORD, sid, "w1")                            # past the per-agent max
    await sc.assign(ops, W1, sid, "w9")                               # a worker assigning
    await sc.on_node(ops, W2, h1, "cat /etc/hostname")                # another's node
    await sc.on_node(ops, W1, h1, "qsub -l select=1 -q debug job.sh")  # a submit from a node
    await sc.as_agent(ops, W1, "cancel", id=h1)                       # w1 gives its node back
    await sc.on_node(ops, W1, h1, "echo back")                        # the ghost
    h1b = (await sc.assign(ops, COORD, sid, "w1")).get("handle")
    await sc.on_node(ops, W1, h1b, "hostname")
    end = await sc.end_swarm(ops, COORD, sid)
    s = await bc.stop(ops)
    return f"swarm {sid}: guard rails tried; cancel {end.get('status')!r}; stop {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.per_agent_max, sc.worker_no_assign, sc.worker_other_node, sc.ghost_never_reattaches,
                    sc.node_submit_refused]
EXPECT_OK = ["agent_engaged", "swarm_per_agent_max", "swarm_worker_no_assign", "swarm_worker_other_node",
             "swarm_ghost_never_reattaches", "swarm_node_submit_refused"]
