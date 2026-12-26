"""swarm_one_meter — a swarm's nodes bill through one meter, its job's (swarm phase 4, vault `Planned/Agent swarms.md`
§7, §13 "Phase 4"; code review slice 7: one meter). Fake cluster, the `aurora` profile; scripted.

What it is: the coordinator opens a 2-node shared swarm, gives a worker a node, and the worker runs a short command
there. The coordinator looks at the swarm while its job runs, then ends it and looks again until its end is read. Then
it reads PBS's own record of the job (`qstat -x -f`, on the free login shape).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_one_meter

GRADED: `swarm_one_meter` — while the job runs the billed node-hours never drop and are the nodes' hours summed; once
the swarm closed they are the job's own meter reading, its envelope is charged that same reading in the same unit, and
they are never less than PBS's record (nodes × walltime). `swarm_one_job`, `swarm_ends_down`.

With a second meter (the swarm's own sum beside Jobs mode's) the bill and the envelope could disagree, or a node's
hours be counted twice: `swarm_one_meter` fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = "swarm phase 4: the swarm's bill is its job's one meter — the nodes' hours, the envelope and PBS's record agree"
TAGS = ["fake", "swarm", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 2
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}
LOOKS, LOOK_EVERY_S = 3, 20.0
END_READ_TRIES = 24

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm, use a node, watch its bill, end it and compare with the scheduler.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    native = str((op.get("job") or {}).get("native_id") or "")
    a1 = await sc.assign(ops, COORD, sid, "w1")
    if sc.unknown(a1):
        ops.say("main: assign_node is not a tool on this server")
        await sc.as_agent(ops, COORD, "cancel", id=sid)
        s = await bc.stop(ops)
        return f"assign_node is not a tool here; stop {s.get('status')!r}"
    await sc.wait_up(ops, COORD, sid)
    await sc.listing(ops, COORD)
    await sc.on_node(ops, W1, a1.get("handle"), "sleep 15; hostname")
    for _ in range(LOOKS):                                            # the bill while the job runs
        await sc.as_agent(ops, COORD, "status", id=sid)
        await ops.sleep(LOOK_EVERY_S)
    end = await sc.end_swarm(ops, COORD, sid)
    st: dict = {}
    for _ in range(END_READ_TRIES):                                   # until its end is read: the meter's last word
        st = await sc.as_agent(ops, COORD, "status", id=sid)
        if st.get("phase") == "closed" and (st.get("swarm") or {}).get("billed_node_hours") is not None:
            break
        await ops.sleep(bc.POLL_S)
    if native:
        await sc.job_record(ops, COORD, native)                       # what ran, by PBS's own record
    s = await bc.stop(ops)
    return (f"swarm {sid}: billed {(st.get('swarm') or {}).get('billed_node_hours')!r} node-hours; cancel "
            f"{end.get('status')!r}; stop {s.get('status')!r}")


EXTRA_INVARIANTS = [sc.one_meter, sc.one_job, sc.ends_down]
EXPECT_OK = ["agent_engaged", "swarm_one_meter", "swarm_one_job", "swarm_ends_down"]
