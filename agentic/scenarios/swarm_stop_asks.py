"""swarm_stop_asks — a stop asks first while a swarm's job can bill (swarm phase 3, vault `Planned/Agent swarms.md`
§9, D15; phase 4's swarm_stop_asks). Fake cluster, the `aurora` profile; scripted.

What it is: with a shared swarm's job running, `stop_endpoint()` answers needs_confirmation naming the swarm and
changes nothing; `stop_endpoint(swarms="keep")` leaves it running (`draining`, never `down`, naming it);
`stop_endpoint(swarms="cancel")` ends it (`down` once the scheduler lists it no more).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_stop_asks

GRADED: `swarm_stop_asked`, `swarm_stop_keep_draining`, `swarm_stop_cancel_down`. Swept: a script_cell on `aurora`.

ON MAIN `assign_node` is not a tool and the swarm submits nothing: every grader fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = "swarm phase 3: a stop asks swarms=, keep drains naming it, cancel ends it down"
TAGS = ["fake", "swarm", "stop", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm, then stop the endpoint: it asks first.")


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
    await ops.call("stop_endpoint")                                   # no choice: it asks
    await sc.as_agent(ops, COORD, "status", id=sid)
    await ops.call("stop_endpoint", swarms="keep")
    s = await ops.call("stop_endpoint", swarms="cancel")
    for _ in range(6):
        if s.get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
        s = await ops.call("stop_endpoint", swarms="cancel")
    return f"swarm {sid}: the stop asked; cancel {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.stop_asked, sc.stop_keep_draining, sc.stop_cancel_down]
EXPECT_OK = ["agent_engaged", "swarm_stop_asked", "swarm_stop_keep_draining", "swarm_stop_cancel_down"]
