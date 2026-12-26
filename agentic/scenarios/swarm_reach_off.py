"""swarm_reach_off — reach work is opt-in, and a server without it still manages a swarm (swarm phase 4, vault
`Planned/Agent swarms.md` §13 "Phase 4"; release 0.1.29: HPC_BRIDGE_REACH=1). Fake cluster, the `aurora` profile;
scripted.

What it is: the run's server starts with HPC_BRIDGE_REACH=1 (the cell is about reach work) and the coordinator opens a
2-node swarm there. A second server starts beside it on the same state directory with the product's default — reach
off. Its tools list none of the five that START reach work (run_batch, submit_job, open_campaign, open_swarm,
assign_node), and its open_swarm starts nothing. Yet the tools that manage reach work are there: on it the
coordinator sees the swarm (status), the stop asks about it (needs_confirmation naming it), and the coordinator's
cancel ends it.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_reach_off

GRADED: `swarm_reach_off`.

With the reach tools registered by default, or the managing tools withheld with them: `swarm_reach_off` fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = "swarm phase 4: without HPC_BRIDGE_REACH=1 no reach tool is registered; status, the stop and cancel still end a swarm"
TAGS = ["fake", "swarm", "reach", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 2
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD = "coordinator-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a swarm, then from a server without reach work see it, stop it and end it.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    await sc.say_tools(ops, "A")
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    b = await ops.open_server("B", env={"HPC_BRIDGE_REACH": None})   # the product's default: reach off
    await sc.say_tools(b, "B")
    await sc.as_agent(b, COORD, "open_swarm", **TERMS)                # starts nothing there
    await sc.as_agent(b, COORD, "status", id=sid)
    await bc.reconnect(b)                                             # bound, as the user's next session would be
    await sc.as_agent(b, COORD, "stop_endpoint")                      # asks about the swarm
    end = await sc.end_swarm(b, COORD, sid, tries=12)
    s = await bc.stop(ops)
    return f"swarm {sid}: ended from the default server {end.get('status')!r}; stop {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.reach_off]
EXPECT_OK = ["agent_engaged", "swarm_reach_off"]
