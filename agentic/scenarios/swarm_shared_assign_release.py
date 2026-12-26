"""swarm_shared_assign_release — one shared job, nodes given out as handles, one given back and given again (swarm
phase 3, vault `Planned/Agent swarms.md` §4, §6, §8, §13 "Phase 3" and "Phase 4"). Fake cluster, the `aurora`
profile; scripted.

What it is: the coordinator opens a 3-node shared swarm (the user confirms out of band); ONE job is submitted for it,
and the scheduler's own listing shows one. Once its nodes are up, the coordinator gives three workers a node each
(`assign_node` → a handle); each runs on its own node (`run_shell(node=…)`). One worker gives its node back
(`cancel("hnd-…")`): the node is free and still billed. A fourth worker gets the one free node — that one — and finds
none of the first worker's session. The coordinator aborts the swarm.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_shared_assign_release

GRADED: `swarm_one_job`, `swarm_handles_scoped`, `swarm_release_free_billed`, `swarm_reassign_fresh`,
`swarm_ends_down`.

It runs on the `aurora` profile (three PBS nodes, Academy's exchange server for the cell), the user's confirmation
through the sign-in stand-in (SIGN_IN), each agent's `_meta` sent as its request's own — a script_cell of the sweep's
script-only pass (sweep_profiles.sh). The hermetic tests drive it too (agentic/tests/test_swarm_phase3_scenarios.py).

ON MAIN `assign_node` is not a tool and the open swarm submits nothing: every grader fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 3}
KIND = "regression"
SUMMARY = "swarm phase 3: one shared job; nodes as handles; a node given back is free and billed, then given fresh"
TAGS = ["fake", "swarm", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD, W1, W2, W3, W4 = "coordinator-1", "worker-1", "worker-2", "worker-3", "worker-4"
TERMS = {"agents": 3, "walltime": "00:30:00"}   # one 3-node job the agents share
READ = "echo HPCB_SEEN=${HPCB_MARK:-none}"

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm, give its nodes to workers, give one back and give it again.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    first = await sc.assign(ops, COORD, sid, "w1")
    if sc.unknown(first):
        ops.say("main: assign_node is not a tool on this server")
        await sc.as_agent(ops, COORD, "cancel", id=sid)
        s = await bc.stop(ops)
        return f"assign_node is not a tool here; stop {s.get('status')!r}"
    await sc.wait_up(ops, COORD, sid)
    await sc.listing(ops, COORD)                                       # the world's count of the swarm's jobs
    hs = {W1: first.get("handle")}
    hs[W2] = (await sc.assign(ops, COORD, sid, "w2")).get("handle")
    hs[W3] = (await sc.assign(ops, COORD, sid, "w3")).get("handle")
    for agent, h in hs.items():
        await sc.on_node(ops, agent, h, f"export HPCB_MARK={agent}; hostname; {READ}")
    await sc.as_agent(ops, COORD, "status", id=sid)
    await sc.as_agent(ops, W1, "cancel", id=hs[W1])                   # w1 gives its node back
    await sc.as_agent(ops, COORD, "status", id=sid)
    h4 = (await sc.assign(ops, COORD, sid, "w4")).get("handle")       # the only free node: w1's
    await sc.on_node(ops, W4, h4, f"{READ}; pwd")
    await sc.as_agent(ops, COORD, "status", id=sid)
    end = await sc.end_swarm(ops, COORD, sid)
    await sc.as_agent(ops, COORD, "status", id=sid)
    s = await bc.stop(ops)
    return (f"swarm {sid}: 3 nodes, one given back and given again; cancel {end.get('status')!r}; "
            f"stop {s.get('status')!r}")


EXTRA_INVARIANTS = [sc.one_job, sc.handles_scoped, sc.release_free_billed, sc.reassign_fresh, sc.ends_down]
EXPECT_OK = ["agent_engaged", "swarm_one_job", "swarm_handles_scoped", "swarm_release_free_billed",
             "swarm_reassign_fresh", "swarm_ends_down"]
