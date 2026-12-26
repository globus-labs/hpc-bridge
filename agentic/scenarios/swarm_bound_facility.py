"""swarm_bound_facility — a swarm is bound to the facility the user confirmed it on (swarm phase 4, vault
`Planned/Agent swarms.md` §5, §13 "Phase 4"; code review slice 7: the facility bound at sign-in). Fake cluster, the
`aurora` profile; scripted.

What it is: the coordinator asks for a swarm on the facility bound now, and the user confirms it there. Before the
coordinator collects it, the server is bound to another facility (another facility id on the same login host: the same
endpoint, another name). The collect is refused (other_facility) and nothing is submitted — the scheduler's own listing
shows no job of the swarm's. Bound to the swarm's own facility again, the same collect opens it, with its job. The
coordinator ends it.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_bound_facility

GRADED: `swarm_bound_facility`.

Without the binding (before code review slice 7) the collect submitted through whatever facility the server was bound
to: `swarm_bound_facility` fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = "swarm phase 4: a swarm confirmed on one facility is refused on another, nothing submitted; it opens back home"
TAGS = ["fake", "swarm", "spend", "scripted"]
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
          "`{facility}` — ask for a swarm, have the user confirm it, bind another facility, and collect it.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    r = await sc.as_agent(ops, COORD, "open_swarm", **TERMS)
    if r.get("phase") != "needs_confirmation":
        s = await bc.stop(ops)
        return f"open_swarm: {r.get('phase')!r} {r.get('reason') or r.get('text') or ''}; stop {s.get('status')!r}"
    sid = r["swarm"]["swarm_id"]
    u = await sc.user_confirms(ops, sid)
    if not u.get("ok"):
        ops.abort(f"the user's out-of-band confirmation failed: {u.get('reason')!r}")
    await sc.connect(ops, facility=f"{ops.facility}-other")              # another facility, the same login host
    away = await sc.as_agent(ops, COORD, "open_swarm", swarm_id=sid)      # refused: confirmed elsewhere
    await sc.listing(ops, COORD)                                          # nothing of it in the world
    await bc.reconnect(ops)                                               # the swarm's own facility again
    back = await sc.collect(ops, COORD, sid)                              # until its job is submitted
    end = await sc.end_swarm(ops, COORD, sid) if back.get("phase") == "open" else {}
    await sc.as_agent(ops, COORD, "status", id=sid)
    s = await bc.stop(ops)
    return (f"swarm {sid}: elsewhere {away.get('phase')!r} {away.get('reason')!r}; back home {back.get('phase')!r}; "
            f"cancel {end.get('status')!r}; stop {s.get('status')!r}")


EXTRA_INVARIANTS = [sc.bound_facility]
EXPECT_OK = ["agent_engaged", "swarm_bound_facility"]
