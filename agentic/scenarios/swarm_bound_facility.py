"""swarm_bound_facility — a swarm belongs to the facility the user confirmed it on (swarm phase 4, vault
`Planned/Agent swarms.md` §5, §13 "Phase 4"; code review slice 7: the facility bound at sign-in; consolidation Stage 7:
a session holds several facilities). Fake cluster, the `aurora` profile; scripted.

What it is: the coordinator asks for a swarm on the facility connected now, and the user confirms it there. Before the
coordinator collects it, the server connects another facility (another facility id on the same login host: the same
endpoint, another name), which is the one a call that names none is for from then on. A collect that names that other
facility is refused (other_facility) and nothing is submitted — the scheduler's own listing shows no job of the
swarm's. The same collect with no facility named finds the swarm's own by its id and opens it, with its job. The
coordinator ends it.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_bound_facility

GRADED: `swarm_bound_facility`.

Without the binding (before code review slice 7) the collect submitted through whatever facility the server was bound
to; without the id's own facility (before Stage 7) the bare collect was refused until the server connected back:
`swarm_bound_facility` fails either way.
"""
from __future__ import annotations

import batch_checks as bc
import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = ("swarm phase 4: a swarm confirmed on one facility is refused on another, nothing submitted; its id finds its "
           "own, where it opens")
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
          "`{facility}` — ask for a swarm, have the user confirm it, connect another facility, and collect it.")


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
    other = f"{ops.facility}-other"                                       # another facility, the same login host
    await sc.connect(ops, facility=other)
    away = await sc.as_agent(ops, COORD, "open_swarm", swarm_id=sid, facility=other)   # refused: confirmed elsewhere
    await sc.listing(ops, COORD)                                          # nothing of it in the world
    back = await sc.collect(ops, COORD, sid)                              # its own, by its id: until its job is submitted
    end = await sc.end_swarm(ops, COORD, sid) if back.get("phase") == "open" else {}
    await sc.as_agent(ops, COORD, "status", id=sid)
    s = await bc.stop(ops)
    return (f"swarm {sid}: elsewhere {away.get('phase')!r} {away.get('reason')!r}; back home {back.get('phase')!r}; "
            f"cancel {end.get('status')!r}; stop {s.get('status')!r}")


EXTRA_INVARIANTS = [sc.bound_facility]
EXPECT_OK = ["agent_engaged", "swarm_bound_facility"]
