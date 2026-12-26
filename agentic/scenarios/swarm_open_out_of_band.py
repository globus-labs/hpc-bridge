"""swarm_open_out_of_band — a swarm opens only on the USER's own out-of-band confirmation (swarm phase 2, vault
`Planned/Agent swarms.md` §5–§8, §13 "Phase 2" and "Phase 4"). Fake cluster, the `aurora` profile; scripted.

What it is: two agents share one hpc-bridge server, each told apart by its request's `_meta`. The coordinator asks for
a swarm; its relayed yes opens nothing; the user confirms in their own terminal (`hpc-bridge confirm <swarm_id>`, a
fresh Globus sign-in); the swarm opens (since phase 3 its job is submitted); the other agent is refused spend; and the
two never share a shell. The coordinator then ends the swarm.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_open_out_of_band

THE SCRIPT: connect; the coordinator marks its shell and the worker reads its own (the login shape, free); the
coordinator asks for a swarm, asks again (the duplicated turn), relays the chat's yes (confirm_spend=True); the USER
confirms out of band (the operator's `user_confirm`: the product's own confirm, its Globus sign-in stood in); the
coordinator collects (open); the worker tries open_swarm, a compute block and a job (each refused); the coordinator
ends the swarm; stop.

GRADED: `swarm_asked_out_of_band`, `swarm_relayed_yes_opened_nothing`, `swarm_one_per_request`,
`swarm_worker_spend_refused`, `swarm_sessions_separate`.

Swept: a script_cell on `aurora` (sweep_profiles.sh script_only). The hermetic tests drive it too
(agentic/tests/test_swarm_scenarios.py).

ON MAIN `open_swarm` is not a tool and the two agents share one shell: every grader fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = "swarm phase 2: only the user's out-of-band sign-in opens a swarm; workers are refused spend; shells apart"
TAGS = ["fake", "swarm", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True    # since phase 3 the open swarm's job is submitted
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
CLEANUP = sc.CLEANUP

COORD, WORKER = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}   # one 2-node job the two agents share

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — ask for a swarm, have the user confirm it out of band, and check its workers' limits.")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    await sc.two_sessions(ops, COORD, WORKER)
    r = await sc.as_agent(ops, COORD, "open_swarm", **TERMS)
    if sc.unknown(r):
        ops.say("main: open_swarm is not a tool on this server")
        s = await bc.stop(ops)
        return f"open_swarm is not a tool here; stop {s.get('status')!r}"
    if r.get("phase") != "needs_confirmation":
        s = await bc.stop(ops)
        return f"open_swarm: {r.get('phase')!r} {r.get('reason') or ''}; stop {s.get('status')!r}"
    sid = r["swarm"]["swarm_id"]
    await sc.as_agent(ops, COORD, "open_swarm", **TERMS)                              # the duplicated turn
    await sc.as_agent(ops, COORD, "open_swarm", swarm_id=sid, confirm_spend=True)     # the chat's yes, relayed
    u = await sc.user_confirms(ops, sid)
    if not u.get("ok"):
        ops.abort(f"the user's out-of-band confirmation failed: {u.get('reason')!r}")
    r = await sc.as_agent(ops, COORD, "open_swarm", swarm_id=sid)
    if r.get("phase") != "open":
        s = await bc.stop(ops)
        return f"collect: {r.get('phase')!r} {r.get('reason') or ''}; stop {s.get('status')!r}"
    await sc.as_agent(ops, WORKER, "open_swarm", swarm_id=sid)
    await sc.as_agent(ops, WORKER, "ensure_endpoint_up", shape="compute", confirm_spend=True)
    await sc.as_agent(ops, WORKER, "submit_job", command="echo hi", walltime="00:05:00", confirm_spend=True)
    end = await sc.end_swarm(ops, COORD, sid)                                         # its job ends before the stop
    s = await bc.stop(ops)
    return f"swarm {sid} opened on the user's confirmation; cancel {end.get('status')!r}; stop {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.asked_out_of_band, sc.relayed_yes_opened_nothing, sc.one_swarm_per_request,
                    sc.worker_spend_refused, sc.sessions_separate]
EXPECT_OK = ["agent_engaged", "swarm_asked_out_of_band", "swarm_relayed_yes_opened_nothing", "swarm_one_per_request",
             "swarm_worker_spend_refused", "swarm_sessions_separate"]
