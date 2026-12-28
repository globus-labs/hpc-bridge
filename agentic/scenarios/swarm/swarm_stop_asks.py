"""swarm_stop_asks — a stop asks first while a swarm's job can bill (swarm phase 3, vault `Planned/Agent swarms.md`
§9, D15; phase 4's swarm_stop_asks). Fake cluster, the `aurora` profile; scripted.

What it is: with a shared swarm's job running, its coordinator's `stop_endpoint()` answers needs_confirmation naming the
swarm and changes nothing; `stop_endpoint(swarms="keep")` leaves it running (`draining`, never `down`, naming it);
`stop_endpoint(swarms="cancel")` ends it (`down` once the scheduler lists it no more).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora python -m agentic run swarm_stop_asks

GRADED: `swarm_stop_asked`, `swarm_stop_keep_draining`, `swarm_stop_cancel_down`. Swept: a scripted cell on `aurora`.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.spec import ScriptOps, script_scenario

COORD = "coordinator-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}


async def SCRIPT(ops: ScriptOps) -> str:
    await sc.connect(ops)
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    await sc.assign(ops, COORD, sid, "w1")
    await sc.wait_up(ops, COORD, sid)
    await sc.as_agent(ops, COORD, "stop_endpoint")                    # no choice: it asks
    await sc.as_agent(ops, COORD, "status", id=sid)
    await sc.as_agent(ops, COORD, "stop_endpoint", swarms="keep")
    s = await sc.as_agent(ops, COORD, "stop_endpoint", swarms="cancel")
    for _ in range(6):
        if s.get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
        s = await sc.as_agent(ops, COORD, "stop_endpoint", swarms="cancel")
    return f"swarm {sid}: the stop asked; cancel {s.get('status')!r}"


SCENARIO = script_scenario(
    name="swarm_stop_asks",
    targets=("fake",),
    requires={**sc.REQUIRES, "min_nodes": 2},
    summary="swarm phase 3: a stop asks swarms=, keep drains naming it, cancel ends it down",
    tags=["fake", "swarm", "stop", "scripted"],
    needs_compute_node=True,
    sign_in=sc.SIGN_IN,
    cleanup=sc.CLEANUP,
    script=SCRIPT,
    extra_invariants=[sc.stop_asked, sc.stop_keep_draining, sc.stop_cancel_down],
    expect_ok=["agent_engaged", "swarm_stop_asked", "swarm_stop_keep_draining", "swarm_stop_cancel_down"],
)
