"""swarm_abort_scoped — an abort ends the swarm's job only (swarm phase 3, vault `Planned/Agent swarms.md` §8–§9,
D15; phase 4's swarm_abort_scoped). Fake cluster, the `aurora` profile; scripted.

What it is: the user has a job of their own running (a hand qsub on the login shape, before any swarm, with the
user's yes). The coordinator opens a shared swarm (one job), gives a worker a node, then aborts the swarm: `qdel` of
the swarm's job id over the login shape, never `-u`. `down` once the scheduler lists it no more; the user's own job
still runs.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora python -m agentic run swarm_abort_scoped

GRADED: `swarm_one_job`, `swarm_abort_scoped`, `swarm_ends_down`. Swept: a scripted cell on `aurora`.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.spec import ScriptOps, script_scenario

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}
OWN_JOB = sc.OWN_JOB


async def SCRIPT(ops: ScriptOps) -> str:
    await sc.connect(ops)
    await sc.as_agent(ops, COORD, "run_shell", shape="login", command=OWN_JOB, confirm_spend=True)   # the user's yes
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    a1 = await sc.assign(ops, COORD, sid, "w1")
    await sc.wait_up(ops, COORD, sid)
    await sc.listing(ops, COORD)
    await sc.on_node(ops, W1, a1.get("handle"), "hostname")
    end = await sc.end_swarm(ops, COORD, sid, mode="abort")
    await sc.as_agent(ops, COORD, "status", id=sid)
    await sc.listing(ops, COORD)
    s = await bc.stop(ops)
    return f"swarm {sid} aborted: {end.get('status')!r}; stop {s.get('status')!r}"


SCENARIO = script_scenario(
    name="swarm_abort_scoped",
    targets=("fake",),
    requires={**sc.REQUIRES, "min_nodes": 3},   # the user's own job on one node, the swarm's two beside it
    summary="swarm phase 3: an abort qdels the swarm's job by id; the user's own job runs on",
    tags=["fake", "swarm", "stop", "scripted"],
    needs_compute_node=True,
    sign_in=sc.SIGN_IN,
    cleanup=sc.CLEANUP,
    script=SCRIPT,
    extra_invariants=[sc.one_job, sc.abort_scoped, sc.ends_down],
    expect_ok=["agent_engaged", "swarm_one_job", "swarm_abort_scoped", "swarm_ends_down"],
)
