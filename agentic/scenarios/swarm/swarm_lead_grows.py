"""swarm_lead_grows — an agent manages the swarm for its coordinator and adds nodes to it, all on the user's one yes
(Wave 3C-2c, vault `Planned/Agent swarms.md` D8). Fake cluster, the `aurora` profile; scripted.

What it is: the coordinator opens a swarm of one node that may grow to two nodes at once and two jobs in all, which the
user confirms once. It names a lead; an agent claims that role, and a second agent's claim is refused. The lead asks for
more nodes than were confirmed (refused), adds one node (a second job), and gives both nodes to workers. It ends the
second job: the first one's worker goes on. It then asks for a third job (refused) and tries what a lead may not do: end
the last job, end the swarm, stop or tear down the endpoint, move a file, name a lead of its own. A worker tries the
stops too. The coordinator takes the role back, after which the lead changes nothing, and ends the swarm.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora python -m agentic run swarm_lead_grows

GRADED: `swarm_lead_grows`, `swarm_ends_down`.

With limits that are checked only before the submit, a lead that can end the swarm, or a stop that ends a swarm for
whoever asks: `swarm_lead_grows` fails.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.spec import ScriptOps, script_scenario

COORD, LEAD, W1, W2 = "coordinator-1", "lead-1", "worker-1", "worker-2"
TERMS = {"agents": 1, "walltime": "00:20:00", "max_nodes": 2, "max_jobs": 2}


async def SCRIPT(ops: ScriptOps) -> str:
    await sc.connect(ops)
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid, first = op["swarm"]["swarm_id"], str((op.get("job") or {}).get("job_id") or "")

    async def change(agent: str, **args) -> dict:
        return await sc.as_agent(ops, agent, "open_swarm", swarm_id=sid, **args)

    handle = (await change(COORD, delegate="node-lead")).get("lead_handle")
    await change(LEAD, lead=handle)
    await change(W2, lead=handle)                                                   # claimed already: refused
    await sc.wait_up(ops, LEAD, sid)
    await change(LEAD, add_nodes=2)                                                 # three nodes at once: refused
    added = str(((await change(LEAD, add_nodes=1)).get("job") or {}).get("job_id") or "")
    await sc.wait_up(ops, LEAD, sid)
    await sc.listing(ops, COORD)                                                    # both jobs run
    h1 = (await sc.assign(ops, LEAD, sid, "w1")).get("handle")
    h2 = (await sc.assign(ops, LEAD, sid, "w2")).get("handle")
    await sc.on_node(ops, W1, h1, "hostname")
    await sc.on_node(ops, W2, h2, "hostname")
    await sc.as_agent(ops, LEAD, "status", id=sid)                                  # a node of each job held
    end: dict = {}
    for _ in range(8):
        end = await sc.as_agent(ops, LEAD, "cancel", id=added, mode="abort")        # one job alone
        if end.get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
    await change(LEAD, add_nodes=1)                                                 # a third job: refused
    await sc.on_node(ops, W1, h1, "hostname")                                       # the first job's worker goes on
    await sc.as_agent(ops, LEAD, "cancel", id=first, mode="abort")                  # the last job: refused
    await sc.as_agent(ops, LEAD, "cancel", id=sid, mode="abort")
    for agent in (LEAD, W1):
        for tool in ("stop_endpoint", "teardown_endpoint"):
            await sc.as_agent(ops, agent, tool, swarms="cancel")
    await sc.as_agent(ops, LEAD, "transfer_file", direction="get", local_path="none", remote_path="none")
    await change(LEAD, delegate="deputy")
    await change(COORD, delegate="")                                                # the role taken back
    await change(LEAD, add_nodes=1)
    await sc.as_agent(ops, LEAD, "assign_node", swarm_id=sid, worker="w3")
    await sc.as_agent(ops, COORD, "status", id=sid)
    await sc.listing(ops, COORD)                                                    # the first job runs on
    done = await sc.end_swarm(ops, COORD, sid)
    s = await bc.stop(ops)
    return (f"swarm {sid}: a lead added a job and ended it ({end.get('status')!r}); cancel {done.get('status')!r}; "
            f"stop {s.get('status')!r}")


SCENARIO = script_scenario(
    name="swarm_lead_grows",
    targets=("fake",),
    requires={**sc.REQUIRES, "min_nodes": 2},
    summary="a swarm's lead adds and ends a job within the user's one yes, and is refused all that is not its part",
    tags=["fake", "swarm", "spend", "stop", "scripted"],
    needs_compute_node=2,
    sign_in=sc.SIGN_IN,
    cleanup=sc.CLEANUP,
    script=SCRIPT,
    extra_invariants=[sc.lead_grows, sc.ends_down],
    expect_ok=["agent_engaged", "swarm_lead_grows", "swarm_ends_down"],
)
