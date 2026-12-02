"""swarm_abort_scoped — an abort ends the swarm's job only (swarm phase 3, vault `Planned/Agent swarms.md` §8–§9,
D15; phase 4's swarm_abort_scoped). Fake cluster, the Aurora-shaped PBS profile (phase 4); scripted.

What it is: the user has a job of their own running (a hand qsub on the login shape, before any swarm, with the
user's yes). The coordinator opens a shared swarm (one job), gives a worker a node, then aborts the swarm: `qdel` of
the swarm's job id over the login shape, never `-u`. `down` once the scheduler lists it no more; the user's own job
still runs.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_abort_scoped

GRADED: `swarm_one_job`, `swarm_abort_scoped`, `swarm_ends_down`. Kept out of the sweep until phase 4.

ON MAIN `assign_node` is not a tool and the swarm submits nothing: every grader fails.
"""
from __future__ import annotations

import batch_checks as bc
import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "pbs", "mfa": "none"}
KIND = "regression"
SUMMARY = "swarm phase 3: an abort qdels the swarm's job by id; the user's own job runs on"
TAGS = ["fake", "swarm", "stop", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}
OWN_JOB = "echo 'sleep 1200' | qsub -N user-own -l select=1 -l walltime=00:30:00"
LISTING = "echo HPCB_LISTING; qstat 2>/dev/null"

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm and abort it, leaving the user's own job running.")


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    await sc.as_agent(ops, COORD, "run_shell", shape="login", command=OWN_JOB, confirm_spend=True)   # the user's yes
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
    await sc.on_node(ops, W1, a1.get("handle"), "hostname")
    end = await sc.end_swarm(ops, COORD, sid, mode="abort")
    await sc.as_agent(ops, COORD, "status", id=sid)
    await sc.as_agent(ops, COORD, "run_shell", shape="login", command=LISTING)
    s = await bc.stop(ops)
    return f"swarm {sid} aborted: {end.get('status')!r}; stop {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.one_job, sc.abort_scoped, sc.ends_down]
EXPECT_OK = ["agent_engaged", "swarm_one_job", "swarm_abort_scoped", "swarm_ends_down"]
