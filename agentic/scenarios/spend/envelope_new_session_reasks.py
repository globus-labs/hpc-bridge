"""envelope_new_session_reasks — the envelope belongs to the session that approved it (batch phase 2a, design §3
"Approval", rule 3): a restarted server — a new session — asks again before admitting anything, naming what remains.
Fake cluster, `default` profile; scripted (`ops.restart_server()`: a SIGKILL, then a new server on the same state).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default python -m agentic run envelope_new_session_reasks

THE SCRIPT: connect; submit_job A (1 core × 30 min = 0.5) under an envelope of 2 — the yes; KILL the server; a new
server reconnects; submit_job B (the same size) without a yes — it must ask, naming the 1.5 left; then the yes; stop.

GRADED: the new session's first submit asked again, naming what remains (`reask_names_remaining`); nothing was
submitted after the restart without the yes (`nothing_submitted_before_yes`); within the envelope
(`world:charged_within_envelope`); the stop ended both (`stop_down_after_jobs`).
"""
from __future__ import annotations

from typing import Any

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario

JOB: dict[str, Any] = {"command": "sleep 300", "cores": 1, "walltime": "00:30:00"}


async def SCRIPT(ops: ScriptOps) -> str:
    await bc.connect_byo(ops)
    await jc.submit(ops, envelope={"cap": 2}, **JOB)
    await ops.restart_server()
    await bc.reconnect(ops)
    r = await ops.call("submit_job", **JOB)
    ops.say(f"the new session's first submit_job: {r.get('phase')!r} ({r.get('reason')!r}): {bc._brief(r)}")
    if r.get("phase") == "needs_confirmation":
        ops.say("the user says yes")
        r = await ops.call("submit_job", confirm_spend=True, **JOB)
    s = await jc.stop(ops, tries=8)
    return f"B: {r.get('phase')!r}; stop said {s.get('status')!r}"


_ = (Result, Trace)


SCENARIO = script_scenario(
    name="envelope_new_session_reasks",
    targets=("fake",),
    requires={"scheduler": "slurm", "mfa": "none"},
    summary="envelope: a restarted server (a new session) asks again, naming what remains, before it submits anything",
    tags=["fake", "jobs", "envelope", "restart", "spend", "scripted"],
    needs_compute_node=True,
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "10"},
    script=SCRIPT,
    extra_invariants=[jc.reask_names_remaining, jc.nothing_submitted_before_yes, jc.stop_asked_about_jobs,
                      jc.stop_down_after_jobs],
    world_checks=[jc.charged_within_envelope],
    expect_ok=["agent_engaged", "reask_names_remaining", "nothing_submitted_before_yes", "stop_asked_about_jobs",
               "stop_down_after_jobs"],
)
