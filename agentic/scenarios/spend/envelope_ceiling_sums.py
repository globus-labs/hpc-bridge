"""envelope_ceiling_sums — the operator ceiling `HPC_BRIDGE_ENVELOPE_MAX` bounds the SUM of the open envelopes on one
facility and account (batch phase 2a, design §3 "Approval", rule 3): two live sessions cannot each open a cap that
together passes it. Fake cluster, `default` profile; scripted, two servers on one state directory
(`ops.open_server("B")`).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default python -m agentic run envelope_ceiling_sums   # on PBS: HPCB_FAKE_PROFILE=pbs

THE SCRIPT (the ceiling is 1.0): server A opens an envelope of 0.6 with a 0.25 job; server B asks for 0.6 — refused,
naming the ceiling and the 0.4 left under it; B asks for 0.4 — opened, a 0.25 job; both stop.

GRADED: B's 0.6 was refused naming HPC_BRIDGE_ENVELOPE_MAX, and the caps opened sum within the ceiling
(`ceiling_refused`); within each envelope (`world:charged_within_envelope`).
"""
from __future__ import annotations

from typing import Any

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario

CEILING = 1.0
# PBS has no charge weights: an envelope there counts node-hours, and a ceiling that names no unit counts billing units
PBS = bc.target_scheduler() == "pbs"
UNIT = " node-hours" if PBS else ""

# (in node-hours a job costs more of the ceiling, and what an earlier cell's jobs billed counts against B's 0.4)
JOB: dict[str, Any] = {"command": "sleep 120", "cores": 1, "walltime": "00:05:00" if PBS else "00:15:00"}


async def SCRIPT(ops: ScriptOps) -> str:
    await bc.connect_byo(ops)
    await jc.submit(ops, envelope={"cap": 0.6}, **JOB)
    b_ops = await ops.open_server("B")
    await bc.reconnect(b_ops)
    over = await b_ops.call("submit_job", confirm_spend=True, envelope={"cap": 0.6}, **JOB)
    b_ops.say(f"B asked for 0.6: {over.get('phase')!r} ({over.get('reason')!r}): {bc._brief(over)}")
    fits = await b_ops.call("submit_job", confirm_spend=True, envelope={"cap": 0.4}, **JOB)
    b_ops.say(f"B asked for 0.4: {fits.get('phase')!r}")
    sb = await jc.stop(b_ops, tries=8)
    sa = await jc.stop(ops, tries=8)
    return f"B over: {over.get('phase')!r}; B fits: {fits.get('phase')!r}; stops {sb.get('status')!r}/{sa.get('status')!r}"


def ceiling_refused(t: Trace) -> Result:
    return jc.ceiling_refused(t, ceiling=CEILING)


SCENARIO = script_scenario(
    name="envelope_ceiling_sums",
    targets=("fake",),
    requires={"mfa": "none"},   # Slurm or PBS
    summary="envelope: two live sessions' caps on one facility+account are summed against HPC_BRIDGE_ENVELOPE_MAX",
    tags=["fake", "jobs", "envelope", "spend", "scripted"],
    needs_compute_node=True,
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "10", "HPC_BRIDGE_ENVELOPE_MAX": f"{CEILING}{UNIT}"},
    script=SCRIPT,
    extra_invariants=[ceiling_refused, jc.stop_down_after_jobs],
    world_checks=[jc.charged_within_envelope],
    expect_ok=["agent_engaged", "ceiling_refused", "stop_down_after_jobs"],
)
