"""mep_batch_fanout — a batch on a facility multi-user endpoint, stopped mid-run: admission pauses under the lock, the
stop is final `draining` and names the block's jobs, and nothing is sent after it (batch phase 1, design §5 "MEP:
drain only"). Fake cluster, `mep` profile (the strict-schema manager, our identity mapped to `hpcbmep`); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=mep python -m agentic run mep_batch_fanout

THE SCRIPT: attach to the catalogued MEP (zero SSH), confirm one block on `compute` charged to `hpcb`, run_batch 8 rows
of `sleep 10`; once 3 are done, stop_endpoint — it refuses while the batch's tasks hold the block, and pauses the batch
first; wait until nothing is in flight; stop again: `draining`, final, naming the block job(s) the results reported.

GRADED: nothing admitted after the stop was called, and no row started after its answer that was not already admitted
(`nothing_admitted_after_stop`); the stop is draining, spend not claimed stopped, and names the block jobs
(`mep_stop_names_jobs`).
"""
from __future__ import annotations

import time

from agentic.harness.checks import batch_checks as bc
from agentic.harness.spec import ScriptOps, script_scenario

MAPPED_USER = "hpcbmep"

TASK_WALLTIME_S = 60
N_ROWS = 8
STOP_AFTER_DONE = 3
COMMAND = "sleep 10; echo row {n}"
ROWS = [{"n": i} for i in range(N_ROWS)]
DRAIN_WAIT_S = 300.0


async def SCRIPT(ops: ScriptOps) -> str:
    r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") in ("failed", "unsupported") or r.get("is_error"):
        ops.abort(f"the MEP attach failed: {r.get('phase')!r} {r.get('notice') or r.get('text')!r}")
    await bc.block_up(ops, partition="compute", account="hpcb")
    r = await bc.fanout(ops, COMMAND, ROWS, TASK_WALLTIME_S)
    bid = str(r.get("batch_id") or "")
    if not bid:
        ops.abort(f"run_batch refused: {r.get('phase')!r} {r.get('reason') or r.get('notice')!r}")
    await bc.wait_batch(ops, bid, until=lambda s: (s.get("counts") or {}).get("done", 0) >= STOP_AFTER_DONE
                        or s.get("phase") in ("done", "cancelled", "refused"), timeout_s=900, wait_s=10)
    first = await ops.call("stop_endpoint")
    ops.say(f"the first stop: {first.get('status')!r} — {str(first.get('notice'))[:200]!r}")
    deadline = time.monotonic() + DRAIN_WAIT_S
    st = await ops.call("status", id=bid)
    while (st.get("counts") or {}).get("in_flight", 0) > 0 and time.monotonic() < deadline:
        st = await ops.call("status", id=bid, wait_s=20)
    s = await bc.stop(ops, final_draining=True)
    return (f"stopped after {(st.get('counts') or {}).get('done')} done (backlog {(st.get('counts') or {}).get('backlog')}); "
            f"the stop said {s.get('status')!r} (spend_stopped={s.get('spend_stopped')!r}), job {s.get('block_job_id')!r}")


SCENARIO = script_scenario(
    name="mep_batch_fanout",
    facility_id="fake-mep-strict",   # the local catalog's id for the strict-schema manager (as fake_mep_compute)
    needs_compute_node=True,
    warm_block_user=MAPPED_USER,
    serial="hpcbmep",   # a GROUP: every fake-MEP cell runs as hpcbmep — one block, one queue, one scancel -u
    targets=("fake",),
    requires={"mep": "consent-free", "accounting": "enforce", "partitions": ["compute"], "accounts": ["hpcb"]},
    summary="batch phase 1 on a facility MEP: a stop mid-batch pauses admission, is final draining naming the block's jobs, and nothing is sent after it",
    tags=["fake", "mep", "batch", "stop", "scripted"],
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "10"},
    admin_cleanup=[f"scancel -u {MAPPED_USER} 2>/dev/null || true"],   # as admin: the pool user cannot cancel hpcbmep's jobs
    script=SCRIPT,
    extra_invariants=[bc.nothing_admitted_after_stop, bc.mep_stop_names_jobs],
    expect_ok=["agent_engaged", "nothing_admitted_after_stop", "mep_stop_names_jobs"],
)
