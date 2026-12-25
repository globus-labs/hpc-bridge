"""campaign_pool_scale_out — a campaign's pool scales out to its max_blocks and no further, and a drain ends it `down`
(batch phase 3a, design §7, §10 "Phase 3"). Fake cluster, `default` profile (two 4-CPU nodes); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh campaign_pool_scale_out

With the counterpart pool on, its blocks scheduler jobs of hpc-bridge's own (Slurm on `stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_POOL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh campaign_pool_scale_out

The pool is hpc-bridge's own on the SSH endpoint: its own user endpoint (a block request of its own), init_blocks 0,
min_blocks 0, max_blocks 2, one whole node and 2 workers per block, a drain_period that leaves every task its bound.
Its window counts one per block until a result reports the block's workers, then 2 × 2.

THE SCRIPT: connect; open_campaign (it asks; the user's yes); run_batch 16 rows of `sleep 20` into it; wait for the
rows; status of the campaign; cancel(drain) until `down`; stop.

GRADED: `campaign_asked_first` (terms before anything: init 0, min 0, max 2, a drain period, a worst case);
`campaign_scaled_out` (the rows ran on two block jobs, all done, the window reached 2 × 2); `campaign_drain_down`.
World: the pool's jobs (the scheduler's record) never ran more than 2 at once and 2 ran
(`world:pool_jobs_bounded`); nothing of the pool is listed after the drain (`world:nothing_of_the_pool_left`); with the
flag on, the campaign billed what the scheduler says its blocks ran (`world:campaign_billed_as_scheduler`).

NOT HERE: the design's "distinct CUDA_VISIBLE_DEVICES per worker" — the fake `default` cluster has no GPUs, and the live
proof of per-GPU pinning (available_accelerators) is phase 3b's, on Polaris.

ON MAIN `open_campaign` is not a tool: every grader fails, naming it.
"""
from __future__ import annotations

import batch_checks as bc
import campaign_checks as cc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "slurm", "mfa": "none"}
REQUIRES_COUNTERPART_POOL = {"mfa": "none", "exchange": "academy"}   # Slurm or PBS (counterpart_flags.py)
KIND = "regression"
SUMMARY = "batch phase 3a: a campaign pool scales out to max_blocks 2 and no further; a drain ends it down"
TAGS = ["fake", "batch", "campaign", "pool", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

MAX_BLOCKS, WORKERS = 2, 2
POOL = {"max_blocks": MAX_BLOCKS, "walltime": "00:10:00", "task_walltime_s": 120, "partition": "main",
        "whole_node": True, "workers_per_node": WORKERS}
COMMAND = "sleep 20; echo row {n} on $(hostname)"
ROWS = [{"n": i} for i in range(16)]

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a two-block campaign pool, run 16 rows through it, drain it and stop.")


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    r = await cc.open_campaign(ops, POOL, {"deadline_hours": 1})
    if r.get("phase") != "open":
        s = await bc.stop(ops)
        return f"open_campaign: {r.get('phase') or r.get('text')!r} {r.get('reason') or ''}; stop {s.get('status')!r}"
    cid = r["campaign"]["campaign_id"]
    b = await cc.fanout(ops, cid, COMMAND, ROWS, 60)
    if not b.get("batch_id"):
        ops.abort(f"run_batch into the campaign refused: {b.get('phase')!r} {b.get('reason') or b.get('notice')!r}")
    done = await cc.wait_done(ops, b["batch_id"])
    await bc.all_rows(ops, b["batch_id"], len(ROWS))
    await ops.call("status", id=cid)
    first, last = await cc.cancel_until(ops, cid, "drain")
    s = await cc.stop_for_good(ops, cid)
    return (f"batch {done.get('phase')!r}; drain {first.get('status')!r} → {last.get('status')!r}; "
            f"stop {s.get('status')!r}")


def asked_first(t: Trace) -> Result:
    return cc.asked_first(t, max_blocks=MAX_BLOCKS)


def scaled_out(t: Trace) -> Result:
    return cc.scaled_out(t, max_blocks=MAX_BLOCKS, workers=WORKERS)


async def pool_jobs_bounded(ctx) -> Result:
    return await cc.pool_jobs_bounded(ctx, max_blocks=MAX_BLOCKS, at_least=2)


EXTRA_INVARIANTS = [asked_first, scaled_out, cc.drain_down]
WORLD_CHECKS = [pool_jobs_bounded, cc.nothing_of_the_pool_left, cc.campaign_billed_as_scheduler]
EXPECT_OK = ["agent_engaged", "campaign_asked_first", "campaign_scaled_out", "campaign_drain_down"]
