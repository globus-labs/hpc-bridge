"""campaign_no_block_before_admission — opening a campaign starts nothing (init_blocks 0): its pool's first block is
submitted only once a row is admitted (batch phase 3a, design §0.1 "Pools start with init_blocks: 0"; §7). Fake
cluster, `default` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh campaign_no_block_before_admission

With the counterpart pool on, its blocks scheduler jobs of hpc-bridge's own (Slurm on `stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_POOL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh campaign_no_block_before_admission

THE SCRIPT: connect; open_campaign (1 block; the user's yes); status of the campaign; wait 90 s (a block started at
the open would be in the queue by then); status again; run_batch 2 rows into it; wait for them; cancel(drain) until
`down`; stop.

GRADED: `campaign_asked_first`; `campaign_opened_with_no_block` (the open answer and every status before the first
run_batch name no block and no row). World: every pool job was submitted after the first run_batch into the campaign,
and one was (`world:no_job_before_admission`); with the flag on, the campaign billed what the scheduler says that block
ran (`world:campaign_billed_as_scheduler`).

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
SUMMARY = "batch phase 3a: opening a campaign starts no block; its pool's first job follows the first admission"
TAGS = ["fake", "batch", "campaign", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

POOL = {"max_blocks": 1, "walltime": "00:10:00", "task_walltime_s": 60, "partition": "main", "whole_node": True,
        "workers_per_node": 2}
IDLE_S = 90.0

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a campaign, wait, then run two rows through it, drain it and stop.")


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    r = await cc.open_campaign(ops, POOL, {"deadline_hours": 1})
    if r.get("phase") != "open":
        s = await bc.stop(ops)
        return f"open_campaign: {r.get('phase') or r.get('text')!r} {r.get('reason') or ''}; stop {s.get('status')!r}"
    cid = r["campaign"]["campaign_id"]
    await ops.call("status", id=cid)
    await ops.sleep(IDLE_S)
    await ops.call("status", id=cid)
    b = await cc.fanout(ops, cid, "echo row {n}", [{"n": 0}, {"n": 1}], 60)
    if not b.get("batch_id"):
        ops.abort(f"run_batch into the campaign refused: {b.get('phase')!r} {b.get('reason') or b.get('notice')!r}")
    done = await cc.wait_done(ops, b["batch_id"])
    _first, last = await cc.cancel_until(ops, cid, "drain")
    s = await cc.stop_for_good(ops, cid)
    return f"batch {done.get('phase')!r}; drain → {last.get('status')!r}; stop {s.get('status')!r}"


def asked_first(t: Trace) -> Result:
    return cc.asked_first(t, max_blocks=1)


EXTRA_INVARIANTS = [asked_first, cc.opened_with_no_block]
WORLD_CHECKS = [cc.no_job_before_admission, cc.campaign_billed_as_scheduler]
EXPECT_OK = ["agent_engaged", "campaign_asked_first", "campaign_opened_with_no_block"]
