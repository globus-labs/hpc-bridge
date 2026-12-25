"""campaign_abort_with_backlog — cancel(abort) of a campaign drops its backlog, ends what is in flight, ends its pool's
user endpoint, and nothing starts the pool again (batch phase 3a, design §5 "SSH, scoped to the campaign's UEP"; spike
S5: a stray submit with a retired config revived a user endpoint and a block in 18 s). Fake cluster, `default` profile;
scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh campaign_abort_with_backlog

With the counterpart pool on, its blocks scheduler jobs of hpc-bridge's own (Slurm on `stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_POOL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh campaign_abort_with_backlog

THE SCRIPT: connect; open_campaign (2 blocks × 2 workers; the user's yes); run_batch 20 rows of `sleep 300`; once 2 rows
have started on the pool, cancel(abort), again until `down`; then watch 3 minutes (`HPCB_WATCHED`); read every row; stop.

GRADED: `campaign_asked_first`; `campaign_abort_drops_backlog` (the first abort drops the backlog with rows in flight,
a later one answers down, every row ended, no admission after the abort). World: no job of the pool submitted after the
abort (`world:no_pool_job_after_abort`); the pool's user endpoint is gone and its manager logged the exit with no start
after it (`world:uep_exit_logged`). With the flag on there is no user endpoint: every block is over in the scheduler and
in the ledger (`world:pool_blocks_ended`), and the campaign billed what the scheduler says they ran
(`world:campaign_billed_as_scheduler`).

ON MAIN `open_campaign` is not a tool: every grader fails, naming it.
"""
from __future__ import annotations

import time

import batch_checks as bc
import campaign_checks as cc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "slurm", "mfa": "none"}
REQUIRES_COUNTERPART_POOL = {"mfa": "none", "exchange": "academy"}   # Slurm or PBS (counterpart_flags.py)
KIND = "regression"
SUMMARY = ("batch phase 3a: aborting a campaign drops its backlog, ends its pool's user endpoint, and nothing restarts "
           "the pool for 3 minutes")
TAGS = ["fake", "batch", "campaign", "cancel", "stop", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

MAX_BLOCKS = 2
POOL = {"max_blocks": MAX_BLOCKS, "walltime": "00:15:00", "task_walltime_s": 400, "partition": "main",
        "whole_node": True, "workers_per_node": 2}
N_ROWS = 20
COMMAND = "sleep 300; echo row {n}"
ROWS = [{"n": i} for i in range(N_ROWS)]
WATCH_S = 180.0

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a campaign pool, run 20 long rows through it, abort it once two run, and stop.")


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    r = await cc.open_campaign(ops, POOL, {"deadline_hours": 1})
    if r.get("phase") != "open":
        s = await bc.stop(ops)
        return f"open_campaign: {r.get('phase') or r.get('text')!r} {r.get('reason') or ''}; stop {s.get('status')!r}"
    cid = r["campaign"]["campaign_id"]
    b = await cc.fanout(ops, cid, COMMAND, ROWS, 400)
    if not b.get("batch_id"):
        ops.abort(f"run_batch into the campaign refused: {b.get('phase')!r} {b.get('reason') or b.get('notice')!r}")
    await cc.wait_started(ops, str(b.get("results_dir")), 2)
    ops.say(f"HPCB_ABORT_AT {time.time():.0f}")
    first, last = await cc.cancel_until(ops, cid, "abort")
    t0 = time.monotonic()
    await ops.sleep(WATCH_S)
    ops.say(f"HPCB_WATCHED {time.monotonic() - t0:.0f}")
    await ops.call("status", id=cid)
    await bc.all_rows(ops, b["batch_id"], N_ROWS)
    s = await bc.stop(ops)
    await cc.wait_billed(ops, cid)
    return (f"abort {first.get('status')!r} (dropped {first.get('backlog_dropped')}) → {last.get('status')!r}; "
            f"stop {s.get('status')!r}")


def asked_first(t: Trace) -> Result:
    return cc.asked_first(t, max_blocks=MAX_BLOCKS)


def abort_drops_backlog(t: Trace) -> Result:
    return cc.abort_drops_backlog(t, rows=N_ROWS)


async def no_pool_job_after_abort(ctx) -> Result:
    return await cc.no_pool_job_after_abort(ctx, watched_s=WATCH_S)


EXTRA_INVARIANTS = [asked_first, abort_drops_backlog]
WORLD_CHECKS = [no_pool_job_after_abort, cc.uep_exit_logged, cc.campaign_billed_as_scheduler]
EXPECT_OK = ["agent_engaged", "campaign_asked_first", "campaign_abort_drops_backlog"]
