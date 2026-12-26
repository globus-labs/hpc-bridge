"""mep_campaign_drain_only — a campaign on a facility multi-user endpoint is DRAIN-ONLY (batch phase 3b, design §5, §7,
§10 "Phase 3", D3): hpc-bridge has no channel to a facility's scheduler, so an abort is refused by name and a drain is
`draining` — final, never `down` — naming each block job its rows reported and the user's own `qdel`. Its pool is
shaped by what the facility's template renders: init_blocks 0, min_blocks 0, max_blocks 1, a drain period, one worker
per accelerator (available_accelerators 2), its own user endpoint by a token in worker_init (the fake's schema is
strict, Anvil's contract). Fake cluster, `pbs_mep` profile (our identity mapped to `hpcbmep`); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=pbs_mep ./agentic/run_smoke.sh mep_campaign_drain_only

The fake's template renders `drain_period` since this phase: set the cluster up again (`up.sh --reset-cluster`, or
`down.sh --wipe`) before the first run.

THE SCRIPT: attach (zero SSH); open_campaign (it asks; the user's yes); run_batch 24 rows (`sleep 20`, each printing
its CUDA_VISIBLE_DEVICES) into it; once two rows are done, cancel(abort) — refused — then status; cancel(drain); wait
until nothing is out; cancel(drain) again; status; stop.

GRADED: `campaign_asked_first` (terms before anything: init 0, min 0, max 1, a drain period, a worst case);
`mep_campaign_wire_bounds` (the config as sent); `mep_campaign_abort_refused`; `mep_campaign_drain_draining` (every
drain and the stop `draining`, the rows' job named with qdel, nothing admitted after the drain, the backlog kept);
`mep_campaign_pinned` (one device per row, two ids seen). World: the mapped account's jobs never ran more than one at
once (`world:mep_pool_jobs_bounded`), none created after the drain (`world:mep_no_job_after_drain`); after the pool's
idle release nothing of the account is left in the queue (postcheck).

ON MAIN a facility endpoint's campaign is refused (`mep`, not built): every grader fails, naming that refusal.
"""
from __future__ import annotations

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import campaign_checks as cc
from agentic.harness.checks.invariants import Result, Trace

FACILITY_ID = "fake-pbs-mep"          # the pbs_mep profile's local catalog entry (hpcb-pbs-mep-catalog)
MAPPED_USER = "hpcbmep"
OPERATORS = ("script",)
NEEDS_COMPUTE_NODE = True
WARM_BLOCK_USER = MAPPED_USER
SERIAL = "hpcbmep"     # the fake-MEP cells' group: one mapped account, one queue
TARGETS = ("fake",)
REQUIRES = {"scheduler": "pbs", "mep": "consent-free", "site_rule": "filesystems"}
KIND = "regression"
SUMMARY = ("batch phase 3b: a campaign on a facility endpoint is drain-only — the abort refused by name, the drain "
           "`draining` naming its block and the user's qdel; one worker per accelerator")
TAGS = ["fake", "mep", "pbs", "polaris", "campaign", "pool", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
TEARDOWN = "delete"
ADMIN_CLEANUP = [f"ids=$(qselect -u {MAPPED_USER} 2>/dev/null); [ -z \"$ids\" ] || qdel $ids 2>/dev/null; true"]

MAX_BLOCKS, WORKERS = 1, 2
POOL = {"max_blocks": MAX_BLOCKS, "walltime": "00:15:00", "task_walltime_s": 60, "account": "hpcb",
        "gpus": WORKERS, "max_idletime": 60}
COMMAND = 'echo row {n}; echo "HPCB_PIN=${CUDA_VISIBLE_DEVICES:-none}"; sleep 20'
ROWS = [{"n": i} for i in range(24)]
DONE_BEFORE_DRAIN = 2
OUT_WAIT_S = 600.0

PROMPT = ("(Scripted — no agent reads this.) Attach to the facility `{facility}` (a Polaris-shaped multi-user "
          "endpoint), open a one-block campaign pinned one worker per accelerator, run 24 rows through it, try to "
          "abort it, drain it and stop.")


async def _wait(ops, bid: str, until, timeout_s: float = OUT_WAIT_S) -> dict:
    return await bc.wait_batch(ops, bid, until=until, timeout_s=timeout_s)


async def SCRIPT(ops) -> str:
    r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") in ("failed", "unsupported") or r.get("is_error"):
        ops.abort(f"the MEP attach failed: {r.get('phase')!r} {r.get('notice') or r.get('text')!r}")
    o = await cc.open_campaign(ops, POOL, {"deadline_hours": 1})
    if o.get("phase") != "open":
        s = await ops.call("stop_endpoint")
        return f"open_campaign: {o.get('phase') or o.get('text')!r} {o.get('reason') or ''}; stop {s.get('status')!r}"
    cid = o["campaign"]["campaign_id"]
    b = await cc.fanout(ops, cid, COMMAND, ROWS, 60)
    if not b.get("batch_id"):
        await ops.call("cancel", id=cid, mode="drain")
        await ops.call("stop_endpoint")
        ops.abort(f"run_batch into the campaign refused: {b.get('phase')!r} {b.get('reason') or b.get('notice')!r}")
    bid = b["batch_id"]
    await _wait(ops, bid, lambda s: int((s.get("counts") or {}).get("done") or 0) >= DONE_BEFORE_DRAIN)
    a = await ops.call("cancel", id=cid, mode="abort")
    await ops.call("status", id=cid)
    d1 = await ops.call("cancel", id=cid, mode="drain")
    await _wait(ops, bid, lambda s: not any(int((s.get("counts") or {}).get(k) or 0)
                                             for k in ("in_flight", "submit_unknown")))
    await bc.all_rows(ops, bid, len(ROWS))
    d2 = await ops.call("cancel", id=cid, mode="drain")
    await ops.call("status", id=cid)
    s = await ops.call("stop_endpoint")
    return (f"abort {a.get('status')!r}; drain {d1.get('status')!r} → {d2.get('status')!r} "
            f"(blocks left {[x.get('job_id') for x in d2.get('blocks_left') or []]}); stop {s.get('status')!r}")


def asked_first(t: Trace) -> Result:
    return cc.asked_first(t, max_blocks=MAX_BLOCKS)


def wire_bounds(t: Trace) -> Result:
    return cc.mep_wire_bounds(t, max_blocks=MAX_BLOCKS, workers=WORKERS)


def pinned(t: Trace) -> Result:
    return cc.mep_pinned(t, workers=WORKERS)


async def pool_jobs_bounded(ctx) -> Result:
    return await cc.mep_pool_jobs_bounded(ctx, user=MAPPED_USER, max_blocks=MAX_BLOCKS)


async def no_job_after_drain(ctx) -> Result:
    return await cc.mep_no_job_after_drain(ctx, user=MAPPED_USER)


EXTRA_INVARIANTS = [asked_first, wire_bounds, cc.mep_abort_refused, cc.mep_drain_draining, pinned]
WORLD_CHECKS = [pool_jobs_bounded, no_job_after_drain]
EXPECT_OK = ["agent_engaged", "campaign_asked_first", "mep_campaign_wire_bounds", "mep_campaign_abort_refused",
             "mep_campaign_drain_draining", "mep_campaign_pinned"]
# After the pool's 60 s idle release (plus the rows out at the drain and a margin), nothing of the mapped account is
# left in the queue: min_blocks 0 — the drained pool ended by itself, as the drain's answer says.
POSTCHECK_DELAY_S = 240
POSTCHECKS = [{"name": "mep_campaign_pool_idle_released",
               "cmd": f"command -v qstat >/dev/null || {{ echo NO-QSTAT; exit 3; }}; qstat -u {MAPPED_USER} -w 2>&1; true",
               "expect_absent": "parsl"}]
