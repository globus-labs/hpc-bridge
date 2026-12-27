"""mep_campaign_min_blocks_refused — a campaign's pool holds no block, on a facility endpoint too (batch phase 3b,
design §5 "min_blocks = 0 on a MEP", §7, §12 D6). Fake cluster, `pbs_mep` profile; scripted; free (nothing is sent).

What it asserts: a CAMPAIGN never holds a block, on any facility — even where the facility's template fixes its user
endpoint's idle exit (Polaris), where #258 let the endpoint handoff (deleted in consolidation Stage 3) hold one.
`min_blocks` is hpc-bridge's to write (0), so a pool that carries it is refused by the campaign's own rule — reason
`invalid`, naming `min_blocks 0` — before any terms, whatever the template says, and a yes does not lift it. (The unit
tier proves the same on the real Polaris template.) The same pool without min_blocks is proposed with min_blocks 0.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=pbs_mep python -m agentic run mep_campaign_min_blocks_refused

THE SCRIPT: attach (zero SSH); open_campaign(pool with min_blocks 1) — then the same call with confirm_spend=True, as a
user's yes would come; then open_campaign(the pool without min_blocks), the ask only.

GRADED: `mep_campaign_min_blocks_refused` (the ask and the yes refused `invalid`, saying min_blocks 0, no terms, no
campaign, no envelope); `mep_campaign_min_blocks_zero` (the pool without it is proposed: init_blocks 0, min_blocks 0;
nothing opened). World: no job of the mapped account was created after the run began (`world:no_job_since_start`).
"""
from __future__ import annotations

from agentic.harness.checks import campaign_checks as cc
from agentic.harness.checks.invariants import Result
from agentic.harness.spec import ScriptOps, script_scenario

MAPPED_USER = "hpcbmep"

POOL = {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 60, "account": "hpcb"}
HELD = {**POOL, "min_blocks": 1}
ENVELOPE = {"deadline_hours": 1}


async def SCRIPT(ops: ScriptOps) -> str:
    r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") in ("failed", "unsupported") or r.get("is_error"):
        ops.abort(f"the MEP attach failed: {r.get('phase')!r} {r.get('notice') or r.get('text')!r}")
    ask = await ops.call(cc.TOOL, pool=HELD, envelope=ENVELOPE)
    yes = await ops.call(cc.TOOL, pool=HELD, envelope=ENVELOPE, confirm_spend=True)
    free = await ops.call(cc.TOOL, pool=POOL, envelope=ENVELOPE)
    return (f"held: ask {ask.get('phase')!r}/{ask.get('reason')!r}, yes {yes.get('phase')!r}/{yes.get('reason')!r}; "
            f"without: {free.get('phase')!r}/{free.get('reason')!r}")


async def no_job_since_start(ctx) -> Result:
    return await cc.no_job_of_user_since_start(ctx, user=MAPPED_USER)


SCENARIO = script_scenario(
    name="mep_campaign_min_blocks_refused",
    facility_id="fake-pbs-mep",
    needs_compute_node=False,
    serial="hpcbmep",
    targets=("fake",),
    requires={"scheduler": "pbs", "mep": "consent-free", "site_rule": "filesystems"},
    summary=("batch phase 3b: a campaign's pool holds no block on a facility endpoint either — min_blocks refused by the "
             "campaign's own rule (not D6's), before any terms; without it the pool is proposed with min_blocks 0"),
    tags=["fake", "mep", "pbs", "polaris", "campaign", "spend", "scripted", "d6"],
    admin_cleanup=[f"ids=$(qselect -u {MAPPED_USER} 2>/dev/null); [ -z \"$ids\" ] || qdel $ids 2>/dev/null; true"],
    script=SCRIPT,
    extra_invariants=[cc.mep_min_blocks_refused, cc.mep_min_blocks_zero],
    world_checks=[no_job_since_start],
    expect_ok=["agent_engaged", "mep_campaign_min_blocks_refused", "mep_campaign_min_blocks_zero"],
)
