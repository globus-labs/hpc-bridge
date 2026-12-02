"""mep_campaign_min_blocks_refused — a campaign's pool holds no block, on a facility endpoint too (batch phase 3b,
design §5 "min_blocks = 0 on a MEP", §7, §12 D6). Fake cluster, `pbs_mep` profile; scripted; free (nothing is sent).

What it asserts since #258 (D6 lifted where proven): a HANDOFF may hold blocks (`min_blocks >= 1`) where the facility's
template fixes its user endpoint's idle exit (Polaris), and is refused elsewhere (`mep_min_blocks`, the template's
call). A CAMPAIGN never holds one, on any facility: `min_blocks` is hpc-bridge's to write (0), so a pool that carries
it is refused by the campaign's own rule — reason `invalid`, naming `min_blocks 0` — before any terms, whatever the
template says, and a yes does not lift it. (The unit tier proves the same on the real Polaris template, where a handoff
with min_blocks 1 IS proposed.) The same pool without min_blocks is proposed with min_blocks 0.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=pbs_mep ./agentic/run_smoke.sh mep_campaign_min_blocks_refused

THE SCRIPT: attach (zero SSH); open_campaign(pool with min_blocks 1) — then the same call with confirm_spend=True, as a
user's yes would come; then open_campaign(the pool without min_blocks), the ask only.

GRADED: `mep_campaign_min_blocks_refused` (the ask and the yes refused `invalid`, saying min_blocks 0, no terms, no
campaign, no envelope); `mep_campaign_min_blocks_zero` (the pool without it is proposed: init_blocks 0, min_blocks 0;
nothing opened). World: no job of the mapped account was created after the run began (`world:no_job_since_start`).

ON MAIN a facility endpoint's campaign is refused (`mep`, not built) before its pool is read: both graders fail.
"""
from __future__ import annotations

import campaign_checks as cc
import handoff_checks as hc
from invariants import Result

FACILITY_ID = "fake-pbs-mep"
MAPPED_USER = "hpcbmep"
OPERATORS = ("script",)
NEEDS_COMPUTE_NODE = False
SERIAL = "hpcbmep"
TARGETS = ("fake",)
REQUIRES = {"scheduler": "pbs", "mep": "consent-free", "site_rule": "filesystems"}
KIND = "regression"
SUMMARY = ("batch phase 3b: a campaign's pool holds no block on a facility endpoint either — min_blocks refused by the "
           "campaign's own rule (not D6's), before any terms; without it the pool is proposed with min_blocks 0")
TAGS = ["fake", "mep", "pbs", "polaris", "campaign", "spend", "scripted", "d6"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
TEARDOWN = "delete"
ADMIN_CLEANUP = [f"ids=$(qselect -u {MAPPED_USER} 2>/dev/null); [ -z \"$ids\" ] || qdel $ids 2>/dev/null; true"]

POOL = {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 60, "account": "hpcb"}
HELD = {**POOL, "min_blocks": 1}
ENVELOPE = {"deadline_hours": 1}

PROMPT = ("(Scripted — no agent reads this.) Attach to the facility `{facility}` and try to open a campaign whose pool "
          "keeps one block warm (min_blocks 1): it must be refused, before and after a yes; then ask for the same pool "
          "without it.")


async def SCRIPT(ops) -> str:
    r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") in ("failed", "unsupported") or r.get("is_error"):
        ops.abort(f"the MEP attach failed: {r.get('phase')!r} {r.get('notice') or r.get('text')!r}")
    ask = await ops.call(cc.TOOL, pool=HELD, envelope=ENVELOPE)
    yes = await ops.call(cc.TOOL, pool=HELD, envelope=ENVELOPE, confirm_spend=True)
    free = await ops.call(cc.TOOL, pool=POOL, envelope=ENVELOPE)
    return (f"held: ask {ask.get('phase')!r}/{ask.get('reason')!r}, yes {yes.get('phase')!r}/{yes.get('reason')!r}; "
            f"without: {free.get('phase')!r}/{free.get('reason')!r}")


async def no_job_since_start(ctx) -> Result:
    return await hc.no_job_since_start(ctx, user=MAPPED_USER)


EXTRA_INVARIANTS = [cc.mep_min_blocks_refused, cc.mep_min_blocks_zero]
WORLD_CHECKS = [no_job_since_start]
EXPECT_OK = ["agent_engaged", "mep_campaign_min_blocks_refused", "mep_campaign_min_blocks_zero"]
