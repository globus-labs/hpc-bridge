"""site_backstop_grptresmins — the honest limit and the site's backstop (batch phase 2a, design §3 "The honest limit",
§10): the envelope binds only what hpc-bridge starts, so the terms say "site backstop: none" unless the user names
one. Here the user names a Slurm `GrpTRESMins` on their association; the site's limit holds the job PENDING
(`AssocGrpCPUMinutesLimit`) and it never bills — and hpc-bridge reports that in the scheduler's own words. Fake
cluster, `site` profile (enforced accounting: limits on); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=site python -m agentic run site_backstop_grptresmins

`admin_setup` gives the pool user's `hpcb` association GrpTRESMins=cpu=1 (one CPU-minute: any 1-core 10-minute job is
over it); `admin_cleanup` lifts it and cancels what is left.

THE SCRIPT: connect; submit_job(account="hpcb", partition="compute", cores=1, walltime="00:10:00",
envelope={cap: 1, site_backstop: "GrpTRESMins cpu=1 on hpcb"}) — asked, then the yes; status(job) until the scheduler
says why it waits; cancel(job) until `down`; stop.

GRADED: the terms name the backstop the user gave (`terms_name_backstop`); a status reported the job PENDING under
AssocGrp…Minutes, charged 0 (`pending_under_backstop`); cancel answered `down` (`cancel_down`); sacct says it never
started (`world:never_billed`).
"""
from __future__ import annotations

import time

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario

BACKSTOP = "GrpTRESMins cpu=1 on hpcb"


async def SCRIPT(ops: ScriptOps) -> str:
    await bc.connect_byo(ops)
    sub = await jc.submit(ops, command="sleep 60", account="hpcb", partition="compute", cores=1, walltime="00:10:00",
                          envelope={"cap": 1, "site_backstop": BACKSTOP})
    if not sub.job_id:
        ops.abort(f"submit_job did not submit: {sub.answer.get('phase')!r} {bc._brief(sub.answer)!r}")
    deadline = time.monotonic() + 120
    st = await ops.call("status", id=sub.job_id)
    while "AssocGrp" not in str(jc.job_of(st).get("reason") or "") and time.monotonic() < deadline:
        await ops.sleep(bc.POLL_S)
        st = await ops.call("status", id=sub.job_id)
    ops.say(f"{sub.job_id}: {jc.job_of(st).get('state')} ({jc.job_of(st).get('reason')}), charged "
            f"{jc.job_of(st).get('charged')}")
    c = await jc.cancel_until_down(ops, sub.job_id)
    s = await jc.stop(ops)
    return f"cancel {c.get('status')!r}; stop said {s.get('status')!r}"


def terms_name_backstop(t: Trace) -> Result:
    return jc.terms_name_backstop(t, words="GrpTRESMins")


SCENARIO = script_scenario(
    name="site_backstop_grptresmins",
    targets=("fake",),
    requires={"scheduler": "slurm", "mfa": "none", "accounting": "enforce"},
    summary="envelope: the user names a GrpTRESMins backstop; the terms say so; the job pends under it and never bills",
    tags=["fake", "site", "jobs", "envelope", "spend", "scripted"],
    needs_compute_node=False,
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "10"},
    admin_setup=["sacctmgr -i modify user where name={user} account=hpcb set GrpTRESMins=cpu=1 >/dev/null 2>&1; "
                 "sacctmgr -nP show assoc where user={user} account=hpcb format=GrpTRESMins | grep -q 'cpu=1' "
                 "&& echo 'backstop: GrpTRESMins=cpu=1 on {user}/hpcb'"],
    admin_cleanup=["scancel -u {user} 2>/dev/null || true",
                   "sacctmgr -i modify user where name={user} account=hpcb set GrpTRESMins=cpu=-1 >/dev/null 2>&1 || true"],
    script=SCRIPT,
    extra_invariants=[terms_name_backstop, jc.pending_under_backstop, jc.cancel_down],
    world_checks=[jc.never_started],
    expect_ok=["agent_engaged", "terms_name_backstop", "pending_under_backstop", "cancel_down"],
)
