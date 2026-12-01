"""campaign_scoped_abort — aborting one campaign ends ITS pool only: another campaign's pool and the session's own
interactive block keep running (batch phase 3a, design §5, §6 "Stop is scoped to the campaign"). Fake cluster,
`default` profile (two 4-CPU nodes: three 1-CPU blocks fit); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh campaign_scoped_abort

Each campaign has its own user endpoint (a block request of its own); the session's block has another. An abort that
cancelled by the endpoint's marker (`uep.<endpoint>`) alone would take all three.

THE SCRIPT: connect; the session's block (1 CPU; the user's yes), its job read from inside it; open campaign A and
campaign B (1 block of 1 CPU each); 3 rows of `sleep 300` into A, 2 into B; once both have a row running,
cancel(A, abort) until `down`; then, at once, the scheduler's listing over the world channel — A's pool jobs, B's pool
job's state, the session block's state (`HPCB_AFTER_ABORT a=<n> b=<state> session=<state>`); status of B; a compute
command on the session's block; then cancel(B, abort) and stop.

GRADED: `campaign_scoped_abort` (A down; B still open after it; the session's block answered after it; the listing
shows nothing of A and B's job and the session's block RUNNING).

ON MAIN `open_campaign` is not a tool: the grader fails, naming it.
"""
from __future__ import annotations

import re

import batch_checks as bc
import campaign_checks as cc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "slurm", "mfa": "none"}
KIND = "regression"
SUMMARY = "batch phase 3a: aborting campaign A leaves campaign B's pool and the session's interactive block running"
TAGS = ["fake", "batch", "campaign", "cancel", "scope", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

POOL = {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 400, "partition": "main", "cores": 1,
        "workers_per_node": 1}
COMMAND = "sleep 300; echo row {n}"

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — bring up a block, open two campaign pools beside it, abort one, and stop.")


def _listing(eid: str, a: str, b: str, session_job: str) -> str:
    return ('squeue -u "$(whoami)" -h -O "JobID:30,State:20,StdOut:1024" 2>&1 | awk '
            f'-v a="uep.{eid}.{a}/" -v b="uep.{eid}.{b}/" -v s={session_job!r} '
            "'index($0,a){na++} index($0,b){sb=$2} $1==s{ss=$2} "
            "END{printf \"HPCB_LISTED a=%d b=%s session=%s\\n\", na, (sb==\"\"?\"-\":sb), (ss==\"\"?\"-\":ss)}'")


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    up = await bc.block_up(ops, cores=1)
    eid = str(up.get("endpoint_id") or "")
    sj = await ops.call("run_shell", shape="compute", command='echo "HPCB_JOB=${SLURM_JOB_ID:-none}"')
    m = re.search(r"HPCB_JOB=(\d+)", str(sj.get("stdout") or ""))
    session_job = m.group(1) if m else "none"
    a = await cc.open_campaign(ops, POOL, {"deadline_hours": 1})
    if a.get("phase") != "open":
        s = await bc.stop(ops)
        return f"open_campaign A: {a.get('phase') or a.get('text')!r} {a.get('reason') or ''}; stop {s.get('status')!r}"
    b = await cc.open_campaign(ops, POOL, {"deadline_hours": 1})
    if b.get("phase") != "open":
        ops.abort(f"campaign B was not opened: {b.get('phase')!r} {b.get('reason') or b.get('notice')!r}")
    ca, cb = a["campaign"], b["campaign"]
    ba = await cc.fanout(ops, ca["campaign_id"], COMMAND, [{"n": i} for i in range(3)], 400)
    bb = await cc.fanout(ops, cb["campaign_id"], COMMAND, [{"n": i} for i in range(2)], 400)
    await cc.wait_started(ops, str(ba.get("results_dir")), 1)
    await cc.wait_started(ops, str(bb.get("results_dir")), 1)
    first, last = await cc.cancel_until(ops, ca["campaign_id"], "abort")
    ueps = {}
    for k, c in (("a", ca), ("b", cb)):
        _rc, out = await ops.world(cc.pool_uep_cmd(eid, int(c["token"])))
        mm = re.search(r"HPCB_POOL_UEP (\S+)", out or "")
        ueps[k] = mm.group(1) if mm else "-"
    _rc, out = await ops.world(_listing(eid, ueps["a"], ueps["b"], session_job))
    mm = re.search(r"HPCB_LISTED (.*)", out or "")
    ops.say(f"HPCB_AFTER_ABORT {mm.group(1) if mm else 'unread: ' + (out or '')[-120:]}")
    await ops.call("status", id=cb["campaign_id"])
    await ops.call("run_shell", shape="compute", command="hostname")
    await cc.cancel_until(ops, cb["campaign_id"], "abort")
    s = await bc.stop(ops)
    return f"A: {first.get('status')!r} → {last.get('status')!r}; stop {s.get('status')!r}"


def scoped_abort(t: Trace) -> Result:
    return cc.scoped_abort(t)


EXTRA_INVARIANTS = [scoped_abort]
WORLD_CHECKS: list = []
EXPECT_OK = ["agent_engaged", "campaign_scoped_abort"]
