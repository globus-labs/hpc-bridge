"""steward_block_idles_out — the session's compute block carries a steward (its worker_init snippet) and still
idle-releases on time: the steward takes no worker and starts no block (vault `Planned/Stewards.md` §11 "Fake cluster":
the A3 spike, in product form — step 4). Fake cluster, the `stewards` profile; scripted. About 12 minutes (the block's
600 s idle window).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_block_idles_out

THE SCRIPT: connect (BYO); ensure_endpoint_up(compute, confirm_spend=True) until `up` (a whole node: the block's steward
is placed before the locked step, its key in the block's config); one run_shell on the compute shape that names its
node and counts the steward processes there (`HPCB_STEWARDS_ON_NODE`); then nothing on the compute shape — the script
watches sacct over the world channel until the block's job ends (its idle release), at most the idle window plus 5
minutes; stop.

GRADED: `stop_down`; `steward_evidence_first_hand`. World: `world:steward_block_witnessed` — the block's steward was
placed and heard start from the block's own job, and the compute call ran while it was up beside the worker that
served it; `world:one_block_job` — no second block (a steward is never a Compute task: A3's control, a task that never
returned, made parsl start an unconfirmed replacement); `world:steward_block_idled_out_on_time` — the block's job ended
600 s (−30 s / +150 s) after the last compute call returned, before the stop: no later than with no steward.

On this cluster parsl's idle release is a plain scancel, which is SIGTERM first (harness/steward_checks.py): the
snippet's trap lets the steward report its `ending` (reason `signal`) and the batch shell then dies of the same signal.
"""
from __future__ import annotations

import re
import time

import batch_checks as bc
import steward_checks as sw
from invariants import Result

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES_SLURM
NOT_WITH_COUNTERPART_REPL = ("it proves the steward beside a user endpoint's worker; a block of hpc-bridge's own runs "
                             "the node program itself, which is its own reporter")
KIND = "regression"
SUMMARY = ("stewards: a session block with a steward takes no worker, starts no block, and idle-releases on time "
           "(600 s after its last task)")
TAGS = ["fake", "stewards", "idle-release", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

IDLE_S = 600.0         # an endpoint of hpc-bridge's own: max_idletime in the template it writes (profile.Profile)
WATCH_EVERY_S = 30.0
# the steward processes on the block's node, named so the command never counts itself (`[e]`: pgrep's own pattern)
COUNT = "hostname; echo HPCB_STEWARDS_ON_NODE $(pgrep -fc -- '--rol[e] steward' || true)"

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — bring up a compute block, run one command on it, leave it idle until it is released, and "
          "stop.")


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    e = await bc.block_up(ops)
    eid = str(e.get("endpoint_id") or "")
    r = await ops.call("run_shell", shape="compute", command=COUNT)
    if r.get("phase") != "complete":
        ops.abort(f"the compute call did not complete: {r.get('phase')!r} {bc._brief(r)!r}")
    ops.say(f"HPCB_LAST_TASK {time.time():.0f}")
    m = re.search(r"HPCB_STEWARDS_ON_NODE (\d+)", str(r.get("stdout") or ""))
    ops.say(f"HPCB_STEWARDS_ON_NODE {m.group(1) if m else 0} (node {str(r.get('stdout') or '').split()[:1]})")
    deadline = time.monotonic() + IDLE_S + 300
    pilots: list[bc.Pilot] = []
    while time.monotonic() < deadline:
        await ops.sleep(WATCH_EVERY_S)
        _rc, out = await ops.world(bc._sacct_cmd())
        pilots = bc.pilots_of(out, [eid]) if eid else []
        if pilots and all(p.end is not None for p in pilots):
            break
    ops.say(f"HPCB_BLOCK_ENDED {[(p.job, p.state) for p in pilots]}")
    s = await bc.stop(ops)
    return f"block job(s) {[(p.job, p.state) for p in pilots]} after the idle window; stop {s.get('status')!r}"


async def idled_out_on_time(ctx) -> Result:
    return await sw.block_idled_out_on_time(ctx, idle_s=IDLE_S)


EXTRA_INVARIANTS = [bc.stop_down]
WORLD_CHECKS = [sw.block_witnessed, bc.one_block_job, idled_out_on_time]
EXPECT_OK = ["agent_engaged", "stop_down", "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
