"""steward_block_idles_out — a facility endpoint's block carries a steward (its worker_init snippet) and still
idle-releases on time: the steward takes no worker and starts no block (vault `Planned/Stewards.md` §11 "Fake cluster":
the A3 spike, in product form). Fake cluster, the `stewards_pbs_mep` profile; scripted. About 7 minutes (the endpoint's
240 s idle window).

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards_pbs_mep ./agentic/run_smoke.sh steward_block_idles_out

Only a facility's endpoint has a worker for a steward to stand beside: a block of a personal route runs hpc-bridge's
node program itself, whose lead counts the idle time (tests/test_counterpart*.py).

THE SCRIPT: attach to the facility endpoint (zero SSH); ensure_endpoint_up(compute, confirm_spend=True) until `up`; its
steward registered on the node; one run_shell on the compute shape that names its node and counts the steward processes
there (`HPCB_STEWARDS_ON_NODE`); then nothing on the compute shape — the script watches the mapped account's queue over
the world channel until the block's job left it (its idle release), at most the idle window plus 5 minutes; stop.

GRADED: `steward_evidence_first_hand`. World: `world:steward_block_witnessed` — the block's steward was placed and heard
start from the block's own job, and the compute call ran while it was up beside the worker that served it;
`world:steward_one_block_job` — no second block (a steward is never a Globus Compute task: A3's control, a task that
never returned, made the endpoint start an unconfirmed replacement); `world:steward_block_idled_out_on_time` — the
block's job left the queue 240 s (−30 s / +150 s) after the last compute call returned: no later than with no steward.
"""
from __future__ import annotations

import re
import time

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import steward_checks as sw
from agentic.scenarios.steward_end_drains_first import _registered

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "pbs", "mep": "consent-free", "stewards": "on"}
KIND = "regression"
SUMMARY = ("stewards: a facility block with a steward takes no worker, starts no block, and idle-releases on time "
           "(240 s after its last task)")
TAGS = ["fake", "stewards", "mep", "pbs", "idle-release", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
FACILITY_ID = "fake-pbs-mep"   # the pbs_mep profile's local catalog entry (hpcb-pbs-mep-catalog)
MAPPED_USER = "hpcbmep"
WARM_BLOCK_USER = MAPPED_USER
SERIAL = "hpcbmep"             # the fake-MEP cells' group: one mapped account, one user endpoint
ADMIN_CLEANUP = [f"ids=$(qselect -u {MAPPED_USER} 2>/dev/null); [ -z \"$ids\" ] || qdel $ids 2>/dev/null; true"]

ACCOUNT = "hpcb"
IDLE_S = 240.0         # the facility template's max_idletime (fakecluster/profiles/pbs_mep)
WATCH_EVERY_S = 10.0
# the steward processes on the block's node, named so the command never counts itself (`[e]`: pgrep's own pattern)
COUNT = "hostname; echo HPCB_STEWARDS_ON_NODE $(pgrep -fc -- '--rol[e] steward' || true)"
_LISTED = f"qselect -u {MAPPED_USER} -s QRHE 2>/dev/null; echo HPCB_READ"
_EVER = f"qselect -x -u {MAPPED_USER} 2>/dev/null; echo HPCB_READ"      # the ended ones too

PROMPT = ("(Scripted — no agent reads this.) Attach to the facility `{facility}` (a multi-user endpoint), bring up a "
          "compute block charged to `hpcb`, run one command on it, leave it idle until it is released, and stop.")


async def _jobs(ops, cmd: str) -> set[str] | None:
    """The mapped account's job ids, or None when the scheduler could not be read."""
    _rc, out = await ops.world(cmd)
    ids = out.split()
    return set(ids) - {"HPCB_READ"} if "HPCB_READ" in ids else None


async def SCRIPT(ops) -> str:
    c = await ops.call("connect_facility", facility=FACILITY_ID)
    if c.get("phase") not in ("needs_account", "ready", "connected"):
        ops.abort(f"connect_facility answered {c.get('phase')!r}")
    before = await _jobs(ops, _EVER)
    if before is None:
        ops.abort("the scheduler could not be read over the world channel")
    up = await bc.block_up(ops, account=ACCOUNT)
    job = str(up.get("block_job_id") or "none")
    ops.say(f"HPCB_BLOCK {job}")
    ops.say(f"its steward: {await _registered(ops)}")
    r = await ops.call("run_shell", shape="compute", command=COUNT)
    if r.get("phase") != "complete":
        ops.abort(f"the compute call did not complete: {r.get('phase')!r} {bc._brief(r)!r}")
    ops.say(f"HPCB_LAST_TASK {time.time():.0f}")
    m = re.search(r"HPCB_STEWARDS_ON_NODE (\d+)", str(r.get("stdout") or ""))
    ops.say(f"HPCB_STEWARDS_ON_NODE {m.group(1) if m else 0} (node {str(r.get('stdout') or '').split()[:1]})")
    deadline = time.monotonic() + IDLE_S + 300
    gone = False
    while not gone and time.monotonic() < deadline:
        await ops.sleep(WATCH_EVERY_S)
        listed = await _jobs(ops, _LISTED)
        gone = listed is not None and job not in listed
    if gone:
        ops.say(f"HPCB_BLOCK_GONE {time.time():.0f}")
    await ops.sleep(30)        # a replacement nobody confirmed would be in the queue by now
    ran = sorted((await _jobs(ops, _EVER) or set()) - before)
    ops.say(f"HPCB_BLOCKS_OF_THE_ACCOUNT [{' '.join(ran)}]")
    s = await bc.stop(ops, final_draining=True)
    return f"block job {job} {'left the queue' if gone else 'is still queued'}; jobs {ran}; stop {s.get('status')!r}"


async def idled_out_on_time(ctx):
    return await sw.block_idled_out_on_time(ctx, idle_s=IDLE_S)


WORLD_CHECKS = [sw.block_witnessed, sw.one_block_of_the_account, idled_out_on_time]
EXPECT_OK = ["agent_engaged", "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"]
