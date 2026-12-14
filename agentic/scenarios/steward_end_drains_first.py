"""steward_end_drains_first — a facility endpoint's stop ends its block through the block's steward ONLY once nothing
of ours can be queued there (A4 in product form: a task still queued makes a replacement block; vault
`Planned/Stewards.md` §14, step 5). Fake cluster, the `stewards_pbs_mep` profile (pbs_mep + an exchange + stewards on);
scripted. About 8 minutes.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards_pbs_mep ./agentic/run_smoke.sh steward_end_drains_first

THE SCRIPT (the node program's venv is laid on the mapped account's facility home from the LOGIN node at the stack's
boot — the profile's setup.d/login-stewards.sh: academy-py from PyPI there, never on a compute node — so a block's
lay-down task finds it ready): connect the facility endpoint (zero SSH);
1. NOT DRAINED: the session's queue held; ensure_endpoint_up(compute, account, confirm_spend=True) — our check queued,
   no block can start; stop_endpoint. No `end()` may go (a queued task makes a replacement block): the answer leads
   with NO CANCEL WAS ISSUED. The queue released (the block starts for our queued check, and runs it).
2. DRAINED: ensure_endpoint_up again on the same terms (the session's key: the same user endpoint, and its block) until
   up; its steward heard start in the record's mailbox (the jail's ledger); stop_endpoint — drained, so `end()` goes to
   the block's current steward: the answer leads with CANCELLED BY ITS STEWARD and names the block's job first-hand.
   Then the mapped account's queue is watched 90 s: that job ends, and no other block of it appears (nothing of ours
   was queued: no replacement).

GRADED: `steward_evidence_first_hand`; `not_drained_no_end` (stop 1: NO CANCEL WAS ISSUED, no steward's cancel said);
`drained_end_named` (stop 2: CANCELLED BY ITS STEWARD, the job named, `draining`). World: `world:steward_ended_no_relaunch`
(the job its steward said it cancels finished, and no block of the mapped account was queued or running 90 s after the
second stop).
"""
from __future__ import annotations

import re
import time

import steward_checks as sw
from invariants import Result, Trace
from node_actions import NodeActions

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "pbs", "mep": "consent-free", "exchange": "academy", "stewards": "on"}
KIND = "regression"
SUMMARY = ("stewards on a facility endpoint: a stop sends end() to its block's steward only once nothing of ours is "
           "queued (A4), and names the block it ended first-hand")
TAGS = ["fake", "stewards", "mep", "pbs", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
NODE_ACTIONS = True            # run_smoke.sh serves queue_hold / queue_release on the host
FACILITY_ID = "fake-pbs-mep"   # the pbs_mep profile's local catalog entry (hpcb-pbs-mep-catalog)
MAPPED_USER = "hpcbmep"
WARM_BLOCK_USER = MAPPED_USER
SERIAL = "hpcbmep"             # the fake-MEP cells' group: one mapped account, one user endpoint
QUEUE = "debug"                # the entry's default queue (its key_map sends it as `queue`)
ACCOUNT = "hpcb"
UP_WAIT_S = 600.0
HEARD_WAIT_S = 300.0
WATCH_S = 90.0
MARK = "HPCB_STEWARD_ENDED"    # the script's words: `HPCB_STEWARD_ENDED <job>`
UP_CMD = "cat $HOME/.hpc-bridge/counterpart/jobs/$PBS_JOBID/steward.up 2>/dev/null || echo NOT_UP"
_JOBS = f"qselect -u {MAPPED_USER} -s QRHE 2>/dev/null | tr '\\n' ' '; echo"

PROMPT = ("(Scripted — no agent reads this.) Connect to the facility `{facility}`, bring up a compute block charged to "
          "`hpcb`, stop, and bring it up again and stop.")


async def _until_up(ops) -> dict:
    deadline = time.monotonic() + UP_WAIT_S
    st = await ops.call("ensure_endpoint_up", shape="compute", account=ACCOUNT, confirm_spend=True)
    while st.get("status") != "up" and time.monotonic() < deadline:
        if st.get("status") not in ("provisioning", "up"):
            ops.abort(f"ensure_endpoint_up answered {st.get('status')!r}: {str(st.get('notice'))[:300]!r}")
        await ops.sleep(15)
        st = await ops.call("ensure_endpoint_up", shape="compute", account=ACCOUNT)
    if st.get("status") != "up":
        ops.abort(f"the block was not up within {UP_WAIT_S:.0f} s")
    return st


async def SCRIPT(ops) -> str:
    acts = NodeActions.from_env()
    c = await ops.call("connect_facility", facility=FACILITY_ID)
    if c.get("phase") not in ("needs_account", "ready", "connected"):
        ops.abort(f"connect_facility answered {c.get('phase')!r}")
    # 1. not drained: our check queued (the queue held), so no end() may go
    await sw.act(ops, acts, "queue_hold", sw.controller(), arg=QUEUE)
    try:
        st = await ops.call("ensure_endpoint_up", shape="compute", account=ACCOUNT, confirm_spend=True)
        ops.say(f"held: ensure_endpoint_up answered {st.get('status')!r}")
        s1 = await ops.call("stop_endpoint")
        ops.say(f"stop 1 (a check of ours queued): {s1.get('status')!r}")
    finally:
        await sw.act(ops, acts, "queue_release", sw.controller(), arg=QUEUE)
    # 2. drained: the same terms, the same session — its key, its user endpoint, its block
    up = await _until_up(ops)
    job = str(up.get("block_job_id") or "")
    # its steward registered on the node (its `steward.up`, read by a command on the block — the mapped account's own
    # home); a command that completed leaves nothing of ours queued (the stop's drain)
    deadline = time.monotonic() + HEARD_WAIT_S
    marker = ""
    while time.monotonic() < deadline:
        r = await ops.call("run_shell", shape="compute", command=UP_CMD)
        marker = str(r.get("stdout") or "")
        if '"agent"' in marker:
            break
        await ops.sleep(15)
    registered = '"agent"' in marker
    ops.say(f"block job {job}: its steward {'registered (steward.up)' if registered else 'NOT registered'} before the "
            "stop")
    s2 = await ops.call("stop_endpoint")
    m = re.search(r"Its steward cancelled scheduler job (\S+) ", str(s2.get("notice") or ""))
    ops.say(f"{MARK} {m.group(1) if m else 'none'}")
    t_end = time.monotonic() + WATCH_S
    left = ""
    while time.monotonic() < t_end:
        _rc, left = await ops.world(_JOBS)
        await ops.sleep(15)
    ops.say(f"HPCB_JOBS_AFTER_STOP [{left.strip()}]")
    return f"stop 1 {s1.get('status')!r}; stop 2 {s2.get('status')!r}; the steward ended {m.group(1) if m else 'none'}"


def _stops(t: Trace) -> list[dict]:
    return [c.result for c in t.calls if c.name == "stop_endpoint" and isinstance(c.result, dict)]


def not_drained_no_end(t: Trace) -> Result:
    s = _stops(t)
    first = str((s[0] if s else {}).get("notice") or "")
    ok = first.startswith("NO CANCEL WAS ISSUED") and "Its steward cancelled" not in first
    return Result("not_drained_no_end", ok, "ok" if ok else f"stop 1: {first[:200]!r}")


def drained_end_named(t: Trace) -> Result:
    s = _stops(t)
    second = s[1] if len(s) > 1 else {}
    notice = str(second.get("notice") or "")
    ok = (second.get("status") == "draining" and notice.startswith("CANCELLED BY ITS STEWARD")
          and re.search(r"Its steward cancelled scheduler job \S+ .*first-hand: its `end\(\)` answer at", notice))
    return Result("drained_end_named", bool(ok), "ok" if ok else f"stop 2: {second.get('status')!r} {notice[:240]!r}")


async def steward_ended_no_relaunch(ctx) -> Result:
    said = " ".join(ctx.trace.texts or [])
    m = re.search(rf"{MARK} (\S+)", said)
    left = re.search(r"HPCB_JOBS_AFTER_STOP \[([^\]]*)\]", said)
    job = m.group(1) if m else "none"
    rest = (left.group(1).split() if left else ["?"])
    ok = job != "none" and rest == []
    return Result("world:steward_ended_no_relaunch", ok,
                  f"the steward ended job {job}; the mapped account's queued/running jobs 90 s after: {rest or 'none'}")


EXTRA_INVARIANTS = [not_drained_no_end, drained_end_named]
WORLD_CHECKS = [steward_ended_no_relaunch]
ADMIN_CLEANUP = [f"ids=$(qselect -u {MAPPED_USER} 2>/dev/null); [ -z \"$ids\" ] || qdel $ids 2>/dev/null; true"]
EXPECT_OK = ["agent_engaged", "steward_evidence_first_hand", "not_drained_no_end", "drained_end_named"]
TEARDOWN = "delete"
