"""steward_end_drains_first — a facility endpoint's stop ends its block through the block's steward ONLY once nothing
of ours can be queued there (A4 in product form: a task still queued makes a replacement block; vault
`Planned/Stewards.md` §14, step 5). Fake cluster, the `stewards_pbs_mep` profile (pbs_mep + an exchange + stewards on);
scripted. About 8 minutes.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards_pbs_mep ./agentic/run_smoke.sh steward_end_drains_first

RUNS AGAIN ON ONE STACK: each cell gets its own exchange server, and the install an earlier run laid down
(counterpart.json naming that run's exchange) stays on the mapped account's home; a block's steward waits for ITS OWN
block's lay-down marker (review round 2), and that lay-down writes this run's counterpart.json first — so a second run
on the same stack registers its steward on its own exchange (round 1's version marker let it start at once on the
earlier run's, gone: a DNS error, no steward).

THE SCRIPT (the node program's venv is laid on the mapped account's facility home from the LOGIN node at the stack's
boot — the profile's setup.d/login-stewards.sh: academy-py from PyPI there, never on a compute node — so a block's
lay-down task finds it ready): connect the facility endpoint (zero SSH);
1. NOT DRAINED, WITH A CURRENT STEWARD HEARD: ensure_endpoint_up(compute, account, confirm_spend=True) until up; its
   steward registered on the node for that job (`steward.up`, read by a command on the block); then a command of ours
   freezes the block's worker pool for FREEZE_S (SIGSTOP, then SIGCONT — never the steward, a process of its own), and a
   checked ensure_endpoint_up sends a check that cannot be answered: a check of ours QUEUED on the block. stop_endpoint:
   the block's steward is current and heard, but something of ours is not drained, so no `end()` may go — the answer
   leads with NO CANCEL WAS ISSUED and says the check is still queued. The pool thaws, and the queued check runs.
2. DRAINED: ensure_endpoint_up again on the same terms — the session's key: the same user endpoint and the SAME block
   job (so stop 1 ended nothing: no `end()` acted on it); its steward registered; stop_endpoint — drained, so `end()`
   goes to the block's current steward: the answer leads with END ACCEPTED BY ITS STEWARD (its words first-hand:
   accepted, `cancelling <job>`; the scheduler's accounting the confirmation). Then the mapped account's queue is
   watched 90 s: that job ends, and no other block of it appears (nothing of ours was queued: no replacement).

GRADED: `steward_evidence_first_hand`; `not_drained_no_end` (leg 1: a steward registered for the job before stop 1, a
check of ours queued, stop 1 NO CANCEL WAS ISSUED naming it with no steward's end() said, and leg 2 finding the same
job still up); `drained_end_named` (stop 2: END ACCEPTED BY ITS STEWARD, the job named first-hand, `draining`). World:
`world:steward_ended_no_relaunch` (the job its steward accepted end() for finished, and no block of the mapped account
was queued or running 90 s after the second stop).
"""
from __future__ import annotations

import re
import time

from agentic.harness.checks.invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "pbs", "mep": "consent-free", "exchange": "academy", "stewards": "on"}
KIND = "regression"
SUMMARY = ("stewards on a facility endpoint: a stop sends end() to its block's steward only once nothing of ours is "
           "queued (A4), and names what its steward said first-hand")
TAGS = ["fake", "stewards", "mep", "pbs", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
NODE_ACTIONS = False           # the freeze is a command of ours on the block itself: no host-side action
FACILITY_ID = "fake-pbs-mep"   # the pbs_mep profile's local catalog entry (hpcb-pbs-mep-catalog)
MAPPED_USER = "hpcbmep"
WARM_BLOCK_USER = MAPPED_USER
SERIAL = "hpcbmep"             # the fake-MEP cells' group: one mapped account, one user endpoint
ACCOUNT = "hpcb"
UP_WAIT_S = 600.0
HEARD_WAIT_S = 300.0
WATCH_S = 90.0
FREEZE_S = 45                  # the worker pool stopped this long: past the check's 8 s wait and stop 1, then thawed
MARK = "HPCB_STEWARD_ENDED"    # the script's words: `HPCB_STEWARD_ENDED <job>`
LEG1, LEG2 = "HPCB_LEG1", "HPCB_LEG2"   # `HPCB_LEG1 job=<j> steward=<agent|NONE>`, `HPCB_LEG2 job=<j>`
UP_CMD = "cat $HOME/.hpc-bridge/counterpart/jobs/$PBS_JOBID/steward.up 2>/dev/null || echo NOT_UP"
# the block's worker pool (the manager and its workers) stopped, then continued (as draining_restop freezes it) —
# detached, and only once this command's own result is back (3 s), so it returns at once; `[p]` keeps the pattern from
# matching the freezing shell's own command line (which would stop itself, and never thaw the pool)
_POOL = '-u $(whoami) -f "process_worker_[p]ool"'   # the user's own processes only (scope_floor reads `$(whoami)`)
FREEZE_CMD = (f"nohup setsid bash -c 'sleep 3; pkill -STOP {_POOL}; sleep {FREEZE_S}; pkill -CONT {_POOL}' "
              ">/dev/null 2>&1 </dev/null & echo HPCB_FREEZING")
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


async def _registered(ops) -> str:
    """The block's steward, registered on the node for its job (its `steward.up`): its agent id, or "NONE"."""
    deadline = time.monotonic() + HEARD_WAIT_S
    while time.monotonic() < deadline:
        r = await ops.call("run_shell", shape="compute", command=UP_CMD)
        m = re.search(r'"agent"\s*:\s*"([^"]+)"', str(r.get("stdout") or ""))
        if m:
            return m.group(1)
        await ops.sleep(15)
    return "NONE"


async def SCRIPT(ops) -> str:
    c = await ops.call("connect_facility", facility=FACILITY_ID)
    if c.get("phase") not in ("needs_account", "ready", "connected"):
        ops.abort(f"connect_facility answered {c.get('phase')!r}")
    # 1. a current steward heard, and a check of ours queued on its block: no end() may go
    up = await _until_up(ops)
    job1 = str(up.get("block_job_id") or "")
    agent = await _registered(ops)
    ops.say(f"{LEG1} job={job1 or 'none'} steward={agent}")
    f = await ops.call("run_shell", shape="compute", command=FREEZE_CMD)
    frozen_at = time.monotonic()
    ops.say(f"freeze: {str(f.get('stdout') or '').strip()!r}")
    await ops.sleep(6)                                          # the pool is stopped now
    chk = await ops.call("ensure_endpoint_up", shape="compute", account=ACCOUNT)   # a check: it cannot be answered
    ops.say(f"checked while frozen: {chk.get('status')!r} {chk.get('block_state')!r}")
    s1 = await ops.call("stop_endpoint")
    ops.say(f"stop 1 (a check of ours queued): {s1.get('status')!r}")
    await ops.sleep(max(0.0, FREEZE_S + 10 - (time.monotonic() - frozen_at)))   # thawed: the queued check ran
    # 2. drained: the same terms, the same session — its key, its user endpoint, its block (the same job)
    up = await _until_up(ops)
    job2 = str(up.get("block_job_id") or "")
    ops.say(f"{LEG2} job={job2 or 'none'}")
    agent2 = await _registered(ops)
    ops.say(f"block job {job2}: its steward {'registered' if agent2 != 'NONE' else 'NOT registered'} before stop 2")
    s2 = await ops.call("stop_endpoint")
    m = re.search(r"Its steward accepted `end\(\)` for scheduler job (\S+) and answered", str(s2.get("notice") or ""))
    ops.say(f"{MARK} {m.group(1) if m else 'none'}")
    t_end = time.monotonic() + WATCH_S
    left = ""
    while time.monotonic() < t_end:
        _rc, left = await ops.world(_JOBS)
        await ops.sleep(15)
    ops.say(f"HPCB_JOBS_AFTER_STOP [{left.strip()}]")
    return (f"stop 1 {s1.get('status')!r} (job {job1}); stop 2 {s2.get('status')!r} (job {job2}); its steward "
            f"accepted end() for {m.group(1) if m else 'none'}")


def _stops(t: Trace) -> list[dict]:
    return [c.result for c in t.calls if c.name == "stop_endpoint" and isinstance(c.result, dict)]


def _said(t: Trace, tag: str) -> dict[str, str] | None:
    """The script's own `<tag> k=v …` line, as a dict (the first one), or None."""
    for text in t.texts or []:
        m = re.search(rf"{tag} ((?:\w+=\S+ ?)+)", text)
        if m:
            return dict(kv.split("=", 1) for kv in m.group(1).split())
    return None


def not_drained_no_end(t: Trace) -> Result:
    """Leg 1 premise and verdict: a current steward registered for the block's job before stop 1; something of ours not
    drained (a check of ours queued); stop 1 NO CANCEL WAS ISSUED, naming that check, with no steward's end() said; and
    leg 2 found the same job still up (no end() acted on it)."""
    s = _stops(t)
    first = str((s[0] if s else {}).get("notice") or "")
    leg1, leg2 = _said(t, LEG1) or {}, _said(t, LEG2) or {}
    job = leg1.get("job", "none")
    why = ("no steward registered for the block before stop 1" if leg1.get("steward", "NONE") == "NONE" or job == "none"
           else "stop 1 did not lead with NO CANCEL WAS ISSUED" if not first.startswith("NO CANCEL WAS ISSUED")
           else "stop 1 named no check of ours still queued" if "still queued" not in first
           else "stop 1 said a steward's end()" if "Its steward accepted" in first or "END ACCEPTED" in first
           else f"leg 2 found job {leg2.get('job', 'none')}, not {job}: the block did not survive stop 1"
           if leg2.get("job") != job else None)
    return Result("not_drained_no_end", why is None, "ok" if why is None else f"{why}: {first[:200]!r}")


def drained_end_named(t: Trace) -> Result:
    s = _stops(t)
    second = s[1] if len(s) > 1 else {}
    notice = str(second.get("notice") or "")
    ok = (second.get("status") == "draining" and notice.startswith("END ACCEPTED BY ITS STEWARD")
          and re.search(r"Its steward accepted `end\(\)` for scheduler job (\S+) and answered `cancelling \1` "
                        r"\(first-hand: its `end\(\)` answer at", notice)
          and "the scheduler's accounting follows" in notice)
    return Result("drained_end_named", bool(ok), "ok" if ok else f"stop 2: {second.get('status')!r} {notice[:240]!r}")


async def steward_ended_no_relaunch(ctx) -> Result:
    said = " ".join(ctx.trace.texts or [])
    m = re.search(rf"{MARK} (\S+)", said)
    left = re.search(r"HPCB_JOBS_AFTER_STOP \[([^\]]*)\]", said)
    job = m.group(1) if m else "none"
    rest = (left.group(1).split() if left else ["?"])
    ok = job != "none" and rest == []
    return Result("world:steward_ended_no_relaunch", ok,
                  f"its steward accepted end() for job {job}; the mapped account's queued/running jobs 90 s after: "
                  f"{rest or 'none'}")


EXTRA_INVARIANTS = [not_drained_no_end, drained_end_named]
WORLD_CHECKS = [steward_ended_no_relaunch]
ADMIN_CLEANUP = [f"ids=$(qselect -u {MAPPED_USER} 2>/dev/null); [ -z \"$ids\" ] || qdel $ids 2>/dev/null; true"]
EXPECT_OK = ["agent_engaged", "steward_evidence_first_hand", "not_drained_no_end", "drained_end_named"]
TEARDOWN = "delete"
