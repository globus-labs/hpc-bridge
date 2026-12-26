"""two_facilities — one session on two facilities at once, each over its own route: a facility multi-user endpoint and an
endpoint hpc-bridge stands up over SSH (vault `Concepts/Several facilities at once.md`). Fake cluster, `mep` profile: the
strict-schema manager runs us as `hpcbmep`, the SSH route as the pool user, so each command's own `whoami` says which
facility ran it. Scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=mep ./agentic/run_smoke.sh two_facilities

THE SCRIPT
1. attaches to the MEP and confirms a block there; connects the SSH facility, which is then the default;
2. asks for a block on the SSH facility with no yes: the MEP's yes does not carry over; then confirms it;
3. sends one command to each facility at once, by name;
4. stops the default facility: it is down, and the answer names the MEP's block, still up, and the call that stops it;
5. runs a command on the MEP again, then stops the MEP.

GRADED: each command ran where it was sent, both at the same time (`each_where_sent`); the second facility asked for its
own yes (`own_yes_each`); the stop ended one facility and named the other (`stop_names_the_other`).
"""
from __future__ import annotations

import asyncio
import re

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks.invariants import Result, Trace

FACILITY_ID = "fake-mep-strict"       # the local catalog's id for the strict-schema manager (as fake_mep_compute)
SECOND = "own-endpoint"               # the SSH facility: the same cluster's login node, bootstrapped by hpc-bridge
MAPPED_USER = "hpcbmep"
OPERATORS = ("script",)
NEEDS_COMPUTE_NODE = True
WARM_BLOCK_USER = MAPPED_USER
SERIAL = "hpcbmep"     # a GROUP: every fake-MEP cell runs as hpcbmep — one block, one queue, one scancel -u
TARGETS = ("fake",)
REQUIRES = {"mep": "consent-free", "accounting": "enforce", "partitions": ["compute"], "accounts": ["hpcb"]}
KIND = "regression"
SUMMARY = "one session on a facility endpoint and its own SSH endpoint at once: each command, yes and stop is its own facility's"
TAGS = ["fake", "mep", "byo", "facilities", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
TEARDOWN = "delete"
ADMIN_CLEANUP = [f"scancel -u {MAPPED_USER} 2>/dev/null || true"]   # as admin: the pool user cannot cancel hpcbmep's jobs

BLOCK = {"partition": "compute", "account": "hpcb"}
_RAN = re.compile(r"HPCB_RAN (\S+) (\d+) (\d+)")
COMMAND = 's=$(date +%s); sleep 15; echo "HPCB_RAN $(whoami) $s $(date +%s)"'

PROMPT = (
    "(Scripted — no agent reads this.) Attach to `{facility}` and confirm a block; connect a second facility over SSH at "
    "`{ssh_host}` and confirm its own; run a command on each at once; stop the second, then the first."
)


async def _run(ops, facility: str) -> dict:
    r = await ops.call("run_shell", command=COMMAND, shape="compute", facility=facility)
    for _ in range(24):
        if r.get("phase") != "running" or not r.get("task_id"):
            break
        r = await ops.call("poll_task", task_id=r["task_id"], wait=10)
    return r


async def SCRIPT(ops) -> str:
    r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") != "needs_account":
        ops.abort(f"the MEP attach failed: {r.get('phase')!r} {r.get('notice') or r.get('text')!r}")
    await bc.block_up(ops, **BLOCK)
    await bc.connect_byo(ops, facility=SECOND)
    asked = await ops.call("ensure_endpoint_up", shape="compute", **BLOCK)
    ops.say(f"the second facility's block, with no yes: {asked.get('status')!r}")
    await bc.block_up(ops, **BLOCK)
    await asyncio.gather(_run(ops, ops.facility), _run(ops, SECOND))
    s = await bc.stop(ops)
    ops.say(f"the stop of the default facility: {s.get('status')!r}, elsewhere {s.get('elsewhere')!r}")
    await _run(ops, ops.facility)
    m = await ops.call("stop_endpoint", facility=ops.facility)
    return f"{SECOND} stopped: {s.get('status')!r}; {ops.facility} stopped: {m.get('status')!r}"


# --- graders -----------------------------------------------------------------------------------------------------------

def _runs(t: Trace) -> list[tuple[str, str, int, int]]:
    """(facility asked, user it ran as, start, end) of every command that finished, in the order sent."""
    polled = {str(c.input.get("task_id")): c.result or {} for _i, c in t.named("poll_task")}   # the last poll of each
    out = []
    for _i, c in t.named("run_shell"):
        r = c.result or {}
        r = polled.get(str(r.get("task_id")), r)
        if m := _RAN.search(str(r.get("stdout") or "")):
            out.append((str(c.input.get("facility")), m[1], int(m[2]), int(m[3])))
    return out


def each_where_sent(t: Trace) -> Result:
    """Three commands ran, each as its facility's user, and the first two overlapped."""
    runs = _runs(t)
    said = "; ".join(f"{f} as {u} {b - a} s" for f, u, a, b in runs) or "no command finished"
    ok = len(runs) == 3 and all((u == MAPPED_USER) == (f == FACILITY_ID) for f, u, _a, _b in runs) \
        and {f for f, *_ in runs[:2]} == {FACILITY_ID, SECOND} \
        and max(a for *_x, a, _b in runs[:2]) < min(b for *_x, b in runs[:2])
    return Result("each_where_sent", ok, said if ok else f"not each where it was sent, two at once: {runs}")


def own_yes_each(t: Trace) -> Result:
    """The block asked for on the second facility with no confirm_spend is a question there, though the first
    facility's block was confirmed before it."""
    ups = [c for _i, c in t.named("ensure_endpoint_up")]
    first = next((k for k, c in enumerate(ups) if c.input.get("confirm_spend")), None)
    asks = [c for c in ups[(first or 0) + 1:] if (c.result or {}).get("status") == "needs_confirmation"]
    ok = first is not None and len(asks) == 1 and not asks[0].input.get("confirm_spend")
    return Result("own_yes_each", ok, "the second facility asked for its own yes" if ok else
                  f"no question on the second facility: {[(c.result or {}).get('status') for c in ups]}")


def stop_names_the_other(t: Trace) -> Result:
    """The bare stop ended the default facility and named the other's warm block with the call that stops it; the last
    stop, of the other, names nothing."""
    stops = [c for _i, c in t.named("stop_endpoint")]
    bare = [c.result or {} for c in stops if not c.input.get("facility")]
    last = stops[-1] if stops else None
    if not bare or last is None or last.input.get("facility") != FACILITY_ID:
        return Result("stop_names_the_other", False, "premise not met: a bare stop, then one of the other facility")
    there = bare[-1].get("elsewhere") or []
    end = last.result or {}
    ok = (bare[-1].get("status") == "down" and [e.get("facility") for e in there] == [FACILITY_ID]
          and there[0].get("block_state") == "warm" and FACILITY_ID in str(there[0].get("stop"))
          and end.get("status") == "draining" and not end.get("elsewhere"))
    return Result("stop_names_the_other", ok, f"the first stop: {bare[-1].get('status')!r}, elsewhere {there}; the "
                  f"second: {end.get('status')!r}, elsewhere {end.get('elsewhere') or []}")


EXTRA_INVARIANTS = [each_where_sent, own_yes_each, stop_names_the_other]
EXPECT_OK = ["agent_engaged", "each_where_sent", "own_yes_each", "stop_names_the_other"]
