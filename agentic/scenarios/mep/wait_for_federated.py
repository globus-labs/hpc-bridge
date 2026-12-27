"""wait_for_federated — one wait for commands on two facilities at once, over two routes: a facility multi-user endpoint
and an endpoint hpc-bridge stands up over SSH. Fake cluster, `mep` profile, as `two_facilities`: the strict-schema
manager runs us as `hpcbmep`, the SSH route as the pool user. Scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=mep python -m agentic run wait_for_federated

It needs the MEP's identity (HPCB_MEP_EMAIL, agentic/README.md). `wait_for` is for one agent too: this session is not
given the reach tools, unlike wait_for_heterogeneous's.

THE SCRIPT: a block on each facility; a command of LONG_S seconds on the SSH facility and one of SHORT_S on the MEP, both
handed back as tasks. wait_for(long, short) until the short one is over, and its output; wait_for(long) until that one
is, and its output; stop both facilities.

GRADED on the commands' own clocks:
- each ran where it was sent, both at once, and each wait's item names that facility (`each_facility_named`);
- the short one's end ends the wait on both, with the long one still going (`first_end_ends_the_wait`); then the long
  one's ends the next, from the other facility (`second_end_ends_the_next`);
- both outputs are whole (`output_whole`), and the answers add up (`answers_add_up`).
"""
from __future__ import annotations

import asyncio

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import wait_checks as wc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario

FIRST = "fake-mep-strict"       # the local catalog's id for the strict-schema manager (as two_facilities)
SECOND = "own-endpoint"         # the SSH facility: the same cluster's login node, bootstrapped by hpc-bridge
MAPPED_USER = "hpcbmep"
BLOCK = {"partition": "compute", "account": "hpcb"}
SHORT_S, LONG_S = 40, 120       # both past the sync-wait below; the long one ends well after the short one's wait


async def SCRIPT(ops: ScriptOps) -> str:
    r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") != "needs_account":
        ops.abort(f"the MEP attach failed: {r.get('phase')!r} {r.get('notice') or r.get('text')!r}")
    await bc.block_up(ops, **BLOCK)
    await bc.connect_byo(ops, facility=SECOND)
    await bc.block_up(ops, **BLOCK)
    long, short = await asyncio.gather(wc.start(ops, LONG_S, facility=SECOND), wc.start(ops, SHORT_S, facility=ops.facility))
    for asked, over in (([long, short], short), ([long], long)):
        r = await wc.wait_until_over(ops, asked, over)
        ops.say(f"{over}: {r.get('phase')!r}, woke {r.get('woke')}, after {r.get('waited_s')} s")
        await ops.call("poll_task", task_id=over)
    s = await bc.stop(ops)
    m = await ops.call("stop_endpoint", facility=ops.facility)
    return f"{SECOND} stopped: {s.get('status')!r}; {ops.facility} stopped: {m.get('status')!r}"


# --- graders -----------------------------------------------------------------------------------------------------------

def _task(t: Trace, facility: str) -> wc.Task | None:
    return next((k for k in wc.tasks(t) if k.facility == facility), None)


def each_facility_named(t: Trace) -> Result:
    """Both commands ran, each as its facility's user, at the same time; every wait's item for one names its facility."""
    name, short, long = "each_facility_named", _task(t, FIRST), _task(t, SECOND)
    if short is None or long is None or short.output is None or long.output is None:
        return Result(name, False, f"not a finished task on each facility: {[(k.id, k.facility) for k in wc.tasks(t)]}")
    a, b = short.output, long.output
    bad = [f"{f} ran it as {o.user}" for f, o in ((FIRST, a), (SECOND, b)) if (o.user == MAPPED_USER) != (f == FIRST)]
    if max(a.start, b.start) >= min(a.end, b.end):
        bad.append("one ran after the other")
    for i, c in wc.waits(t):
        bad += [f"call {i}: {k.id} is on {wc.item(c.result, k.id).get('facility')!r}, not {k.facility}"
                for k in (short, long) if k.id in (c.input.get("ids") or [])
                and wc.item(c.result, k.id).get("facility") != k.facility]
    return Result(name, not bad, "; ".join(bad) or f"{short.id} on {FIRST} as {a.user}, {long.id} on {SECOND} as {b.user}")


def first_end_ends_the_wait(t: Trace) -> Result:
    short, long = _task(t, FIRST), _task(t, SECOND)
    out = short.output if short else None
    return wc.ends_with(t, "first_end_ends_the_wait", short.id if short else "", [long.id if long else ""],
                        ended=out.end if out else None)


def second_end_ends_the_next(t: Trace) -> Result:
    long = _task(t, SECOND)
    out = long.output if long else None
    return wc.ends_with(t, "second_end_ends_the_next", long.id if long else "", [], ended=out.end if out else None)


def both_stopped(t: Trace) -> Result:
    """The SSH facility's stop is down; the MEP's, which hpc-bridge does not run, says that its block drains."""
    stops = [c for _i, c in t.named("stop_endpoint")]
    ssh = [(c.result or {}).get("status") for c in stops if c.input.get("facility") != FIRST]
    mep = [(c.result or {}).get("status") for c in stops if c.input.get("facility") == FIRST]
    ok = ssh[-1:] == ["down"] and mep[-1:] == ["draining"]
    return Result("both_stopped", ok, f"{SECOND}: {ssh}; {FIRST}: {mep}")


SCENARIO = script_scenario(
    name="wait_for_federated",
    facility_id=FIRST,
    needs_compute_node=True,
    warm_block_user=MAPPED_USER,
    serial="hpcbmep",   # a GROUP: every fake-MEP cell runs as hpcbmep — one block, one queue, one scancel -u
    targets=("fake",),
    requires={"mep": "consent-free", "accounting": "enforce", "partitions": ["compute"], "accounts": ["hpcb"]},
    summary="one wait for a command on a facility endpoint and one on an SSH endpoint: each end, wherever it is, ends it",
    tags=["fake", "wait", "mep", "byo", "facilities", "scripted"],
    admin_cleanup=[f"scancel -u {MAPPED_USER} 2>/dev/null || true"],   # as admin: the pool user cannot cancel hpcbmep's jobs
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "10"},
    script=SCRIPT,
    extra_invariants=[each_facility_named, first_end_ends_the_wait, second_end_ends_the_next, wc.output_whole,
                      wc.answers_add_up, both_stopped],
    expect_ok=["agent_engaged", "each_facility_named", "first_end_ends_the_wait", "second_end_ends_the_next",
               "output_whole", "answers_add_up", "both_stopped"],
)
