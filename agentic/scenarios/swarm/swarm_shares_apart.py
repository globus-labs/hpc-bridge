"""swarm_shares_apart — four agents on one node do not disturb each other, and a sibling swarm uses what one of them
serves (Wave 3C-2c, vault `Planned/Agent swarms.md` D5, D6). Fake cluster, the `aurora` profile; scripted.

What it is: the coordinator opens a swarm whose one node is cut into four shares, and a second swarm of one node. Each
of four workers gets a share: all on one host, each with a TMPDIR and files for its numbers and its services of its own.
The second worker starts a server there that names itself. The worker of the other swarm finds it by the first swarm's
id (`status(detail="services", id=…)`) and asks it. Then the first worker gives its share back, which clears it. The
server still answers, the second worker's files are there, and a fifth worker gets the cleared share, empty. The other
swarm's worker sees that swarm's services, and none of its nodes or workers.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora python -m agentic run swarm_shares_apart

GRADED: `swarm_shares_apart`, `swarm_ends_down`.

With a reset that clears the whole node, or a sibling's services hidden (or the rest of it shown):
`swarm_shares_apart` fails.
"""
from __future__ import annotations

import shlex

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.spec import ScriptOps, script_scenario
from agentic.scenarios.services_live import CLIENT, FAKE_NIC, HELLO, SERVER

COORD, W1, W2, W3, W4, W5, USER = ("coordinator-1", "worker-1", "worker-2", "worker-3", "worker-4", "worker-5",
                                   "sibling-worker-1")
TERMS = {"agents": 4, "walltime": "00:20:00", "slices_per_node": 4}
SIBLING = {"agents": 1, "walltime": "00:20:00"}


def _python(text: str, *args: object) -> str:
    return shlex.join(["python3", "-c", text, *map(str, args)])


def _share(agent: str) -> str:
    """What the agent's share is, and what an earlier holder left in it; then a file of its own there."""
    return ("echo HPCB_SHARE $(hostname) $TMPDIR $HPCB_METRICS_FILE $HPCB_SERVICES_FILE "
            f"had=$(cat $TMPDIR/mine 2>/dev/null || echo none); echo {agent} > $TMPDIR/mine")


async def SCRIPT(ops: ScriptOps) -> str:
    await bc.connect_byo(ops, interface=FAKE_NIC, **sc.FACILITY)          # the address one node reaches another by
    ids: list[str] = []
    for terms in (TERMS, SIBLING):
        op = await sc.open_confirmed(ops, COORD, **terms)
        if op.get("phase") != "open":
            s = await bc.stop(ops)
            return f"a swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
        ids.append(op["swarm"]["swarm_id"])
        await sc.wait_up(ops, COORD, ids[-1])
    sid, other = ids
    held = {}
    for i, agent in enumerate((W1, W2, W3, W4), 1):
        held[agent] = (await sc.assign(ops, COORD, sid, f"w{i}")).get("handle")
        await sc.on_node(ops, agent, held[agent], _share(agent))
    await sc.on_node(ops, W2, held[W2], f"nohup {_python(SERVER, sc.SERVED, 600)} < /dev/null > $TMPDIR/server.log 2>&1 & "
                     "echo started")
    there = (await sc.assign(ops, COORD, other, "sibling")).get("handle")
    await sc.on_node(ops, USER, there, "hostname")
    found: dict = {}
    for _ in range(sc.UP_TRIES):
        got = await sc.as_agent(ops, USER, "status", detail="services", id=sid)
        found = next((s for s in got.get("services") or [] if s.get("name") == HELLO), {})
        if found:
            break
        await ops.sleep(bc.POLL_S)

    async def ask(path: str) -> None:
        await sc.on_node(ops, USER, there, _python(CLIENT, found.get("host") or "none", found.get("port") or 1, path))

    await ask("/before")
    for _ in range(8):
        if (await sc.as_agent(ops, W1, "cancel", id=held[W1], mode="abort")).get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
    await ask("/after")
    await sc.on_node(ops, W2, held[W2], "echo HPCB_MINE $(cat $TMPDIR/mine)")
    held[W5] = (await sc.assign(ops, COORD, sid, "w5")).get("handle")
    await sc.on_node(ops, W5, held[W5], _share(W5))
    await sc.as_agent(ops, USER, "status", id=sid)                                  # who holds what is not shown
    end = {}
    for ident in (other, sid):
        end = await sc.end_swarm(ops, COORD, ident)
    s = await bc.stop(ops)
    return f"swarm {sid}: four on one node, one given back; cancel {end.get('status')!r}; stop {s.get('status')!r}"


SCENARIO = script_scenario(
    name="swarm_shares_apart",
    targets=("fake",),
    requires={**sc.REQUIRES, "min_nodes": 2},
    summary="four agents on one node: one's reset leaves another's server up, which a sibling swarm finds and uses",
    tags=["fake", "swarm", "scripted"],
    needs_compute_node=2,
    sign_in=sc.SIGN_IN,
    cleanup=sc.CLEANUP,
    script=SCRIPT,
    extra_invariants=[sc.shares_apart, sc.ends_down],
    expect_ok=["agent_engaged", "swarm_shares_apart", "swarm_ends_down"],
)
