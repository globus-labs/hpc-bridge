"""swarm_started_after_restart — a restart between the submit and the nodes coming up loses no node (swarm phase 4,
vault `Planned/Agent swarms.md` §10, §13 "Phase 4"; code review slice 7: the durable "started" message). Fake
cluster, the `aurora` profile; scripted.

What it is: each counterpart sends ONE "started" message to the swarm's mailbox on the exchange, where it waits until
read, by any process of the user's. The coordinator opens a 2-node swarm and the server is KILLED at once (SIGKILL),
while its nodes are still starting. Before the new server looks, the job directory's node records — the second path,
over the login shape — are hidden (the world channel: `chmod 000` once every counterpart wrote its record), so the new
server can learn the nodes only from the mailbox. It brings every node of the same job up, none lost, and a worker runs
on one. The records are given back, and the coordinator ends the swarm.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=aurora ./agentic/run_smoke.sh swarm_started_after_restart

GRADED: `swarm_started_after_restart`, `swarm_one_job` (the new server submitted nothing more), `swarm_ends_down`.

With the message lost at the restart (kept only in the killed process), the nodes never come up: the cell fails.
"""
from __future__ import annotations

import posixpath
import shlex

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import swarm_checks as sc

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {**sc.REQUIRES, "min_nodes": 2}
KIND = "regression"
SUMMARY = "swarm phase 4: killed before its nodes came up, the new server learns them from the exchange; none lost"
TAGS = ["fake", "swarm", "restart", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 2
TEARDOWN = "delete"
SIGN_IN = sc.SIGN_IN
# the hidden node records given back, whatever the outcome (a teardown must be able to remove the job directory)
CLEANUP = [*sc.CLEANUP, 'find "$HOME" -type d -name counterparts -perm 000 -exec chmod 700 {} + 2>/dev/null; '
                        "echo records given back"]

COORD, W1 = "coordinator-1", "worker-1"
TERMS = {"agents": 2, "walltime": "00:30:00"}
# the old server's swarm lease goes stale before the new one takes the swarm over (swarm_nodes.STALE_S, 180 s), then
# its next look hears the nodes: wait longer than wait_up's default
UP_TRIES = 120

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a shared swarm, kill the server before its nodes are up, and bring them up from a new "
          "one.")


def _hide(records: str, nodes: int) -> str:
    """Wait until every counterpart wrote its record into the job directory, then hide them from the login shape."""
    d = shlex.quote(records)
    return (f"for i in $(seq 1 75); do [ \"$(ls {d} 2>/dev/null | grep -c '^node.*[.]json$')\" -ge {nodes} ] && break; "
            f"sleep 2; done; ls {d}; chmod 000 {d} && echo HPCB_HIDDEN")


async def SCRIPT(ops) -> str:
    await sc.connect(ops)
    op = await sc.open_confirmed(ops, COORD, **TERMS)
    if op.get("phase") != "open":
        s = await bc.stop(ops)
        return f"the swarm did not open: {op.get('phase')!r}; stop {s.get('status')!r}"
    sid = op["swarm"]["swarm_id"]
    script = str((op.get("job") or {}).get("script_path") or "")
    await sc.as_agent(ops, COORD, "status", id=sid)                       # the last look before the kill
    await ops.restart_server()                                           # SIGKILL: nothing flushed
    if not script:
        ops.abort("the open answer names no job script: the job directory is unknown")
    records = posixpath.join(posixpath.dirname(script), "counterparts")
    rc, out = await ops.world(_hide(records, TERMS["agents"]), timeout=200)
    if "HPCB_HIDDEN" not in out:
        ops.abort(f"the node records could not be hidden (rc={rc}): {out.strip()[-200:]!r}")
    ops.say(f"{sc.CUT}: the job directory's node records are hidden from the login shape")
    await bc.reconnect(ops)
    await sc.wait_up(ops, COORD, sid, tries=UP_TRIES)
    await sc.listing(ops, COORD)                                         # still the one job
    a1 = await sc.assign(ops, COORD, sid, "w1")
    await sc.on_node(ops, W1, a1.get("handle"), "hostname")
    await ops.world(f"chmod 700 {shlex.quote(records)}")                 # the second path given back
    end = await sc.end_swarm(ops, COORD, sid)
    await sc.as_agent(ops, COORD, "status", id=sid)
    s = await bc.stop(ops)
    return f"swarm {sid}: up after the restart; cancel {end.get('status')!r}; stop {s.get('status')!r}"


EXTRA_INVARIANTS = [sc.started_after_restart, sc.one_job, sc.ends_down]
EXPECT_OK = ["agent_engaged", "swarm_started_after_restart", "swarm_one_job", "swarm_ends_down"]
