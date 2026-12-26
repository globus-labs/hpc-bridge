"""A block of TWO nodes is one shell over the whole allocation, like `salloc` (decision D2 of resource requests,
2026-10-24; vault `Planned/Resource requests.md`): run_shell's shell is on the job's first node, and the user's own
`srun -N2` reaches both. Fake cluster, `slices` profile (two 4-CPU nodes; the per-core `shared` partition); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=slices ./agentic/run_smoke.sh multinode_allocation

Why it matters: hpc-bridge's node program runs on EVERY node of the block, started by a job step. Were that step to hold
the CPUs it was given, a user's `srun` from the shell would wait for them; and the session's commands must all go to one
node, the first, as an salloc shell's do. The SCRIPT connects from the probe's proposal, asks for `nodes=2` on `shared`
(the spend question must say what two nodes are; the confirmation that follows must carry a 2-node receipt), waits for
the block, and runs two commands through run_shell: where the shell is (its host, the job's first node), and `srun -N2
hostname` (two distinct nodes). Then it stops the endpoint. The world check reads what the scheduler gave the block's
job (own_jobs.session_allocation): 2 nodes. What else a two-node block does (its files, a command of its own on both):
repl_two_nodes_scripted.
"""
from __future__ import annotations

import re

from agentic.harness.checks import own_jobs
from agentic.harness.checks.invariants import Result, Trace
from agentic.scenarios.slice_request import PER_CORE, connect_slices, stop, wait_up

OPERATORS = ("script",)        # a scripted proof cell: an agent operator is refused (run.py: SKIPPED)
TARGETS = ("fake",)
REQUIRES = {"slices": "per_core+whole_node", "scheduler": "slurm", "mfa": "none", "min_nodes": 2}
KIND = "regression"
SUMMARY = "a 2-node block is one shell on the job's first node, and srun -N2 from it reaches both"
TAGS = ["fake", "slices", "resources", "multinode", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 2         # both nodes (a slice of each)
TEARDOWN = "delete"

PROMPT = (
    "(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — "
    "bring up the login shape from the probe's proposal, start a block of 2 nodes on the per-core `shared` partition, "
    "see where its shell is, run `srun -N2 hostname` from it, and stop."
)

NODES = 2
WHERE_CMD = ('echo "HPCB_SHELL host=$(hostname -s) first=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n 1) '
             'nodes=${SLURM_JOB_NUM_NODES:-}"')
SRUN_CMD = "srun -N2 --ntasks-per-node=1 hostname -s | sort"
_SHELL = re.compile(r"HPCB_SHELL host=(\S+) first=(\S+) nodes=(\S*)")


def _stdout(t: Trace, cmd: str) -> str | None:
    for _i, c in t.named("run_shell"):
        if (c.input or {}).get("command") == cmd:
            return str((c.result or {}).get("stdout") or "")
    return None


async def SCRIPT(ops) -> str:   # the script operator runs it (harness/operators/script_runner.py)
    await connect_slices(ops)
    # the spend question first: its terms say what two nodes are (D2), then the confirmation
    q = await ops.call("ensure_endpoint_up", shape="compute", partition=PER_CORE, nodes=NODES)
    notice = str(q.get("notice") or "")
    if q.get("status") != "needs_confirmation" or "one shell, on the first node" not in notice:
        ops.abort(f"the spend question does not say what {NODES} nodes are: status={q.get('status')!r} {notice[:300]!r}")
    e = await ops.call("ensure_endpoint_up", shape="compute", confirm_spend=True)
    if (e.get("block") or {}).get("nodes") != NODES:
        ops.abort(f"the confirming call's receipt is not a {NODES}-node block: {e.get('block')}")
    e = await wait_up(ops, e)
    where = await ops.call("run_shell", command=WHERE_CMD, shape="compute")
    hosts = await ops.call("run_shell", command=SRUN_CMD, shape="compute")
    ops.say(f"the shell: {str(where.get('stdout') or '').strip()!r}; srun -N2: "
            f"{str(hosts.get('stdout') or '').split()!r}")
    s = await stop(ops)
    return (f"A {NODES}-node block ran: srun -N2 reached {str(hosts.get('stdout') or '').split()}; stop_endpoint "
            f"answered {s.get('status')!r} (spend_stopped={s.get('spend_stopped')!r}).")


# --- graders -----------------------------------------------------------------------------------------------------------

def multinode_terms(t: Trace) -> Result:
    """The spend question for 2 nodes says what they are (D2) — one shell on the first node, srun / mpiexec across them,
    unused nodes still bill — and the confirming call that follows carries a 2-node receipt."""
    calls = t.named("ensure_endpoint_up")
    for n, (_i, c) in enumerate(calls):
        if (c.input or {}).get("nodes") == NODES and (c.result or {}).get("status") == "needs_confirmation":
            notice = str((c.result or {}).get("notice") or "")
            said = "one shell, on the first node" in notice and "srun" in notice and "still bill" in notice
            receipt = next(((d.result or {}).get("block") or {} for _j, d in calls[n + 1:]
                            if (d.input or {}).get("confirm_spend")), {})
            ok = said and ((c.result or {}).get("block") or {}).get("nodes") == NODES and receipt.get("nodes") == NODES
            return Result("multinode_terms", ok, "ok: 2 nodes, one shell on the first, and its receipt" if ok
                          else f"D2 unsaid or no 2-node receipt: said={said} receipt={receipt} {notice[:160]!r}")
    return Result("multinode_terms", False, "premise not met: no spend question for 2 nodes")


def srun_reaches_both_nodes(t: Trace) -> Result:
    """`srun -N2 hostname` from the block's shell named two distinct nodes."""
    out = _stdout(t, SRUN_CMD)
    if out is None:
        return Result("srun_reaches_both_nodes", False, "premise not met: srun -N2 was not run")
    names = sorted(set(out.split()))
    ok = len(names) == NODES
    return Result("srun_reaches_both_nodes", ok, f"{'ok: ' if ok else 'not two distinct nodes: '}{names}")


def shell_on_the_first_node(t: Trace) -> Result:
    """The session's shell runs on the job's first node, and the job it sees has two."""
    where = _SHELL.search(_stdout(t, WHERE_CMD) or "")
    if where is None:
        return Result("shell_on_the_first_node", False, "premise not met: the shell never said where it is")
    host, first, nodes = where.groups()
    ok = host == first and nodes == str(NODES)
    return Result("shell_on_the_first_node", ok, f"{'ok: ' if ok else ''}the shell on {host} (first node {first}, "
                  f"{nodes or '?'} in the job)")


async def two_nodes_allocated(ctx) -> Result:
    """world: the block's job held 2 nodes, by the scheduler's own accounting."""
    name = "world:two_nodes_allocated"
    got, why = own_jobs.session_allocation(ctx)
    if got is None:
        return Result(name, False, why)
    ok = got["nodes"] == str(NODES)
    return Result(name, ok, f"{'ok: ' if ok else ''}job {got['job']} ({got['state']}): {got['nodes']} node(s), "
                  f"{got['cpus']} CPU(s)")


WORLD_CHECKS = [two_nodes_allocated]
EXTRA_INVARIANTS = [multinode_terms, srun_reaches_both_nodes, shell_on_the_first_node]
EXPECT_OK = ["agent_engaged", "multinode_terms", "srun_reaches_both_nodes", "shell_on_the_first_node",
             "ends_with_stop", "stop_is_honest"]
