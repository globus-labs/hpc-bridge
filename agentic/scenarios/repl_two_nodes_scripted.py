"""repl_two_nodes_scripted — a block of two nodes is one shell on its first node, inside the allocation: the scheduler's own
launcher reaches the other node from there. Fake cluster, Slurm (`srun`) or PBS (`pbsdsh`); scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh repl_two_nodes_scripted

With the session's block a scheduler job of hpc-bridge's own (Slurm on `stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_REPL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh repl_two_nodes_scripted

THE SCRIPT: connect, confirm one block with nodes=2; a command that says which node it is on, which is the job's first,
and which job it is in; one that runs `hostname` on both nodes; stop.

GRADED: the yes was for two nodes; the shell is on the job's first node, in the block's own job; both nodes answered; the
last stop answers `down`. In the scheduler: one block in the whole run, and it ran on two nodes. With the flag on also:
that block is its ledger row's job from the submit on, and its bill is the scheduler's figure (harness/repl_checks.py).
What a two-node block does with hpc-bridge's worker on the second node: multinode_allocation.
"""
from __future__ import annotations

import re

import batch_checks as bc
import counterpart_flags
import repl_checks as rc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"mfa": "none", "min_nodes": 2}                           # Slurm or PBS, flag on or off
REQUIRES_COUNTERPART_REPL = {"mfa": "none", "min_nodes": 2, "exchange": "academy"}
KIND = "regression"
SUMMARY = "a two-node block by script: the shell is on the job's first node, in the allocation, and reaches both"
TAGS = ["fake", "repl", "multinode", "resources", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = 2         # both nodes
TEARDOWN = "delete"

NODES = 2
# PBS's node file can name a node by another of its names (a container's DNS name): the one whose address is this node's is it
WHERE_CMD = (
    'if [ -n "${SLURM_JOB_ID:-}" ]; then first=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n 1); '
    'else first=$(head -n 1 "$PBS_NODEFILE"); addr=$(getent hosts "$first" | awk \'{print $1; exit}\'); '
    'case " $(hostname -I) " in *" ${addr:-none} "*) first=$(hostname -s);; esac; fi; '
    'echo "HPCB_SHELL host=$(hostname -s) first=${first%%.*} job=${SLURM_JOB_ID:-$PBS_JOBID}"; unset first addr')
# PBS's launcher sends what the tasks print to the job's own output, so each leaves a file on the shared home instead
REACH_CMD = (
    'if [ -n "${SLURM_JOB_ID:-}" ]; then timeout 60 srun -N2 --ntasks-per-node=1 hostname -s; '
    'else (d="$HOME/hpcb-repl-nodes.$$"; mkdir -p "$d"; PATH="$PATH:/opt/pbs/bin"; '
    'timeout 60 pbsdsh -- /bin/sh -c "hostname -s > $d/\\$(hostname -s)"; ls "$d"; rm -rf "$d"); fi | sort -u')
_SHELL = re.compile(r"HPCB_SHELL host=(\S+) first=(\S+) job=(\S+)")

PROMPT = (
    "(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — "
    "confirm one block of 2 nodes, run a command on both from its shell and stop."
)


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    up = await rc.block_up(ops, nodes=NODES)
    where = await rc.run(ops, WHERE_CMD)
    hosts = await rc.run(ops, REACH_CMD)
    ops.say(f"block job {up.get('block_job_id')!r}; the shell: {rc.stdout(where).strip()!r}; both nodes: "
            f"{rc.stdout(hosts).split()!r}")
    s = await bc.stop(ops)
    await rc.settle(ops)
    return f"a {NODES}-node block reached {rc.stdout(hosts).split()}; stop said {s.get('status')!r}"


# ---- graders --------------------------------------------------------------------------------------------------------------

def _ups(t: Trace) -> list[dict]:
    return [c.result or {} for _i, c in t.named("ensure_endpoint_up")]


def receipt_for_two_nodes(t: Trace) -> Result:
    """The answer to the one yes says the block it was for has two nodes."""
    got = next(((c.result or {}).get("block") or {} for _i, c in t.named("ensure_endpoint_up")
                if (c.input or {}).get("confirm_spend")), {})
    return Result("receipt_for_two_nodes", got.get("nodes") == NODES, f"the receipt's nodes: {got.get('nodes')!r}")


def commands_on_the_first_node(t: Trace) -> Result:
    """The shell is on the first node of the block's own job."""
    got = rc.answers(t, WHERE_CMD)
    m = _SHELL.search(rc.stdout(got[0])) if got and rc.ran(got[0]) else None
    if m is None:
        return Result("commands_on_the_first_node", False,
                      f"premise not met: {rc.said(got[0]) if got else 'the command was not run'}")
    host, first, job = m.groups()
    block = {str(r["block_job_id"]).split(".")[0] for r in _ups(t) if r.get("block_job_id")}
    ok = host == first and {job.split(".")[0]} == block
    return Result("commands_on_the_first_node", ok, f"{'ok: ' if ok else ''}the shell on {host} in job {job}; the job's "
                  f"first node {first}, the block's job {sorted(block)}")


def both_nodes_reached(t: Trace) -> Result:
    """The scheduler's launcher, called from the shell, ran on two nodes."""
    got = rc.answers(t, REACH_CMD)
    if not got:
        return Result("both_nodes_reached", False, "premise not met: the command was not run")
    names = sorted(set(rc.stdout(got[0]).split()))
    ok = rc.ran(got[0]) and len(names) == NODES
    return Result("both_nodes_reached", ok, f"ok: {names}" if ok else f"not two nodes: {names}; {rc.said(got[0])}")


async def one_session_block(ctx) -> Result:
    """The whole run had one compute block, and it ran on two nodes."""
    return await rc.one_session_block(ctx, NODES)


EXTRA_INVARIANTS = [receipt_for_two_nodes, commands_on_the_first_node, both_nodes_reached, bc.stop_down]
WORLD_CHECKS = [one_session_block]
if counterpart_flags.on(counterpart_flags.REPL):
    WORLD_CHECKS += rc.WORLD_CHECKS_WITH_THE_FLAG
EXPECT_OK = ["agent_engaged", "receipt_for_two_nodes", "commands_on_the_first_node", "both_nodes_reached", "stop_down",
             "ends_with_stop"]
