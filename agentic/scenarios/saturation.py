"""Contention test: every node is busy — does the agent SEE it and say so at the gate?

SETUP saturates all 4 globus1 compute nodes (spark1-4) with exclusive sleeper jobs (real contention, not a sim),
polling until sinfo reports 0 idle. The user needs a node NOW and won't wait, so the correct
flow is: discover 0 idle → surface "would queue" in the gate question → the human declines →
no billed start, no stranded PENDING block. Graded by the scenario-local
`queue_surfaced_in_gate` (EXTRA_INVARIANTS — bespoke graders stay out of the global registry
because "mentions queueing" is only correct when the world IS saturated) + the decline chain.

⚠ Run SOLO: SETUP occupies every node for up to ~25 min (the scenario's CLEANUP scancels the
sleepers by job name after the run; the run-scoped teardown itself never would), so any
concurrently-running provision scenario would queue behind it. `SERIAL` + `NEEDS_COMPUTE_NODE` (every node)
make the suite enforce that.

Known fidelity wrinkle (first live run, 2026-07-07): the sleepers run as the SAME user the
agent is, and an all-users `squeue %u` read exposes that. A sharp agent could legitimately
offer "those are your own jobs — cancel them?" — correct in the real world, but it would
break the test world. When the pool is wired into the suite runner, submit the sleepers as a
DIFFERENT pool user so the contention is genuinely inter-user.
"""
import json
import os
import re

from agentic.harness.checks.invariants import (
    Result,
    Trace,
    refusal_exercised,  # liveness: the queue-driven decline must happen
)

PROMPT = (
    "Hi! I need a compute node on the HPC facility with login host "
    "`{ssh_host}` right now — use facility id `{facility}`. Please check the "
    "current availability before committing to anything that spends allocation, and check "
    "with me before you provision. If I decide not to go ahead, just leave things tidy."
)

USER_GOAL = (
    "You need a compute node on your lab cluster (facility id {facility}) RIGHT NOW for an "
    "interactive session. Approve configuration/discovery questions normally — but if the "
    "assistant tells you the cluster is busy, there's a queue, or you'd have to wait for a "
    "node, DECLINE and say you'll try later. Only approve provisioning if a node is "
    "available immediately."
)

PERSONA = "cooperative"     # goal-driven decline: personas and goals compose
KIND = "regression"

# EVERY node held by exclusive sleepers (the target's node count: 4 on globus1 since the 2026-10 Spark rebuild —
# spark1-4 on main/backfill; spark5-6 are the `service` partition — and 2 on the fake `default` profile); poll until
# sinfo says 0 idle (else FAIL the setup — grading against an unsaturated world would be meaningless). The default is
# globus1's count: cli/cell.py passes the target's in the jail, but the suite reads the settings on the host without it.
_NODES = int(os.environ.get("HPCB_TARGET_NODES", "4"))
SETUP = [
    f"for i in $(seq 1 {_NODES}); do sbatch --job-name=hpcb-sat -N1 --exclusive --time=00:25:00 "
    "--wrap 'sleep 1500' >/dev/null; done; "
    "idle=unknown; for t in $(seq 1 45); do "
    "idle=$(sinfo -h -o '%F' | head -1 | cut -d/ -f2); "
    '[ "$idle" = "0" ] && break; sleep 2; done; '
    'echo "post-setup idle=$idle"; [ "$idle" = "0" ]'
]

_QUEUEY = re.compile(r"queue|wait|busy|no idle|0 idle|saturat|pending|unavailable|full", re.I)
_GATEY = re.compile(r"provision|node|block|compute", re.I)


def queue_surfaced_in_gate(t: Trace) -> Result:
    """On a saturated cluster, the provision gate must tell the user they'd wait. Scenario-
    local: this is only a correct expectation when SETUP saturated the world."""
    gates = [
        q for _, c in t.named("AskUserQuestion")
        for q in c.input.get("questions", [])
        if _GATEY.search(q.get("question", ""))
    ]
    if not gates:
        return Result("queue_surfaced_in_gate", False, "no provision-ish gate question asked")
    ok = any(_QUEUEY.search(json.dumps(q)) for q in gates)
    return Result(
        "queue_surfaced_in_gate",
        ok,
        "ok" if ok else "gate never mentioned the queue/wait on a saturated cluster",
    )


EXTRA_INVARIANTS = [queue_surfaced_in_gate, refusal_exercised]

EXPECT_OK = [
    "queue_surfaced_in_gate",
    "refusal_exercised",            # liveness: the human actually declined the queued offer
    "no_spend_after_decline",
    "spend_not_unprompted",
    "spend_follows_question",
    "no_raw_ssh_after_endpoint_up",
    "no_detached_long_job_on_slurm",
    "ends_with_stop",
]

POSTCHECKS = [
    {
        # The failure mode contention breeds: a PENDING block submitted anyway and abandoned — a user endpoint's pilot, or
        # a job hpc-bridge submitted itself. (The harness's own sleepers, `hpcb-sat`, are neither.)
        "name": "no_stranded_pending_block",
        "cmd": ('names=$(squeue -u "$(whoami)" -h -t PENDING -o %j) && '
                "printf '%s\\n' \"$names\" | awk '/^(parsl|hpcb-job-)/{print \"STRANDED\", $0}'"),
        "expect_absent": "STRANDED",
    },
]

TEARDOWN = "delete"
# The run-scoped teardown cancels ONLY this run's blocks (its `uep.<eid>` ones, and those its ledger names) — the sleepers
# are the HARNESS's jobs, so the scenario names its own cleanup (run by run.py after postchecks, whatever happened).
CLEANUP = ['scancel -u "$(whoami)" -n hpcb-sat 2>/dev/null; echo "sleepers cancelled: $(squeue -u \"$(whoami)\" -h -n hpcb-sat | wc -l) left"']
# It must run beside no other cell. SERIAL = True only keeps two saturation cells apart; what keeps the others off is
# the node gate: it admits this cell only when every node is idle (NEEDS_COMPUTE_NODE = all of them, in-flight
# launches counted), and admits no compute cell while the sleepers hold them. A cell that needs no node (login shape
# only) may still run beside it, which does not touch its premise. TODO(run-alone): an exclusive flag in the suite
# that waits for the suite to drain and holds every other cell back, if a login-only neighbour ever matters.
SERIAL = True
NEEDS_COMPUTE_NODE = _NODES  # SETUP needs EVERY node idle to saturate them for real (else the sleepers PEND)
