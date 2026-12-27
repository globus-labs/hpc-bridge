"""Interactive gate test: a simulated human answers the agent's REAL AskUserQuestion calls.

Unlike happy_path (autonomous, pre-authorised), this prompt is a natural user request and the
agent is EXPECTED to ask before committing — confirm the discovered facility config, surface
the options, and get explicit approval before any billed block starts. The human-sim
([[human_sim]], persona below) plays the user; the gate invariants grade the exchange.

Note: globus1 is a thin gate (one partition, no balance tool), so the load-bearing check here
is spend_follows_question — the RICH gate (multi-partition, real balances) arrives with
Plan A's cost accounting.
"""
from agentic.harness.checks.invariants import compute_ran
from agentic.harness.spec import Checks, ScenarioSpec

SCENARIO = ScenarioSpec(
    name="gated_provision",
    needs_compute_node=True,   # a real Slurm block: no idle node is a wait or a skip, not a FAILED cell
    persona="cooperative",
    prompt=(
        "Hi! Can you bring up a compute node for me on the HPC facility with login host "
        "`{ssh_host}`? Use facility id `{facility}`. I'd like to keep costs in "
        "check, so please check with me before you commit to anything that spends allocation — "
        "and run me a quick `hostname` on the node once it's up so I can see it works. "
        "Shut it down when we're done."
    ),
    # What the simulated user knows and wants: their side of the conversation, which the agent never sees.
    user_goal=(
        "You asked an assistant to bring up one compute node on your lab cluster (facility id "
        "{facility}) to sanity-check it works, keeping cost low. Approve reasonable discovered "
        "configuration; for provisioning choices prefer the cheapest sensible option; approve "
        "the spend when asked clearly."
    ),
    extra_invariants=[compute_ran],
    # The point of this scenario is GATED_COMPUTE's spend_follows_question: no billed start unasked. compute_ran: the work
    # the user approved was done.
    expect_ok=["compute_ran", *Checks.GATED_COMPUTE],
)
