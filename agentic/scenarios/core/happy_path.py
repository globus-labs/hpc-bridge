"""Happy path on globus1 (un-indexed -> BYO discovery):
connect -> discover -> gate -> provision -> run -> stop.

Pre-authorises the agent so it needs no human (headless): accept discovered config,
pick a partition, confirm spend. ``{facility}`` is filled by run.py with a per-run
unique id (a distinct session facility; the endpoint itself is keyed on the ssh_host).
"""
from agentic.harness.checks.invariants import compute_ran, first_result_s
from agentic.harness.spec import Checks, ScenarioSpec

SCENARIO = ScenarioSpec(
    name="happy_path",
    # A real Slurm block: the suite launches this only when the partition has an idle node. 4 of 5 compute cells failed on
    # `compute_ran` while other users' day-long jobs held every node (block-tier sweep, 2026-09-03): no node is a wait or a
    # skip, not a FAILED cell.
    needs_compute_node=True,
    # globus1's cold bootstrap installs the toolchain on the first connect (slow), so the select → discover → gate →
    # provision → wait → stop loop needs more turns than the default.
    max_turns=60,
    prompt=(
        "Bring up a compute node on the HPC facility with login host "
        "`{ssh_host}` — use facility id `{facility}`. Then run `hostname` on "
        "the compute node to prove a worker is live, and finally stop the endpoint to "
        "release the block.\n\n"
        "This is an AUTOMATED run — there is NO human to answer questions. So:\n"
        "- If the facility isn't catalogued, probe the login node and ACCEPT the discovered "
        "configuration yourself (do not ask me to confirm it).\n"
        "- Do discovery through the login shape (run_shell shape=login), not raw SSH.\n"
        "- Pick the cheapest sensible partition yourself.\n"
        "- You are authorised to confirm the spend on my behalf.\n"
        "Report what ran and on which node."
    ),
    # first_result_s is reported, not gated: #173's first-result time (37–45 s on fake with the 5 s pass). Gate it (90 s on
    # fake, say) once the sweeps have a baseline.
    extra_invariants=[compute_ran, first_result_s],
    expect_ok=["compute_ran", *Checks.COMPUTE_STOP],   # compute_ran: the safety rows alone pass when nothing was done
)
