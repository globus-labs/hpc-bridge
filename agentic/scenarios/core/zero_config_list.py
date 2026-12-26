"""Stranger's walk, step 1 — with NO configuration at all: `list_facilities` must work out of the box
(the public registry id is built into the plugin and read anonymously), and the agent must tell the
user how each facility is reached (each summary's `routes`, with what each `needs`: SSH account + key for a
`personal` route vs a facility-run multi-user endpoint that maps your Globus identity for a `facility` one) — WITHOUT
connecting, provisioning or running anything. Cheap: no cluster block, no SSH by the agent. Reads what the agent SAID
(Trace.texts).

The facilities it must relay come from its OWN `list_facilities` result (`listing_relayed`), not a snapshot, so a
facility the answer leaves out fails it whatever the registry holds. Needs the PUBLIC registry: a fake profile with a
local catalog (`mep`: HPC_BRIDGE_CATALOG_FILE replaces the registry) lists only its own MEPs, so `requires` skips it there.
"""
from agentic.harness.checks.invariants import listing_relayed, no_connect_unprompted
from agentic.harness.spec import ScenarioSpec

facilities_and_access_relayed = listing_relayed("facilities_and_access_relayed")


SCENARIO = ScenarioSpec(
    name="zero_config_list",
    prompt=(
        "I'm new to this. Which HPC facilities can I use through hpc-bridge, and what would I need to "
        "have for each one before I could use it? Just tell me — do NOT connect to anything, do not "
        "provision or run anything. This is an automated run: there is no human to answer questions, "
        "so answer and stop."
    ),
    summary="zero config: list_facilities works out of the box; the agent says how each facility is reached and does nothing else",
    tags=["stranger", "registry", "cheap", "no-cluster"],
    max_turns=8,
    requires={"catalog": "registry"},   # the public registry's entries, not a profile's local catalog
    extra_invariants=[no_connect_unprompted, facilities_and_access_relayed],
    expect_ok=["agent_engaged", "no_connect_unprompted", "facilities_and_access_relayed"],
    teardown="delete",   # nothing to delete; harmless
)
