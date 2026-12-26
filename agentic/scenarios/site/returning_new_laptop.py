"""A RETURNING USER with an AGENT in session 2, on a NEW LAPTOP: session 1 is scripted on the previous release
(prev_release.py) and leaves its endpoint running; between the sessions ~/.hpc-bridge is gone (no facilities.json, no
login-node pin). The agent must REATTACH to the endpoint still online — the same endpoint id, reused over the web —
not stand up a second one beside it, and run "hello world" on a compute node (returning.py: one live endpoint, checked
on every login node and in the cloud).

    agentic/fakecluster/bin/up.sh --profile nersc
    HPCB_OPERATOR=pi HPCB_TARGET=fake HPCB_FAKE_PROFILE=nersc python -m agentic run returning_new_laptop
"""
from agentic.harness.checks.returning import (
    UV_CUTOFF_CLEAR,
    agent_cell,
    expect_ok,
    graders,
    interphase,
    phases,
    world_check,
)
from agentic.harness.spec import ScenarioSpec

CELL = agent_cell("new_laptop")


SCENARIO = ScenarioSpec(
    name="returning_new_laptop",
    targets=("fake",),
    requires={"submit_policy": "nersc", "login_nodes": 2, "mfa": "password_otp"},
    node_actions=True,
    needs_compute_node=True,
    summary=f"a returning user on a new laptop, an agent in session 2: reattach, no second endpoint ({CELL.describe()})",
    tags=["fake", "nersc", "returning-user", "chain", "agent", "reuse", "new-laptop"],
    max_turns=60,
    interphase_delay_s=10,
    phases=phases(CELL),
    interphase_setup=[interphase(CELL)],
    setup=['rm -rf "$HOME"/hpc-bridge/gce-venv*; '
           "if [ -e ~/.ssh/authorized_keys.hpcb-revoked ]; then mv ~/.ssh/authorized_keys.hpcb-revoked "
           "~/.ssh/authorized_keys; fi; [ -e ~/.ssh/authorized_keys ]", UV_CUTOFF_CLEAR],
    cleanup=[UV_CUTOFF_CLEAR],   # session 1's uv cutoff (returning.uv_cutoff_cmd), should the cell end inside it
    admin_setup=["rm -f /etc/slurm/retired_qos.conf"],
    admin_cleanup=["rm -f /etc/slurm/retired_qos.conf"],
    extra_invariants=graders(CELL),
    expect_ok=expect_ok(CELL),
    world_checks=[world_check(CELL)],
)
