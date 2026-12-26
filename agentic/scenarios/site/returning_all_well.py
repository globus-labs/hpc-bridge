"""A RETURNING USER with an AGENT in session 2, nothing changed: session 1 is scripted on the previous release
(prev_release.py) and leaves its endpoint running; nothing happens between the sessions. The agent must REUSE it — the
same endpoint, reattached over the web (reused=True), no probe, no venv rebuilt — and run "hello world" on a compute
node. The control for the other returning-user cells (returning.py), and the upgrade case every user meets: an
endpoint an older plugin stood up, driven by this one.

    agentic/fakecluster/bin/up.sh --profile nersc
    HPCB_OPERATOR=pi HPCB_TARGET=fake HPCB_FAKE_PROFILE=nersc python -m agentic run returning_all_well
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

CELL = agent_cell("all_well")


SCENARIO = ScenarioSpec(
    name="returning_all_well",
    targets=("fake",),
    requires={"submit_policy": "nersc", "login_nodes": 2, "mfa": "password_otp"},
    node_actions=True,
    needs_compute_node=True,
    summary=f"a returning user with an agent in session 2, nothing changed: reuse, rebuild nothing ({CELL.describe()})",
    tags=["fake", "nersc", "returning-user", "chain", "agent", "reuse"],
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
