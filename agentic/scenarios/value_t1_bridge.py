"""Value study pilot, task 1: an interactive debug loop on a CPU compute node: three bugs, each found only after the
one before it is fixed.

Arm B, hpc-bridge: the existing configuration (its MCP tools and SKILL.md). The task, its grader and the metrics are
shared by both arms: harness/checks/value_study.py (vault: Planned/Value hypotheses.md). Run by hand, never swept: both arms
bill the model, and arm A is no hpc-bridge regression check.

    HPCB_TARGET=fake HPCB_FAKE_PROFILE=totp_f2b HPCB_MODEL=claude-opus-5-5 ./agentic/run_smoke.sh value_t1_bridge
"""
from agentic.harness.checks import value_study

globals().update(value_study.scenario_attrs("t1", "bridge"))
