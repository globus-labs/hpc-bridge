r"""A/B pair, orchestration, the arm without wait_for and advertised services: a server's job, two clients' jobs that
need its address, then the server's end.

The server runs without stewards, which bring the services, and the model is told of neither. The server's job
prints the same address.

The task, the world and the graders are those of `ab_orchestration_with`: harness/checks/wave3a_ab.py. Run by hand,
never swept, on a stack whose home has the node program (run telemetry_custom_metrics there first).

    HPCB_OPERATOR=alcf HPCB_ALCF_MODEL=ergo HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards \
        python -m agentic run ab_orchestration_without
"""
from agentic.harness.checks import wave3a_ab

SCENARIO = wave3a_ab.scenario_spec("orchestration", "without")
