r"""A/B pair, diagnosis, the arm with node_telemetry: three training jobs, one of which stalls without failing.

The model can read each program's own numbers (its step, its loss) beside its node's.

The task, the world and the graders are those of `ab_diagnosis_without`: harness/checks/wave3a_ab.py. Run by hand, never
swept, on a stack whose home has the node program (run telemetry_custom_metrics there first).

    HPCB_OPERATOR=alcf HPCB_ALCF_MODEL=ergo HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards \
        python -m agentic run ab_diagnosis_with
"""
from agentic.harness.checks import wave3a_ab

SCENARIO = wave3a_ab.scenario_spec("diagnosis", "with")
