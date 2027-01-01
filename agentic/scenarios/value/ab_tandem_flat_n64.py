"""The Tandem Fault A/B, 64 workers, the flat arm: one agent, which reads logs and polls at both facilities. The
task, the faults and the checks are harness/tandem/cell.py's, the same as ab_tandem_hierarchical_n64's."""
from agentic.harness.tandem import cell

SCENARIO = cell.scenario_spec("flat", 64)
