"""The Tandem Fault A/B, 16 workers, the hierarchical arm: an agent that may start others, with telemetry, wait_for, advertised services and swarm leads. The
task, the faults and the checks are harness/tandem/cell.py's, the same as ab_tandem_flat_n16's."""
from agentic.harness.tandem import cell

SCENARIO = cell.scenario_spec("hierarchical", 16)
