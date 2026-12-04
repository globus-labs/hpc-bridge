"""The reach tools are opt-in (HPC_BRIDGE_REACH=1, read once at the server's start). A scenario about reach work runs
its server with them; every other cell runs the product's default, reach off. One place decides it, from the
scenario's TAGS: run._scenario_server_env (hermetic)."""
from __future__ import annotations

import importlib
import re
import sys
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
SCENARIOS_DIR = HERE.parent / "scenarios"
# a reach tool by a name nothing else uses (`status` and `cancel` are also result keys)
_REACH_TOOL = re.compile(r"\b(run_batch|submit_job|export_handoff|open_campaign|open_swarm|assign_node)\b")


def test_a_scenario_tagged_for_reach_work_gets_the_reach_tools_and_no_other_does(harness_run):
    env = harness_run._scenario_server_env
    assert env(SimpleNamespace(TAGS=["fake", "batch", "scripted"])) == {"HPC_BRIDGE_REACH": "1"}
    assert env(SimpleNamespace(TAGS=["fake", "swarm"], EXTRA_ENV={"HPC_BRIDGE_SYNC_WAIT_S": "10"})) == {
        "HPC_BRIDGE_SYNC_WAIT_S": "10", "HPC_BRIDGE_REACH": "1"}
    assert env(SimpleNamespace(TAGS=["fake", "stop"])) is None
    assert env(SimpleNamespace(TAGS=["fake"], EXTRA_ENV={"HPC_BRIDGE_TEARDOWN_WAIT_S": "1"})) == {
        "HPC_BRIDGE_TEARDOWN_WAIT_S": "1"}
    assert env(SimpleNamespace()) is None


def test_every_scenario_that_names_a_reach_tool_is_tagged_for_reach_work(harness_run, monkeypatch):
    monkeypatch.syspath_prepend(str(SCENARIOS_DIR))
    untagged = []
    for path in sorted(SCENARIOS_DIR.glob("*.py")):
        if path.stem.startswith("_") or not _REACH_TOOL.search(path.read_text()):
            continue
        scen = sys.modules.get(path.stem) or importlib.import_module(path.stem)
        if "HPC_BRIDGE_REACH" not in (harness_run._scenario_server_env(scen) or {}):
            untagged.append(path.stem)
    assert untagged == [], f"these scenarios use reach tools but run without them (tag them: {harness_run.REACH_TAGS})"
