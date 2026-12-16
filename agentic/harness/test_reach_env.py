"""The tools that start reach work are opt-in (HPC_BRIDGE_REACH=1, read once at the server's start). A scenario about
reach work runs its server with them; every other cell runs the product's default, reach off. One place decides it,
from the scenario's TAGS: run._scenario_server_env (hermetic)."""
from __future__ import annotations

import importlib
import re
import sys
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
SCENARIOS_DIR = HERE.parent / "scenarios"
# the tools a reach-off server does not register: those that START reach work (status and cancel, which manage it, are
# always there; run_shell's hidden node= and confirm_spend= are too common a word to find this way)
_REACH_TOOL = re.compile(r"\b(run_batch|submit_job|export_handoff|open_campaign|open_swarm|assign_node)\b")
_DEFAULT_PATH = ("hand_batch_job", "mep_hand_batch_job", "mep_hand_batch_job_ask")   # a hand sbatch: the REPL path


def test_a_scenario_tagged_for_reach_work_gets_the_reach_tools_and_no_other_does(harness_run, monkeypatch):
    monkeypatch.delenv("HPCB_TARGET_CAPS", raising=False)
    env = harness_run._scenario_server_env
    off = {"HPC_BRIDGE_STEWARDS": "0"}   # set off, explicitly, on every profile but the stewards' own (on by default)
    assert env(SimpleNamespace(TAGS=["fake", "batch", "scripted"])) == {"HPC_BRIDGE_REACH": "1", **off}
    assert env(SimpleNamespace(TAGS=["fake", "swarm"], EXTRA_ENV={"HPC_BRIDGE_SYNC_WAIT_S": "10"})) == {
        "HPC_BRIDGE_SYNC_WAIT_S": "10", "HPC_BRIDGE_REACH": "1", **off}
    assert env(SimpleNamespace(TAGS=["fake", "stop"])) == off
    assert env(SimpleNamespace(TAGS=["fake"], EXTRA_ENV={"HPC_BRIDGE_TEARDOWN_WAIT_S": "1"})) == {
        "HPC_BRIDGE_TEARDOWN_WAIT_S": "1", **off}
    assert env(SimpleNamespace()) == off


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


def test_the_hand_sbatch_scenarios_run_the_default_product_path(harness_run, monkeypatch):
    monkeypatch.syspath_prepend(str(SCENARIOS_DIR))
    for name in _DEFAULT_PATH:
        scen = sys.modules.get(name) or importlib.import_module(name)
        assert "HPC_BRIDGE_REACH" not in (harness_run._scenario_server_env(scen) or {}), name
