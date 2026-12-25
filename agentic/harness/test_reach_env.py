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
_REACH_TOOL = re.compile(r"\b(run_batch|submit_job|open_campaign|open_swarm|assign_node)\b")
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


# ---- the counterpart flags (HPCB_COUNTERPART_POOL, HPCB_COUNTERPART_REPL): off by default, set for a whole run -------

def test_the_counterpart_flags_reach_the_server_only_when_the_run_sets_them(harness_run, monkeypatch):
    for knob in ("HPCB_COUNTERPART_POOL", "HPCB_COUNTERPART_REPL"):
        monkeypatch.delenv(knob, raising=False)
    monkeypatch.setenv("HPC_BRIDGE_COUNTERPART_POOL", "1")   # the user's own shell: never a run's setting
    env = harness_run._scenario_server_env
    campaign = SimpleNamespace(TAGS=["fake", "campaign"])
    assert not [k for k in env(campaign) if "COUNTERPART" in k]
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "0")         # written as off
    assert not [k for k in env(campaign) if "COUNTERPART" in k]
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")
    got = env(campaign)
    assert got["HPC_BRIDGE_COUNTERPART_POOL"] == "1" and "HPC_BRIDGE_COUNTERPART_REPL" not in got
    monkeypatch.setenv("HPCB_COUNTERPART_REPL", "1")
    assert env(SimpleNamespace())["HPC_BRIDGE_COUNTERPART_REPL"] == "1"


def test_a_cell_that_does_not_apply_with_a_flag_is_skipped_with_a_bundle_that_says_so(harness_run, monkeypatch,
                                                                                    tmp_path, capsys):
    """campaign_stale_template_refused proves a guard of the pool's own user endpoint: there is none with the flag on.
    The cell is SKIPPED before anything connects, and its bundle records the flag and the reason."""
    import asyncio
    import json
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")
    monkeypatch.setenv("HPCB_RUNID", "t1")
    monkeypatch.setenv("HPCB_RUNS_DIR", str(tmp_path))
    monkeypatch.setattr(harness_run, "_install_topology", lambda: (_ for _ in ()).throw(AssertionError("it ran")))
    rc = asyncio.run(harness_run._run("campaign_stale_template_refused", "m", None, None, False, operator="script"))
    out = capsys.readouterr().out
    assert rc == 2 and "RESULT: SKIPPED" in out and "HPC_BRIDGE_COUNTERPART_POOL" in out
    (bundle,) = tmp_path.glob("*/record.json")
    rec = json.loads(bundle.read_text())
    assert rec["result"] == "SKIPPED" and rec["config"]["extra_env"]["HPC_BRIDGE_COUNTERPART_POOL"] == "1"
    assert rec["config"]["counterpart_flags"] == ["HPC_BRIDGE_COUNTERPART_POOL"]
    assert [g["name"] for g in rec["grading"]] == ["applies_with_the_flag"] and rec["grading"][0]["ok"] is False


# ---- the reach tools' guidance: the skill's reach.md, read where the reach tools are --------------------------------

def test_a_reach_cell_s_claude_operator_is_fed_reach_md_and_no_other_cell_is(harness_run):
    """SKILL.md leaves the reach tools' guidance to reach.md beside it (the token audit of 2026-12-16), which an agent
    reads when those tools are present. The Claude-SDK operator is fed the skill in its system prompt, so a reach cell
    (its server started with HPC_BRIDGE_REACH=1) is fed reach.md after it; every other cell, the default skill alone."""
    import runner
    repo = HERE.parents[1]
    skill = (repo / "skills" / "driving-hpc" / "SKILL.md").read_text()
    reach = (repo / "skills" / "driving-hpc" / "reach.md").read_text()
    on, off = (runner._system_prompt(repo, interactive=False, reach=r) for r in (True, False))
    assert skill in on and reach in on and on.index(skill) < on.index(reach)
    assert skill in off and reach not in off
    assert reach not in runner._system_prompt(repo, interactive=False, include_skill=False, reach=True)   # ablated
    assert 'reach=(extra_env or {}).get("HPC_BRIDGE_REACH") == "1"' in Path(runner.__file__).read_text()


def test_the_cli_hosts_get_the_whole_skill_as_other_hosts_md_installs_it(harness_run, tmp_path):
    import cli_runner
    repo = HERE.parents[1]
    cli_runner._install_skill(repo, tmp_path / "agents", tmp_path / "hermes")
    for d in ("agents", "hermes"):
        for name in ("SKILL.md", "reach.md"):
            assert (tmp_path / d / "driving-hpc" / name).read_text() == (
                repo / "skills" / "driving-hpc" / name).read_text(), (d, name)
    doc = (repo / "docs" / "user" / "other-hosts.md").read_text()
    assert "for f in SKILL.md reach.md" in doc
