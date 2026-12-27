"""spec.py: what a scenario may set, the rule that refuses a misspelt setting, and all of the scenario files under it."""
from __future__ import annotations

import ast
import asyncio
import dataclasses
import importlib
import subprocess
import sys
from types import SimpleNamespace

import pytest

from agentic.harness import spec
from agentic.harness.checks.invariants import Trace, check_all
from agentic.harness.operators import script_runner
from agentic.harness.spec import Checks, PromptPhase, ScenarioSpec, ScriptPhase, UnknownScenario, UnknownSetting, load
from agentic.tests._support import AGENTIC, HARNESS, REPO

NAMES = list(spec.discover())


def _module(tmp_path, monkeypatch, source: str, name: str = "a_cell"):
    """A scenario file of its own, imported."""
    (tmp_path / f"{name}.py").write_text(source)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, name, raising=False)
    return importlib.import_module(name)


# ---- every scenario file ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", NAMES)
def test_every_scenario_loads_and_its_spec_holds_what_the_file_sets(name):
    s = load(name)
    mod = sys.modules[f"{spec.SCENARIOS}.{name}"]
    assert s.name == name
    if hasattr(mod, "SCENARIO"):
        assert s is mod.SCENARIO
        return
    for f in dataclasses.fields(ScenarioSpec):
        attr = f.name.upper()
        if attr in ("NAME", "SCRIPT") or not hasattr(mod, attr):
            continue
        assert getattr(s, f.name) is getattr(mod, attr), attr
    script = getattr(mod, "SCRIPT", None)
    assert s.script is (script if callable(script) else None)


def test_the_unused_constants_are_still_there_and_still_unused():
    for name, attr in spec.UNUSED_CONSTANTS:
        load(name)
        mod = sys.modules[f"{spec.SCENARIOS}.{name}"]
        assert hasattr(mod, attr) and attr not in spec._names_used(mod), (name, attr)


def test_every_setting_the_harness_reads_is_a_field():
    """`scen.x` in the harness, and `getattr(mod, "X", …)` in the host's tools: x is a setting, so a scenario may set it."""
    read = set()
    known = {f.name for f in dataclasses.fields(ScenarioSpec)} | {n for n, v in vars(ScenarioSpec).items() if isinstance(v, property)}
    for path in [*HARNESS.rglob("*.py"), *AGENTIC.glob("*.py")]:
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "scen":
                read.add(node.attr)
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "getattr"
                    and isinstance(node.args[0], ast.Name) and node.args[0].id in ("scen", "mod")
                    and isinstance(node.args[1], ast.Constant) and str(node.args[1].value).isupper()):
                read.add(str(node.args[1].value).lower())
    assert {"prompt", "expect_ok", "requires"} <= read <= known, read - known


# ---- the rule -----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("source", "attr", "nearest"), [
    ("REQUIERS = {'nodes': 2}\n", "REQUIERS", "REQUIRES"),                          # two letters swapped
    ("EXPECT_0K = ['compute_ran']\n", "EXPECT_0K", "EXPECT_OK"),                    # one letter wrong
    ("PROMT = 'run it'\nPHASES = [PROMT]\n", "PROMT", "PROMPT"),                    # one missing, and the file uses it
    ("EXTRA_INVARIANT = []\n", "EXTRA_INVARIANT", "EXTRA_INVARIANTS"),              # the singular
    ("async def SCRIPTS(ops): ...\n", "SCRIPTS", "SCRIPT"),                         # a function is a setting too
    ("COOLDOWN_SECONDS = 60\n", "COOLDOWN_SECONDS", "COOLDOWN_S"),                  # another word for one
    ("SETPU = ['true']\n", "SETPU", "SETUP"),                                       # too short to score as close
    ("globals().update(TARGTES=['fake'])\n", "TARGTES", "TARGETS"),                 # set without being written there
])
def test_a_misspelt_setting_is_refused_by_name(tmp_path, monkeypatch, source, attr, nearest):
    with pytest.raises(UnknownSetting, match=rf"'a_cell' sets {attr}, .*\b{nearest}\b"):
        ScenarioSpec.from_module(_module(tmp_path, monkeypatch, source))


def test_a_setting_that_does_not_exist_is_refused_though_nothing_is_spelled_like_it(tmp_path, monkeypatch):
    with pytest.raises(UnknownSetting, match="WAIT_FOR_DRAIN, which is no setting, and nothing in the file uses it"):
        ScenarioSpec.from_module(_module(tmp_path, monkeypatch, "PROMPT = 'x'\nWAIT_FOR_DRAIN = True\n"))


def test_a_constant_of_the_file_s_own_is_let_through(tmp_path, monkeypatch):
    _module(tmp_path, monkeypatch, "ROWS = 3\nTASK = ROWS\n", "a_sibling")
    s = ScenarioSpec.from_module(_module(tmp_path, monkeypatch, """\
from a_sibling import TASK
TAG = "v1"                      # as close to TAGS as a real scenario comes
MARK = "hpcb-done"
_REQUIERS = 1                   # private: not looked at
Requires = 2
def said(t): return MARK in t   # used by a grader, not at import
PROMPT = f"{TASK} rows of {TAG}"
"""))
    assert s == ScenarioSpec(name="a_cell", prompt="3 rows of v1")


def test_a_script_that_is_text_is_the_scenario_s_own(tmp_path, monkeypatch):
    mod = _module(tmp_path, monkeypatch, "SCRIPT = '#!/bin/sh'\nPROMPT = f'submit {SCRIPT}'\n")
    assert ScenarioSpec.from_module(mod).script is None


# ---- the typed form -----------------------------------------------------------------------------------------------

_DECLARES = "from agentic.harness.spec import ScenarioSpec, script_scenario\nasync def SCRIPT(ops): ...\n"


def test_a_scenario_that_declares_itself_is_read_as_it_stands(tmp_path, monkeypatch):
    mod = _module(tmp_path, monkeypatch, _DECLARES + """\
WAIT_FOR_DRAIN = True           # a constant beside it is the file's own: nothing guesses what it was meant for
SCENARIO = script_scenario(name="a_cell", script=SCRIPT, tags=("batch",))
""")
    s = ScenarioSpec.from_module(mod)
    assert s is mod.SCENARIO and s.script is mod.SCRIPT
    assert (s.operators, s.max_turns, s.prompt, s.scripted, s.reach) == (("script",), 1, "", True, True)


@pytest.mark.parametrize(("source", "error", "says"), [
    ("SCENARIO = {'name': 'a_cell'}\n", TypeError, "SCENARIO is a dict, not a ScenarioSpec"),
    ("SCENARIO = ScenarioSpec(name='another')\n", ValueError, "named 'another', and a scenario's name is its file's"),
    ("SCENARIO = ScenarioSpec(name='a_cell')\nEXPECT_OK = []\nSETUP = []\n", UnknownSetting, "sets EXPECT_OK, SETUP beside"),
    ("SCENARIO = ScenarioSpec(name='a_cell', requiers={})\n", TypeError, "requiers"),
])
def test_a_declaration_that_would_be_misread_is_refused(tmp_path, monkeypatch, source, error, says):
    with pytest.raises(error, match=says):
        ScenarioSpec.from_module(_module(tmp_path, monkeypatch, _DECLARES + source))


def test_a_phase_reads_the_same_as_a_record_and_in_the_older_forms():
    async def session(ops): ...

    def asked(t): return True
    for older, record in (
        ("go", PromptPhase("go")),
        ({"prompt": asked, "when": asked, "premise": True}, PromptPhase(asked, when=asked, premise=True)),
        ({"script": session, "operator": "script", "server": "previous"}, ScriptPhase(session, server="previous")),
    ):
        assert spec.as_phase(older) == spec.as_phase(record) == record
    with pytest.raises(TypeError, match="sever"):
        spec.as_phase({"script": session, "sever": "previous"})
    with pytest.raises(ValueError, match="not 'pi'"):
        spec.as_phase({"script": session, "operator": "pi"})


def test_every_row_a_preset_names_is_one_every_run_has():
    rows = {r.name for r in check_all(Trace([]))}
    presets = {name: value for name, value in vars(Checks).items() if name.isupper()}
    assert presets and all(set(preset) <= rows and len(set(preset)) == len(preset) for preset in presets.values()), presets


def test_the_script_operator_s_handle_has_all_that_a_scenario_is_promised():
    promised = {name for name in vars(spec.ScriptOps) if not name.startswith("_")}
    own = vars(script_runner.ScriptOps)
    assert {"call", "say", "abort", "wait_until"} <= promised
    assert promised - set(own) == {"wait_until"}     # nothing left as the protocol's empty body


class _Clock(spec.ScriptOps):
    """A handle whose sleep moves the clock `wait_until` reads."""

    now = 0.0

    async def sleep(self, seconds):
        self.now += seconds


def _wait(monkeypatch, pred, **limits):
    ops = _Clock()
    monkeypatch.setattr(spec, "time", SimpleNamespace(monotonic=lambda: ops.now))
    return asyncio.run(ops.wait_until(lambda: pred(ops.now), **limits)), ops.now


def test_a_script_waits_until_its_question_is_answered(monkeypatch, capsys):
    assert _wait(monkeypatch, lambda now: "up", timeout_s=60) == ("up", 0)                  # no wait it did not need
    assert _wait(monkeypatch, lambda now: now >= 15 and "up", timeout_s=60) == ("up", 15)

    async def rows(now):
        return [1, 2] if now >= 4 else []
    assert _wait(monkeypatch, rows, timeout_s=60, interval_s=2, label="two rows") == ([1, 2], 4)
    assert capsys.readouterr().out == "  … waiting for two rows (at most 60 s)\n"


def test_a_wait_in_vain_returns_the_last_answer_and_asks_once_more_when_the_time_is_up(monkeypatch):
    asked = []
    assert _wait(monkeypatch, lambda now: asked.append(now), timeout_s=12) == (None, 12)
    assert asked == [0, 5, 10, 12]
    assert _wait(monkeypatch, lambda now: now >= 12 and "just in time", timeout_s=12) == ("just in time", 12)


# ---- discover -----------------------------------------------------------------------------------------------------

def test_a_scenario_is_found_in_any_folder_and_by_one_name_only(tmp_path):
    for file in ("top.py", "a/one.py", "a/_shared.py", "b/two.py", "b/__init__.py"):
        (tmp_path / file).parent.mkdir(exist_ok=True)
        (tmp_path / file).touch()
    assert spec.discover(tmp_path) == {"one": tmp_path / "a/one.py", "top": tmp_path / "top.py", "two": tmp_path / "b/two.py"}
    (tmp_path / "b" / "one.py").touch()
    with pytest.raises(ValueError, match=r"two scenarios are called one: .*a/one\.py and .*b/one\.py"):
        spec.discover(tmp_path)


# ---- load ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw", ["happy_path", "happy-path", "happy_path.", "happy_path.py",
                                 "agentic/scenarios/core/happy_path.py", " happy_path "])
def test_load_takes_the_forms_a_command_line_gives(raw):
    assert load(raw).name == "happy_path"


@pytest.mark.parametrize("raw", ["no_such_scenario", "", ".", "happy_path.x", "../../etc", "core", "__init__"])
def test_an_unknown_scenario_is_a_named_error(raw):
    with pytest.raises(UnknownScenario, match="unknown scenario"):
        load(raw)


def test_an_import_that_fails_inside_a_scenario_is_not_an_unknown_scenario(tmp_path, monkeypatch):
    package = tmp_path / "cells"
    package.mkdir()
    (package / "broken.py").write_text("import a_package_nobody_has\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(spec, "SCENARIOS", "cells")
    with pytest.raises(ModuleNotFoundError, match="a_package_nobody_has"):
        load("broken")


def test_it_imports_on_the_host():
    """The host has no agent SDK, no MCP client and no Docker library: spec.py brings none of them in, nor any module of
    the harness's own."""
    code = ("import sys, agentic.harness.spec; print(sorted(m for m in sys.modules if m.split('.')[0] in "
            "('claude_agent_sdk', 'mcp', 'docker', 'hpc_bridge') or m.startswith('agentic.harness.')))")
    r = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True, timeout=60, check=True)
    assert r.stdout.strip() == "['agentic.harness.spec']"


def test_the_grading_of_a_run_imports_without_the_agent_sdk():
    """An operator that is not Claude's is graded where the SDK is not installed."""
    code = "import sys; sys.modules['claude_agent_sdk'] = None; import agentic.harness.grading"
    r = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr


# ---- what a spec says about its scenario --------------------------------------------------------------------------

def compute_ran(t): ...


@pytest.mark.parametrize(("settings", "nodes"), [
    ({}, 0), ({"extra_invariants": [compute_ran]}, 1), ({"needs_compute_node": True}, 1), ({"needs_compute_node": 3}, 3),
    ({"needs_compute_node": False, "extra_invariants": [compute_ran]}, 0), ({"needs_compute_node": -1}, 0),
])
def test_needs_nodes_is_what_it_says_else_what_it_grades(settings, nodes):
    assert ScenarioSpec(name="x", **settings).needs_nodes == nodes


def test_who_can_drive_a_scenario_and_with_which_tools():
    happy, batch, persona = load("happy_path"), load("batch_row_srun"), load("gated_provision")
    both = load("batch_fanout_collect")   # an agent's cell the script operator can drive as well
    assert (happy.reach, batch.reach, both.reach) == (False, True, True)
    assert (happy.scripted, batch.scripted, both.scripted) == (False, True, False) and both.script is not None
    assert (happy.needs_a_person, persona.needs_a_person) == (False, True)


def test_the_verdict_s_rows_unset_and_empty_are_two_things():
    assert ScenarioSpec(name="x").expect_ok is None and ScenarioSpec(name="x", expect_ok=[]).expect_ok == []


def test_a_spec_cannot_be_changed():
    with pytest.raises(dataclasses.FrozenInstanceError):
        ScenarioSpec(name="x").prompt = "y"  # type: ignore[misc]
