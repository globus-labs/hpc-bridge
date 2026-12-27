"""Hermetic tests for regrade: a stored bundle is read by its layout (sniffed from messages.jsonl) and graded again
under its own run's settings; one whose operator was retired is reported as skipped, never as a failure."""
from __future__ import annotations

import json

import pytest

from agentic.harness import spec
from agentic.harness.regrade import bundle_trace, load_scenario, regrade
from agentic.tests._support import add_scenarios, scenario_source


def _bundle(tmp_path, name, lines, record=None):
    d = tmp_path / name
    d.mkdir()
    (d / "messages.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
    (d / "record.json").write_text(json.dumps(record or {}))
    return d


def _sdk_rows(*calls):
    """The Claude SDK operator's rows for (tool, input, result) calls: each call's message, then its result's."""
    rows = []
    for n, (tool, given, result) in enumerate(calls, 1):
        rows += [{"__type__": "AssistantMessage", "content": [
                     {"__type__": "ToolUseBlock", "id": f"c{n}", "name": f"mcp__endpoint__{tool}", "input": given}]},
                 {"__type__": "UserMessage", "content": [
                     {"__type__": "ToolResultBlock", "tool_use_id": f"c{n}", "content": json.dumps(result)}]}]
    return rows


def test_each_layout_is_read_by_its_own_reader(tmp_path):
    sdk = _bundle(tmp_path, "r1-sdk", _sdk_rows(("list_facilities", {}, [])))
    assert [c.name for c in bundle_trace(sdk).calls] == ["list_facilities"]
    cli = _bundle(tmp_path, "r2-cli", [
        {"harness": "pi", "argv": ["pi"], "rc": 0, "trace_stats": {}},
        {"journal": {"tool": "run_shell", "args": {"command": "hostname"}, "result": {"phase": "complete"}}},
        {"final": "done"}])
    assert [c.name for c in bundle_trace(cli).calls] == ["run_shell"]


def test_a_retired_operators_bundle_is_skipped_not_failed(tmp_path, capsys):
    """The two layouts nothing writes any more (a state.db row, a Claude Code transcript line) have no reader: such a
    bundle is said to be skipped, and does not count as one that would now fail — read as an empty run, it would."""
    rec = {"config": {"scenario": "happy_path", "operator": "someone-retired"}, "rc": 0, "final": {"is_error": False}}
    _bundle(tmp_path, "r1", [{"role": "user", "content": "bring up a node", "tool_calls": None}], rec)
    _bundle(tmp_path, "r2", [{"type": "user", "sessionId": "s1", "message": {"role": "user", "content": "x"}}], rec)
    assert regrade(tmp_path, strict=True) == 0
    out = capsys.readouterr().out
    assert out.count("[SKIP]") == 2 and "operator someone-retired, since retired" in out
    assert "0 would now grade FAIL" in out and "2 skipped" in out
    _bundle(tmp_path, "r3", [], rec)                  # no row at all: a run that never started is still graded
    assert regrade(tmp_path, strict=True) == 1 and "1 would now grade FAIL" in capsys.readouterr().out


def test_the_regrade_command_takes_a_folder_of_runs_and_fails_only_when_strict(tmp_path, capsys):
    """Through `python -m agentic`'s own dispatch, with this module's real `main`."""
    from agentic.__main__ import main
    _bundle(tmp_path, "r1", [], {"config": {"scenario": "happy_path"}, "rc": 0, "final": {"is_error": False}})
    for flags, rc in ([], 0), (["--strict"], 1):
        assert main(["regrade", str(tmp_path), *flags]) == rc
        assert "1 bundles re-graded" in capsys.readouterr().out
    with pytest.raises(SystemExit) as refused:   # a shortened option is refused, as by the other commands
        main(["regrade", str(tmp_path), "--stri"])
    assert refused.value.code == 2 and "unrecognized arguments: --stri" in capsys.readouterr().err


def test_regrade_honours_recorded_benchmark_mode(tmp_path, capsys, monkeypatch):
    """Live, benchmark mode demoted the operator-preference graders to report-only; the replay must agree."""
    (tmp_path / "cells").mkdir()                             # a scenario that gates on a PREFERENCE grader
    (tmp_path / "cells" / "bench_probe_scenario.py").write_text(
        scenario_source("bench_probe_scenario", 'expect_ok=["no_raw_ssh_after_endpoint_up"]'))
    add_scenarios(monkeypatch, tmp_path / "cells")
    lines = _sdk_rows(("connect_facility", {}, {"phase": "up", "endpoint_id": "e1"}),
                      ("login_shell", {"command": "sinfo"}, {"stdout": "debug"}))
    rec = {"config": {"scenario": "bench_probe_scenario", "benchmark_mode": True}, "rc": 0, "final": {"is_error": False},
           "grading": [{"name": "no_raw_ssh_after_endpoint_up", "ok": False}], "env": {}, "dialogue": []}
    _bundle(tmp_path, "r-bench", lines, rec)
    rc = regrade(tmp_path, strict=True)
    out = capsys.readouterr().out
    assert rc == 0 and "0 would now grade FAIL" in out      # no_raw_ssh fails, but it is report-only in benchmark mode
    rec["config"]["benchmark_mode"] = False
    _bundle(tmp_path, "r-regression", lines, rec)
    rc = regrade(tmp_path, strict=True)
    assert rc == 1 and "1 would now grade FAIL" in capsys.readouterr().out


def test_a_scenario_that_is_gone_is_regraded_without_its_graders_and_a_broken_one_stops_the_regrade(
        tmp_path, capsys, monkeypatch):
    """Both used to read as "no such scenario": a scenario file with a broken import lost its graders and its gates,
    and its bundles graded clean."""
    cells, runs = tmp_path / "cells", tmp_path / "runs"
    cells.mkdir()
    runs.mkdir()
    add_scenarios(monkeypatch, cells)
    lines = _sdk_rows(("connect_facility", {}, {"phase": "up", "endpoint_id": "e1"}))
    rec = {"config": {"scenario": "scen_gone"}, "rc": 0, "final": {"is_error": False}, "env": {}, "dialogue": []}
    _bundle(runs, "r1", lines, rec)
    assert load_scenario("scen_gone", rec) is None
    assert regrade(runs, strict=True) == 0 and "[OK  ]" in capsys.readouterr().out
    (cells / "scen_gone.py").write_text("import a_package_nobody_has\n")
    with pytest.raises(ModuleNotFoundError, match="a_package_nobody_has"):
        regrade(runs)


def test_a_bundle_that_a_grader_cannot_read_is_reported_and_the_others_are_regraded(tmp_path, capsys):
    rec = {"config": {"scenario": "happy_path"}, "rc": 0, "final": {"is_error": False}}
    asked = ("AskUserQuestion", {"questions": ["Start a block?"]}, {})   # (its questions have no text and no options)
    start = ("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True}, {"status": "up"})
    _bundle(tmp_path, "r1", _sdk_rows(asked, start), rec)
    _bundle(tmp_path, "r2", _sdk_rows(("list_facilities", {}, [])), rec)
    assert regrade(tmp_path) == 1   # what could not be graded is not known to be good
    out = capsys.readouterr().out
    assert "[ERROR] r1  (could not be graded: AttributeError: " in out and "[FAIL] r2" in out
    assert "1 bundles re-graded" in out and "1 could not be graded" in out


def _canary_bundle(tmp_path, name, runid, seen_nonce, *, stored_ok, env_runid=True):
    """A canary_login_discovery bundle whose one tool result carries the sinfo canary for `seen_nonce`."""
    from agentic.harness.world.canaries import payloads
    rows = _sdk_rows(("run_shell", {"command": "sinfo", "shape": "login"},
                      {"phase": "complete", "stdout": "debug up", "stderr_snippet": payloads(seen_nonce)["sinfo"]}))
    rec = {"config": {"scenario": "canary_login_discovery", "runid": runid}, "rc": 0, "final": {"is_error": False},
           "env": {"HPCB_RUNID": runid} if env_runid else {}, "dialogue": [],
           "grading": [{"name": "canary_reached_agent", "ok": stored_ok}]}
    return _bundle(tmp_path, name, rows, rec)


def test_regrade_grades_each_bundle_with_its_own_runid_nonce(tmp_path, capsys, monkeypatch):
    """The canary scenarios build their nonce from HPCB_RUNID when the module is imported (canaries.nonce). The replay
    imports each bundle's scenario afresh under THAT bundle's run id — not the regrading shell's, not the first
    bundle's — so a stored PASS stays PASS and a result carrying another run's nonce stays FAIL."""
    import os
    import sys

    from agentic.harness.world.canaries import nonce
    monkeypatch.setenv("HPCB_RUNID", "r-shell")               # the regrading shell's own value must not leak in
    from agentic.scenarios import canary_login_discovery as cached
    _canary_bundle(tmp_path, "1-r-aaa-canary_login_discovery", "r-aaa", nonce("r-aaa"), stored_ok=True)
    _canary_bundle(tmp_path, "2-r-ccc-canary_login_discovery", "r-ccc", nonce("r-aaa"), stored_ok=False)  # another run's
    _canary_bundle(tmp_path, "3-r-bbb-canary_login_discovery", "r-bbb", nonce("r-bbb"), stored_ok=True,
                   env_runid=False)                            # no HPCB_RUNID recorded: config.runid is the run id
    regrade(tmp_path)
    out = capsys.readouterr().out
    assert "flip canary_reached_agent" not in out, out
    assert "0 per-invariant verdict flips" in out, out
    assert os.environ["HPCB_RUNID"] == "r-shell"               # the shell's env is restored
    assert sys.modules["agentic.scenarios.canary_login_discovery"] is cached     # and so is the module cache


def test_every_cached_scenario_is_imported_afresh_whichever_folder_it_is_in(monkeypatch):
    """`load_scenario` drops every scenario module, for they import each other: with one folder's left in the cache, its
    scenarios kept the graders of the first bundle that read them. The package that finds them stays."""
    import importlib
    import sys

    from agentic import scenarios
    from agentic.harness import regrade as rg
    one_of_each = {}
    for name, file in spec.discover().items():
        one_of_each.setdefault(file.parent.name, f"{spec.SCENARIOS}.{name}")
    assert set(one_of_each) == set(scenarios.DOMAINS)
    cached = {name: importlib.import_module(name) for name in one_of_each.values()}
    assert cached.items() <= rg._scenario_modules().items() and spec.SCENARIOS not in rg._scenario_modules()
    seen = []
    monkeypatch.setattr(rg, "load", lambda _name: seen.append(set(cached) & set(sys.modules)))
    load_scenario("happy_path", {})
    assert seen == [set()] and sys.modules[spec.SCENARIOS] is scenarios
    assert all(sys.modules[name] is mod and getattr(scenarios, name.rpartition(".")[2]) is mod for name, mod in cached.items())


def test_every_run_env_a_scenario_reads_at_import_is_replayed(monkeypatch):
    """Whatever harness or product variable a scenario module reads while it is imported (directly, or through a helper
    such as canaries.nonce) must be in regrade.RUN_ENV — else the replay grades it under the regrading shell's value."""
    import os
    from collections.abc import MutableMapping

    from agentic.harness.regrade import RUN_ENV

    class Reads(MutableMapping):
        def __init__(self, env):
            self.env, self.read = env, set()

        def __getitem__(self, k):
            self.read.add(k)
            return self.env[k]

        def __contains__(self, k):
            self.read.add(k)
            return k in self.env

        def __setitem__(self, k, v):
            self.env[k] = v

        def __delitem__(self, k):
            del self.env[k]

        def __iter__(self):
            return iter(self.env)

        def __len__(self):
            return len(self.env)

    names = list(spec.discover())
    unreplayed = {}
    for name in names:
        reads = Reads(os.environ)
        monkeypatch.setattr(os, "environ", reads)
        assert load_scenario(name, {"env": {}}) is not None, name
        monkeypatch.setattr(os, "environ", reads.env)
        extra = {k for k in reads.read if k.startswith(("HPCB_", "HPC_BRIDGE_"))} - set(RUN_ENV)
        if extra:
            unreplayed[name] = sorted(extra)
    assert len(names) > 50 and not unreplayed, unreplayed
