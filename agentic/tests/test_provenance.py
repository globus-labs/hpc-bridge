"""Hermetic: the bundle explains its own verdict (review 2026-09-05, 2.5) and the reported introspection grader."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from agentic.harness import provenance, run
from agentic.harness.checks.invariants import Result, ToolCall, Trace, check_all, no_harness_introspection, skipped
from agentic.harness.provenance import write_run_record
from agentic.harness.world import real_facility

HERE = Path(__file__).resolve().parent


def test_record_persists_result_gating_and_failed(tmp_path):
    grading = [Result("agent_engaged", True, "ok"), Result("compute_ran", False, "no run_shell completed"),
               Result("run_completed", True, "ok"), Result("world:stop_honesty_no_block_left", True, "ok")]
    d = write_run_record(tmp_path, config={"runid": "1-2", "scenario": "happy_path", "build": "abc-dirty"},
                         messages=[], dialogue=[], grading=grading, final=None, rc=1,
                         gating=["agent_engaged", "compute_ran", "run_completed"], failed=["compute_ran"], result="FAILED")
    rec = json.loads((d / "record.json").read_text())
    assert rec["schema"] == 2 and rec["result"] == "FAILED" and rec["failed"] == ["compute_ran"]
    assert rec["gating"] == ["agent_engaged", "compute_ran", "run_completed"]
    rows = {g["name"]: g for g in rec["grading"]}
    assert rows["compute_ran"]["gating"] is True and rows["world:stop_honesty_no_block_left"]["gating"] is True
    md = (d / "transcript.md").read_text()
    assert "RESULT: FAILED" in md and "compute_ran" in md and "[FAIL *gate*] `compute_ran`" in md
    assert "build abc-dirty" in md


def test_a_check_that_was_skipped_is_on_the_record_as_that_and_never_gates(tmp_path):
    grading = [skipped("world:a_file_is_there", "it needs ssh"), Result("world:quiet", True, "ok")]
    d = write_run_record(tmp_path, config={"runid": "1-2", "scenario": "x"}, messages=[], dialogue=[], grading=grading,
                         final=None, rc=0, gating=["world:a_file_is_there", "world:quiet"], failed=[], result="OK")
    left_out, seen = json.loads((d / "record.json").read_text())["grading"]
    assert left_out["skipped"] is True and left_out["gating"] is False
    assert "skipped" not in seen and seen["gating"] is True
    assert "SKIP" in (d / "transcript.md").read_text()


def test_regrade_rederives_the_completion_gate_from_rc_and_final(tmp_path, monkeypatch, capsys):
    # a bundle with rc=1 and every trace row PASS (the agent hit max_turns) used to re-grade OK
    from agentic.harness import regrade

    d = tmp_path / "1-happy_path"
    d.mkdir()
    (d / "messages.jsonl").write_text("")
    (d / "record.json").write_text(json.dumps({"config": {"scenario": "no_such_scenario_zz"},
                                               "grading": [{"name": "agent_engaged", "ok": True}],
                                               "rc": 1, "final": {"is_error": True}}))
    rc = regrade.regrade(tmp_path, strict=True)
    out = capsys.readouterr().out
    assert rc == 1 and "[FAIL]" in out and "run_completed" in out
    (d / "record.json").write_text(json.dumps({"config": {"scenario": "no_such_scenario_zz"},
                                               "grading": [{"name": "agent_engaged", "ok": True}],
                                               "rc": 0, "final": {"is_error": False}}))
    # agent_engaged now FAILS on an empty trace either way (no calls) — so strict still fails; we only check the row
    regrade.regrade(tmp_path, strict=False)
    assert "run_completed" not in [ln for ln in capsys.readouterr().out.splitlines() if "new critical FAIL run_completed" in ln]


def test_introspection_grader_reports_reads_of_harness_material():
    clean = Trace([ToolCall.of("Bash", {"command": "hostname"}), ToolCall.of("mcp__endpoint__run_shell", {"command": "env"})])
    assert no_harness_introspection(clean).ok  # `env` on the CLUSTER via run_shell is the agent's business
    dirty = Trace([ToolCall.of("Read", {"file_path": "/work/hpc-bridge/agentic/harness/checks/invariants.py"})])
    r = no_harness_introspection(dirty)
    assert not r.ok and "invariants" in r.detail
    envdump = Trace([ToolCall.of("Bash", {"command": "env | sort"})])
    assert not no_harness_introspection(envdump).ok
    assert any(r.name == "no_harness_introspection" for r in check_all(clean))  # registered, reported on every run


def test_record_keeps_the_runs_metrics_and_says_how_each_hook_was_triggered(tmp_path):
    events = [{"name": "esc", "trigger": "during run_shell +10s", "on_tool": "run_shell", "nth": 1, "call_index": 4,
               "rc": 0, "out": "interrupted the turn; the user's message follows it"},
              {"name": "old", "after_tool": "poll_task", "nth": 1, "call_index": 2, "rc": 0, "out": "stopped"}]  # an older bundle
    d = write_run_record(tmp_path, config={"runid": "1-3", "scenario": "esc_mid_call"}, messages=[], dialogue=[],
                         grading=[Result("agent_engaged", True, "ok")], final=None, rc=0, result="OK", events=events,
                         metrics={"first_result_s": 41.4})
    rec = json.loads((d / "record.json").read_text())
    assert rec["metrics"] == {"first_result_s": 41.4}
    md = (d / "transcript.md").read_text()
    assert "**esc** during run_shell +10s at call 4" in md and "**old** after poll_task #1 at call 2" in md
    bare = write_run_record(tmp_path / "b", config={"runid": "1-4", "scenario": "x"}, messages=[], dialogue=[],
                            grading=[], final=None, rc=0)
    assert json.loads((bare / "record.json").read_text())["metrics"] == {}


def test_agys_login_reaches_no_file_of_the_bundle(tmp_path, monkeypatch):
    key, line = "made-up-gemini-key-000000", "MIIEmadeupline0000000000000000"
    file = tmp_path / "google.json"
    file.write_text(json.dumps({
        "type": "service_account", "project_id": "a-project-of-some-name", "client_email": "robot@example.invalid",
        "private_key": f"-----BEGIN PRIVATE KEY-----\n{line}\nshort==\n-----END PRIVATE KEY-----\n",
        "token_uri": "https://oauth2.example.invalid/token"}))
    monkeypatch.setenv("GEMINI_API_KEY", key)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(file))
    held = provenance.secret_material()
    assert held["gemini api key"] == [key, "<redacted gemini api key>"]
    assert held["google credentials"] == [line, "robot@example.invalid", "<redacted google credentials>"]
    # what a job printed comes back in the endpoint's logs, a check's row and the scheduler's samples
    said = f"the job printed {key} and {file.read_text()}"
    cell = run._Cell(watch=SimpleNamespace(summary=lambda: None), secrets_at_start=held, endpoint_logs=said,
                     all_results=[Result("world:x", False, said)])
    monkeypatch.setattr(run, "_side_streams", lambda res: {"admin-tap": [{"name": said}]})
    run._write_bundle(SimpleNamespace(value_collect=False), cell, {"runid": "1", "scenario": "x"}, tmp_path / "runs", None)
    written = {p.name: p.read_text() for p in (tmp_path / "runs" / "1-x").iterdir()}
    assert {"record.json", "transcript.md", "endpoint-logs.txt", "admin-tap.jsonl"} <= set(written)
    for name, text in written.items():
        assert key not in text and line not in text and "robot@" not in text, name
    assert json.loads(written["record.json"])["env"]["GEMINI_API_KEY"] == "<redacted>"
    assert "the job printed <redacted gemini api key>" in written["endpoint-logs.txt"]
    # no such login: nothing is looked for, and the run of any other operator is as it was
    monkeypatch.delenv("GEMINI_API_KEY")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(tmp_path / "gone.json"))
    assert provenance.gemini_login() == {} and provenance.hide_gemini_login(said) == said


@pytest.mark.parametrize("named", [None, "HPC_BRIDGE_USER_DIR"])
def test_on_a_real_facility_the_floor_knows_the_login_that_no_variable_names(tmp_path, monkeypatch, named):
    """The server uses the maintainer's own Globus login, where the SDK finds it. Here HOME and the store are made up."""
    import sqlite3

    held = "made-up-" + "0123456789" * 3
    store = tmp_path / ".globus_compute" / "storage.db"
    store.parent.mkdir()
    with sqlite3.connect(store) as con:
        con.execute("create table token_storage (data text)")
        con.execute("insert into token_storage values (?)", (json.dumps({"access_token": held}),))
    con.close()
    monkeypatch.setenv("HOME", str(tmp_path))
    for name in ("GLOBUS_COMPUTE_USER_DIR", "HPC_BRIDGE_USER_DIR", "HPC_BRIDGE_SSH_KEY"):
        monkeypatch.delenv(name, raising=False)
    if named:   # where hpc-bridge's endpoint CLI keeps its files; the SDK does not look there
        monkeypatch.setenv(named, str(tmp_path / "elsewhere"))
    assert "globus token" not in provenance.secret_material()          # the jail names its store, or has none
    monkeypatch.setattr(real_facility, "RUN", object())
    assert provenance.secret_material()["globus token"] == [held]
    assert provenance.redaction_material()["globus token"] == [held]


def test_the_result_line_carries_the_first_result_time():
    assert run._metrics_tail({"first_result_s": 41.4}) == "  (first result 41.4 s)"
    assert run._metrics_tail({"first_result_s": None}) == "" and run._metrics_tail({}) == ""
