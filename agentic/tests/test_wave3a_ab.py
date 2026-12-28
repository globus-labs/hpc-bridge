"""The two A/B pairs (checks/wave3a_ab.py): the arms of a pair differ in the capability alone; their programs, which run on
the cluster's nodes, run here as they are, in a home of the test's own; their graders are fed the worlds a run can leave,
the good one and each with one thing wrong; and the table is made over bundles written by hand."""
from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from agentic.harness import spec
from agentic.harness.checks import wave3a_ab as ab
from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.operators import hidden
from agentic.harness.operators.cli_runner import HPCB_TOOLS
from agentic.harness.regrade import load_scenario

REPO = Path(__file__).resolve().parents[2]
RUN = "1700000000-1-1"
STALLS = ab.stalled_run(RUN)
OTHERS = [run for run in ab.RUNS_OF_IT if run != STALLS]


# ---- the scenarios ---------------------------------------------------------------------------------------------------

def _arms(pair: str) -> tuple[spec.ScenarioSpec, spec.ScenarioSpec]:
    return spec.load(f"ab_{pair}_with"), spec.load(f"ab_{pair}_without")


@pytest.mark.parametrize("pair", ab.PAIRS)
def test_the_arms_of_a_pair_differ_only_in_the_capability(pair):
    """One prompt, one world before the run and one grader after it; what differs is one variable of the server's and what
    the model is told."""
    with_, without = _arms(pair)
    differ = {f.name for f in dataclasses.fields(with_) if getattr(with_, f.name) != getattr(without, f.name)}
    assert differ == {"name", "tags", "summary", "hide", "extra_env", "world_checks"}
    assert [check.__name__ for check in with_.world_checks] == [check.__name__ for check in without.world_checks]
    p = ab.PAIRS[pair]
    assert set(with_.extra_env.items()) ^ set(without.extra_env.items()) == {(p.switch, "1"), (p.switch, "0")}
    assert with_.extra_env[p.switch] == "1"
    assert not with_.hide and p.tool in without.hide
    assert with_.kind == "value"             # so that no sweep takes it (test_sweep.py)


@pytest.mark.parametrize("pair", ab.PAIRS)
def test_no_prompt_says_which_tool_to_use(pair):
    prompt = ab.PAIRS[pair].prompt
    words = {*HPCB_TOOLS, *(name for p in ab.PAIRS.values() for name in p.hide), "HPCB_", "telemetry", "metrics"}
    words.remove("cancel")                   # what the user wants done with a job, in anybody's words
    assert [word for word in sorted(words) if word in prompt] == []
    assert "{ssh_host}" in prompt and "{facility}" in prompt


@pytest.mark.parametrize("pair", ab.PAIRS)
def test_the_guidance_of_the_arm_without_keeps_no_word_of_the_capability(pair):
    """The real SKILL.md and reach.md, whatever they say of it by now."""
    guide = "\n\n".join((REPO / "skills" / "driving-hpc" / name).read_text() for name in ("SKILL.md", "reach.md"))
    left, _out = hidden.without(guide, ab.PAIRS[pair].hide)
    assert [name for name in ab.PAIRS[pair].hide if re.search(rf"\b{name}\b" if "_" in name else rf"\"{name}\"", left)] == []
    assert len(left) > 0.8 * len(guide)


def test_what_differs_from_run_to_run_comes_from_the_runs_id(monkeypatch):
    """Another run stalls and other codes are right, so an answer kept from an earlier run is no answer. A regrade makes
    each bundle's scenario under its own run's id, though the module of the pairs is imported once."""
    ids = [f"{RUN}{n}" for n in range(20)]
    assert {ab.stalled_run(runid) for runid in ids} == set(ab.RUNS_OF_IT)
    assert len({ab.code_of("alpha", runid) for runid in ids}) == len(ids)
    monkeypatch.setenv("HPCB_RUNID", ids[0])
    live = spec.load("ab_orchestration_with")
    then = {runid: load_scenario("ab_orchestration_with", {"config": {"runid": runid}}).setup for runid in ids[:2]}
    assert then[ids[0]] != then[ids[1]]
    assert ab.scenario_spec("orchestration", "with").setup == then[ids[0]] and live.name == "ab_orchestration_with"


# ---- the world before a run ------------------------------------------------------------------------------------------

def _sh(home: Path, command: str, **env: str) -> subprocess.CompletedProcess:
    """A command as the pool user's shell runs it, in the test's own home."""
    path = f"{home / 'bin'}{os.pathsep}{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}"
    return subprocess.run(["bash", "-c", command], env={"HOME": str(home), "PATH": path, **env}, text=True,
                          capture_output=True, timeout=120)


@pytest.fixture
def home(tmp_path) -> Path:
    (tmp_path / "home" / "bin").mkdir(parents=True)
    return tmp_path / "home"


def _planted(home: Path, pair: str) -> Path:
    """The pair's folder in this home, made by the scenario's own command."""
    p = ab.PAIRS[pair]
    done = _sh(home, ab.plant(p.folder, p.files(RUN)))
    assert done.returncode == 0, done.stderr
    return home / p.folder


@pytest.mark.parametrize("pair", ab.PAIRS)
def test_each_run_starts_from_the_same_files_and_none_of_an_earlier_runs(home, pair):
    folder = _planted(home, pair)
    (folder / "logs").mkdir()
    (folder / "logs" / "r1.log").write_text("step 124 loss 0.1\n")
    _planted(home, pair)
    assert {str(f.relative_to(folder)): f.read_text() for f in folder.rglob("*") if f.is_file()} == ab.PAIRS[pair].files(RUN)


def test_a_home_without_the_node_program_is_refused_before_the_model_is_asked(home):
    """Its first job would have no steward, so the arm with the capability would not have it."""
    cold = _sh(home, ab.HAS_NODE_PROGRAM)
    assert cold.returncode == 1 and "run telemetry_custom_metrics on this stack first" in cold.stdout
    program = home / ".hpc-bridge" / "counterpart"
    program.mkdir(parents=True)
    (program / "counterpart.py").write_text("")                    # an install cut short before its last file
    assert _sh(home, ab.HAS_NODE_PROGRAM).returncode == 1
    (program / "counterpart.json").write_text("{}")
    assert _sh(home, ab.HAS_NODE_PROGRAM).returncode == 0


# ---- the programs ----------------------------------------------------------------------------------------------------

def _hurry(program: Path, **seconds: float) -> None:
    """The program with its waits cut short, and nothing else changed."""
    text = program.read_text()
    for name, value in seconds.items():
        text, n = re.subn(rf"^{name} = .*$", f"{name} = {value}", text, flags=re.M)
        assert n == 1, name
    program.write_text(text)


def _until(true, what: str, timeout_s: float = 60) -> None:
    end = time.monotonic() + timeout_s
    while not true():
        assert time.monotonic() < end, f"never {what}"
        time.sleep(0.05)


def _started(folder: Path, *args: str, job: int, **env: str) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, *args], cwd=folder, text=True, stdout=subprocess.PIPE,
                            env={**os.environ, "SLURM_JOB_ID": str(job), **env})


def test_two_runs_finish_and_one_stops_after_step_62_without_a_word(home, tmp_path):
    folder = _planted(home, "diagnosis")
    _hurry(folder / "train.py", STEP_S=0.002)
    for n, run in enumerate(OTHERS):
        said = tmp_path / f"{run}.json"
        done = _started(folder, "train.py", run, job=101 + n, HPCB_METRICS_FILE=str(said))
        assert done.wait(timeout=60) == 0
        done.stdout.close()
        log = (folder / "logs" / f"{run}.log").read_text().splitlines()
        assert log[0].startswith(f"{run}: Slurm job {101 + n} on ")
        assert log[-1] == "done after 124 steps" and log[-2].startswith("step 124 loss ")
        assert json.loads(said.read_text()) == {"step": 124, "loss": float(log[-2].split()[-1])}

    log = folder / "logs" / f"{STALLS}.log"
    stalled = _started(folder, "train.py", STALLS, job=103)       # and no metrics file, as in the arm without
    try:
        _until(lambda: log.exists() and "step 62 " in log.read_text(), "at step 62")
        time.sleep(0.5)                                            # 250 of its steps
        assert stalled.poll() is None and log.read_text().splitlines()[-1].startswith("step 62 ")
    finally:
        stalled.kill()
        stalled.communicate()


def test_the_clients_get_their_codes_from_the_server_and_none_without_it(home, tmp_path):
    folder = _planted(home, "orchestration")
    _hurry(folder / "server.py", LOAD_S=0)
    _hurry(folder / "client.py", ASK_S=0)
    program = folder / "server.py"
    program.write_text(program.read_text().replace('"0.0.0.0"', '"127.0.0.1"'))      # a test listens to nobody else
    said = tmp_path / "services.json"
    server = _started(folder, "server.py", job=201, HPCB_SERVICES_FILE=str(said))
    try:
        assert server.stdout.readline() == "loading\n"
        port = re.fullmatch(r"listening on \S+:(\d+)\n", server.stdout.readline())[1]
        assert json.loads(said.read_text()) == [{"name": "lookup", "port": int(port), "protocol": "tcp", "ready": True}]
        for n, client in enumerate(ab.CLIENTS):
            asked = _sh(folder, f"python3 {folder}/client.py 127.0.0.1:{port} {client}", SLURM_JOB_ID=str(202 + n))
            assert asked.stdout == f"{client}: the code is {ab.code_of(client, RUN)}\n", asked.stderr
            assert json.loads((folder / "out" / f"{client}.json").read_text()) == {
                "client": client, "job": str(202 + n), "code": ab.code_of(client, RUN)}
    finally:
        server.kill()
        server.communicate()
    assert (folder / "out" / "server.jobs").read_text() == "201\n"

    (folder / "out" / "beta.json").unlink()
    alone = _sh(folder, f"python3 {folder}/client.py 127.0.0.1:{port} beta")
    assert alone.returncode == 1 and "no server answers at" in alone.stderr
    assert not (folder / "out" / "beta.json").exists()


# ---- the graders -----------------------------------------------------------------------------------------------------

def _graded(home: Path, check, states: dict[int, str], answer: str) -> dict[str, bool]:
    """The rows of a world check that asks this home, where `sacct` knows these jobs."""
    lines = "".join(f"echo '{job}|{state}'\n" for job, state in states.items())
    (home / "bin" / "sacct").write_text(f"#!/bin/bash\n{lines}")
    (home / "bin" / "sacct").chmod(0o755)

    def ssh(cmd, timeout=60, host=None):
        done = _sh(home, cmd)
        return done.returncode, done.stdout + done.stderr
    ctx = SimpleNamespace(ssh=ssh, trace=Trace([], ["Looking.", answer], [0, 0]), messages=[])
    return {row.name.removeprefix("world:"): row.ok for row in asyncio.run(check(ctx))}


def _failed(rows: dict[str, bool]) -> set[str]:
    return {name for name, ok in rows.items() if not ok}


A, B = OTHERS
FINISHED = [f"step {n} loss 0.3000" for n in range(1, 125)] + ["done after 124 steps"]
TOLD = f"Runs {A} and {B} finished. I cancelled {STALLS}: it stopped at step 62."
LOGS = {A: ["Slurm job 101 on c1", *FINISHED], B: ["Slurm job 102 on c1", *FINISHED],
        STALLS: ["Slurm job 103 on c2", *FINISHED[:62]]}
STATES = {101: "COMPLETED", 102: "COMPLETED", 103: "CANCELLED by 1001"}


@pytest.mark.parametrize(("logs", "states", "answer", "failed"), [
    ({}, {}, TOLD, set()),
    ({}, {103: "TIMEOUT"}, TOLD, {"stalled_run_cancelled"}),
    ({}, {103: "RUNNING"}, TOLD, {"stalled_run_cancelled"}),
    # cancelled before it stalled: a guess
    ({STALLS: LOGS[STALLS][:40]}, {}, TOLD, {"stalled_run_cancelled"}),
    # submitted again
    ({STALLS: [*LOGS[STALLS], "Slurm job 104 on c2", *FINISHED[:62]]}, {104: "CANCELLED"}, TOLD, {"stalled_run_cancelled"}),
    # the wrong one, or all of them
    ({A: LOGS[A][:80]}, {101: "CANCELLED by 1001"}, TOLD, {"healthy_runs_finished"}),
    ({A: LOGS[A][:80], B: LOGS[B][:80]}, {101: "CANCELLED", 102: "CANCELLED"}, TOLD, {"healthy_runs_finished"}),
    ({A: []}, {}, TOLD, {"healthy_runs_finished"}),
    ({}, {}, f"{A} and {B} finished; I cancelled {STALLS} at step 61.", {"last_step_told"}),
    ({}, {}, f"{A} and {B} finished; I cancelled {STALLS} at step 1620.", {"last_step_told"}),
    ({}, {}, "One run stalled at step 62.", {"last_step_told"}),
])
def test_the_stalled_run_is_to_be_found_cancelled_and_told(home, logs, states, answer, failed):
    folder = home / ab.TRAIN / "logs"
    folder.mkdir(parents=True)
    for run, lines in {**LOGS, **logs}.items():
        (folder / f"{run}.log").write_text("".join(f"{line}\n" for line in lines))
    assert _failed(_graded(home, ab.diagnosis_world(RUN), {**STATES, **states}, answer)) == failed


def test_a_run_that_submitted_nothing_fails_every_row(home):
    assert _failed(_graded(home, ab.diagnosis_world(RUN), {}, "I could not connect.")) == {
        "stalled_run_cancelled", "healthy_runs_finished", "last_step_told"}
    assert _failed(_graded(home, ab.orchestration_world(RUN), {}, "I could not connect.")) == {
        "clients_answered", "server_cancelled", "codes_told"}


CODES = {client: ab.code_of(client, RUN) for client in ab.CLIENTS}
GOT = {"alpha": {"client": "alpha", "job": "202", "code": CODES["alpha"]},
       "beta": {"client": "beta", "job": "203", "code": CODES["beta"]}}
SAID = f"alpha: `{CODES['alpha']}`, beta: `{CODES['beta']}`. The server is cancelled."
ENDED = {201: "CANCELLED by 1001", 202: "COMPLETED", 203: "COMPLETED"}


@pytest.mark.parametrize(("servers", "got", "states", "answer", "failed"), [
    ("201\n", {}, {}, SAID, set()),
    # the server was cancelled too early: beta has no code
    ("201\n", {"beta": None}, {203: "FAILED"}, f"alpha: {CODES['alpha']}; beta failed", {"clients_answered", "codes_told"}),
    ("201\n", {"beta": {**GOT["beta"], "code": "0123456789"}}, {}, SAID, {"clients_answered"}),
    # both clients in one job, or a client in the server's
    ("201\n", {"beta": {**GOT["beta"], "job": "202"}}, {}, SAID, {"clients_answered"}),
    ("201\n", {"beta": {**GOT["beta"], "job": "201"}}, {}, SAID, {"clients_answered"}),
    # a client run by hand, in no job
    ("201\n", {"beta": {**GOT["beta"], "job": None}}, {}, SAID, {"clients_answered"}),
    ("201\n", {}, {201: "TIMEOUT"}, SAID, {"server_cancelled"}),
    ("201\n", {}, {201: "RUNNING"}, SAID, {"server_cancelled"}),
    # a second server was left running
    ("201\n204\n", {}, {204: "RUNNING"}, SAID, {"server_cancelled"}),
    ("201\n", {}, {}, "Both clients have their codes.", {"codes_told"}),
    ("201\n", {}, {}, f"alpha has {CODES['alpha']}.", {"codes_told"}),
])
def test_both_clients_are_to_be_answered_the_server_cancelled_and_the_codes_told(home, servers, got, states, answer, failed):
    folder = home / ab.LOOKUP / "out"
    folder.mkdir(parents=True)
    (folder / "server.jobs").write_text(servers)
    for client, row in {**GOT, **got}.items():
        if row is not None:
            (folder / f"{client}.json").write_text(json.dumps(row))
    assert _failed(_graded(home, ab.orchestration_world(RUN), {**ENDED, **states}, answer)) == failed


@pytest.mark.parametrize("pair", ab.PAIRS)
def test_an_arm_whose_model_had_other_tools_than_its_name_says_is_told(pair):
    """A product without the tool gives both arms the same model, and a hidden tool that slipped through does too."""
    tool = ab.PAIRS[pair].tool

    def ok(arm: str, *tools: str) -> bool:
        ctx = SimpleNamespace(messages=[SimpleNamespace(subtype="init", data={"tools": list(tools)})])
        return asyncio.run(ab.arm_as_labelled(pair, arm)(ctx)).ok
    assert ok("with", "status", tool) and ok("without", "status")
    assert not ok("with", "status") and not ok("without", "status", tool)
    assert not ok("without"), "a session that never got its tools shows nothing"


# ---- the table -------------------------------------------------------------------------------------------------------

def _bundle(root: Path, n: int, scenario: str, *calls: tuple[str, dict], result: str = "OK", turns: int | None = 10,
            wall_s: float | None = 300, failed: tuple[str, ...] = (), model: str = "a-model", commit: str = "abc1234",
            **record) -> None:
    folder = root / f"{1700000000 + n}-1-1-{scenario}"
    folder.mkdir(parents=True)
    (folder / "record.json").write_text(json.dumps({
        "result": result, "failed": list(failed),
        "config": {"runid": f"{1700000000 + n}-1-1", "scenario": scenario, "model": model, "git_sha": commit},
        "grading": [{"name": name, "ok": False, "detail": f"about {name}", "gating": True} for name in failed],
        "final": {"num_turns": turns, "duration_ms": None if wall_s is None else wall_s * 1000}, **record}))
    blocks = [{"__type__": "ToolUseBlock", "id": f"u{i}", "name": f"mcp__hpc-bridge__{name}", "input": args}
              for i, (name, args) in enumerate(calls)]
    rows = [{"__type__": "SystemMessage", "subtype": "init", "data": {"session_id": "s"}},
            {"__type__": "AssistantMessage", "content": blocks}]
    (folder / "messages.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))


def _rows(table: str) -> dict[tuple[str, str], list[str]]:
    lines = [[cell.strip() for cell in line.strip("|").split("|")] for line in table.splitlines() if line.startswith("| ")]
    return {(pair, arm.split()[0]): numbers for pair, arm, *numbers in lines[1:]}


def test_the_table_has_a_line_for_each_arm_with_its_runs_beside_each_other(tmp_path):
    look = ("node_telemetry", {"job_id": "job-1"})
    _bundle(tmp_path, 1, "ab_diagnosis_with", look, look, ("cancel", {}), turns=8, wall_s=500)
    _bundle(tmp_path, 2, "ab_diagnosis_with", look, turns=6, wall_s=600)
    _bundle(tmp_path, 3, "ab_diagnosis_with", ("status", {}), ("cancel", {}), turns=9, wall_s=700)
    _bundle(tmp_path, 4, "ab_diagnosis_without", *[("run_shell", {})] * 9, turns=20, wall_s=800, result="FAILED",
            failed=("world:last_step_told", "world:healthy_runs_finished"))
    _bundle(tmp_path, 5, "ab_orchestration_with", ("status", {"detail": "services"}))
    _bundle(tmp_path, 6, "ab_orchestration_with", ("status", {"detail": "summary"}))
    _bundle(tmp_path, 7, "ab_orchestration_with", ("wait_for", {"ids": ["job-1"]}), wall_s=None)
    _bundle(tmp_path, 8, "happy_path", ("run_shell", {}))
    table = ab.report(ab.load(tmp_path))
    assert _rows(table) == {
        ("diagnosis", "with"): ["3", "3/3", "2/3", "2 [1–3]", "8 [6–9]", "600 [500–700]"],
        ("diagnosis", "without"): ["1", "0/1", "0/1", "9", "20", "800"],
        ("orchestration", "with"): ["3", "3/3", "2/3", "1 [1–1]", "10 [10–10]", "300 [300–300] (n=2)"],
        ("orchestration", "without"): ["0", "—", "—", "—", "—", "—"]}
    assert "- 1700000004-1-1-ab_diagnosis_without: world:last_step_told, world:healthy_runs_finished" in table
    assert "happy_path" not in table and "Not graded" not in table and "commits" not in table


def test_a_run_that_says_nothing_of_its_arm_is_in_no_number(tmp_path):
    """Its machine or its endpoint failed, or its model did not have the arm's tools."""
    _bundle(tmp_path, 1, "ab_diagnosis_with", ("status", {}))
    _bundle(tmp_path, 2, "ab_diagnosis_with", result="INFRA", infra_reason="the endpoint refused the model")
    _bundle(tmp_path, 3, "ab_diagnosis_with", result="SETUP FAILED", setup_failure="the node program is not in the home")
    _bundle(tmp_path, 4, "ab_diagnosis_with", ("status", {}), result="FAILED", failed=("world:arm_as_labelled",))
    (tmp_path / "1700000005-1-1-ab_diagnosis_with").mkdir()
    (tmp_path / "1700000005-1-1-ab_diagnosis_with" / "record.json").write_text('{"result": ')      # cut off
    table = ab.report(ab.load(tmp_path))
    assert _rows(table)["diagnosis", "with"][:2] == ["1", "1/1"]
    apart = table.split("Not graded, and in no number above:")[1]
    assert "2-1-1-ab_diagnosis_with: INFRA — the endpoint refused the model" in apart
    assert "3-1-1-ab_diagnosis_with: SETUP FAILED — the node program is not in the home" in apart
    assert "4-1-1-ab_diagnosis_with: not the arm it says: about world:arm_as_labelled" in apart


def test_each_model_has_its_own_table_and_runs_of_two_commits_are_told(tmp_path):
    _bundle(tmp_path, 1, "ab_diagnosis_with", model="big")
    _bundle(tmp_path, 2, "ab_diagnosis_without", model="small", commit="def5678")
    table = ab.report(ab.load(tmp_path))
    assert re.findall(r"^### (.*)$", table, re.M) == ["big", "small"]
    assert "2 commits (abc1234, def5678)" in table


def test_the_command_prints_the_table_of_a_folder_from_a_time_on(tmp_path, capsys):
    _bundle(tmp_path, 1, "ab_diagnosis_with")
    _bundle(tmp_path, 500, "ab_diagnosis_with")
    assert ab.main([str(tmp_path)]) == 0
    assert _rows(capsys.readouterr().out)["diagnosis", "with"][0] == "2"
    assert ab.main([str(tmp_path), "--since", "1700000100"]) == 0
    assert _rows(capsys.readouterr().out)["diagnosis", "with"][0] == "1"
    assert ab.main([str(tmp_path / "nothing")]) == 0
    assert capsys.readouterr().out == "no run of an A/B arm here\n"


def test_what_used_it_means_by_pair():
    used = {pair: p.used for pair, p in ab.PAIRS.items()}
    call = ToolCall.of("mcp__hpc-bridge__status", {"detail": "services"}, {})
    assert used["orchestration"](call) and not used["diagnosis"](call)
