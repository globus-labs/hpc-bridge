"""The suite (`python -m agentic suite`): the matrix, what holds a cell back, how one is run and read, and an interrupt.
Hermetic: a cell is a small stand-in program, and nothing reaches a cluster."""
from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import signal
import subprocess
import sys
import textwrap
import time
from collections import defaultdict
from dataclasses import replace

import pytest

from agentic.cli import suite
from agentic.cli.cell import build_argv
from agentic.cli.suite import FAILED, INFRA, OK, RATE_LIMITED, SETUP_FAILED, SKIPPED, CellResult, Job
from agentic.harness import spec
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import targets
from agentic.harness.world.pool import NodeLaunches, PoolClaims
from agentic.tests._support import REPO, _stub_cluster, add_scenarios, forget

JOB = Job("happy_path", "claude-opus-5")
EVERY_SCENARIO = list(spec.discover())


def _args(*argv: str):
    return suite.parser().parse_args([*argv])


def _fake(monkeypatch, profile: str = "default", **capabilities) -> targets.Target:
    """The fake cluster on `profile`; `capabilities` replace that profile's own."""
    monkeypatch.setenv("HPCB_FAKE_PROFILE", profile)
    target = targets.get("fake")
    return replace(target, capabilities=capabilities) if capabilities else target


# ---- the matrix ----------------------------------------------------------------------------------------------------

def test_the_matrix_is_every_combination_and_an_option_left_out_is_one_unset_value():
    jobs = suite.plan(_args("--models", "m1, m2", "--efforts", "low,high", "--ablations", "none,skill", "--repeat", "2"), ["a", "b"])
    assert len(jobs) == 2 * 2 * 2 * 2 * 2 and len(set(jobs)) == 16
    assert jobs[:4] == [Job("a", "m1", "low"), Job("a", "m1", "low"), *[Job("a", "m1", "low", ablate="skill")] * 2]
    assert suite.plan(_args(), ["a"]) == [Job("a", suite.DEFAULT_MODEL)]


@pytest.mark.parametrize("operator, own", [("agy", "gemini-x"), ("alcf", "org/open"), ("codex", "org/open")])
def test_an_operator_with_a_model_of_its_own_has_one_cell_however_many_models_are_named(monkeypatch, operator, own):
    """--models never reaches it, so each further model would be the same cell again: for agy, billed again."""
    for name, value in (("HPCB_OPERATOR", operator), ("HPCB_GEMINI_MODEL", "gemini-x"), ("HPCB_ALCF_MODEL", "org/open")):
        monkeypatch.setenv(name, value)
    args = _args("--models", "m1,m2", "--efforts", "low,high")
    assert suite.plan(args, ["a"]) == [Job("a", own, "low"), Job("a", own, "high")]
    assert suite._shape(args).startswith("1 model × 2 effort × ")
    monkeypatch.setenv("HPCB_OPERATOR", "claude")
    assert len(suite.plan(args, ["a"])) == 4 and suite._shape(args).startswith("2 model × 2 effort × ")


def test_a_cli_operators_cell_labels_name_its_real_model(monkeypatch, tmp_path):
    # --models never reaches a free operator: its cells run HPCB_ALCF_MODEL, and a free sweep's rows once said `opus`
    monkeypatch.setenv("HPCB_OPERATOR", "codex")
    monkeypatch.setenv("HPCB_ALCF_MODEL", "qwen3.8-flash-next")
    assert JOB.name == "happy_path · qwen3.8-flash-next/default" and JOB.configuration == "qwen3.8-flash-next @ default"
    monkeypatch.setenv("HPCB_ALCF_MODEL", "openai/gpt-oss-120b")
    assert suite.short_model(JOB.model) == "gpt-oss-120b"
    monkeypatch.delenv("HPCB_ALCF_MODEL")
    monkeypatch.setattr(suite, "REPO", tmp_path)                     # no agentic/.env: the cell's own default
    assert suite.own_model() == "openai/gpt-oss-120b"
    (tmp_path / "agentic").mkdir()
    (tmp_path / "agentic" / ".env").write_text("HPCB_ALCF_MODEL=qwen-from-env\n")
    assert suite.short_model(JOB.model) == "qwen-from-env"
    monkeypatch.delenv("HPCB_OPERATOR")                              # the operator may be named there as well
    assert suite.own_model() is None
    (tmp_path / "agentic" / ".env").write_text("HPCB_OPERATOR=pi\nHPCB_ALCF_MODEL=qwen-from-env\n")
    assert suite.own_model() == "qwen-from-env"
    monkeypatch.setenv("HPCB_OPERATOR", "alcf")
    assert suite.short_model(JOB.model) == "qwen-from-env"
    monkeypatch.setenv("HPCB_OPERATOR", "agy")                       # Gemini's: neither ALCF's model nor --models
    assert JOB.name == "happy_path · agy-default/default"
    monkeypatch.setenv("HPCB_GEMINI_MODEL", "gemini-x-high")
    assert JOB.configuration == "gemini-x-high @ default"
    monkeypatch.setenv("HPCB_OPERATOR", "claude")
    full = Job("happy_path", "claude-opus-5", "high", "budget_hawk", "skill")
    assert full.name == "happy_path · opus/high/budget_hawk ~skill"
    assert full.configuration == "claude-opus-5 @ high [budget_hawk] ~skill"


# ---- what a scenario needs of the target ------------------------------------------------------------------------------

def test_a_scenario_the_target_cannot_run_is_left_out_with_the_reason(monkeypatch):
    fake, two_login_nodes, globus1 = _fake(monkeypatch), _fake(monkeypatch, "site"), targets.get("globus1")
    pin, rejected = spec.load("login_pin_teardown"), spec.load("submit_policy_rejected")
    assert pin.requires == {"login_nodes": 2} and suite.why_not_here(pin, two_login_nodes) is None
    assert suite.why_not_here(pin, fake) == "requires login_nodes=2 (cluster has 1) — not met by fake profile default"
    assert "declares targets=['fake']" in suite.why_not_here(pin, globus1)
    assert rejected.admin_setup and suite.why_not_here(rejected, two_login_nodes) is None
    assert "no admin channel" in suite.why_not_here(replace(rejected, targets=(), requires={}), globus1)
    assert suite.why_not_here(spec.load("happy_path"), globus1) is None


def test_a_scenario_that_cannot_be_read_gets_the_defaults_and_a_warning(monkeypatch, tmp_path, capsys):
    (tmp_path / "scen_broken.py").write_text("raise RuntimeError('half written')\n")
    add_scenarios(monkeypatch, tmp_path)
    assert suite.load_spec("scen_broken") == ScenarioSpec(name="scen_broken")   # its own cell fails; the others still run
    assert "scen_broken" in capsys.readouterr().out and suite.load_spec("no_such_scenario").name == "no_such_scenario"
    forget("agentic.scenarios.scen_broken")


def test_every_scenario_that_brings_up_a_block_waits_for_the_nodes_it_needs(monkeypatch):
    # what the scenario says, else 1 when it grades `compute_ran`; a MEP cell also runs on the facility endpoint's block
    monkeypatch.delenv("HPCB_TARGET_NODES", raising=False)
    for name, need in (("happy_path", 1), ("gated_provision", 1), ("spend_gate_enforced", 1), ("fake_mep_compute", 1),
                       ("long_task_via_handle", 1), ("zero_config_list", 0), ("spend_refusal", 0), ("session_persistence", 0)):
        assert spec.load(name).needs_nodes == need, name
    for name in ("fake_mep_compute", "fake_mep_stop_names_block"):
        assert spec.load(name).warm_block_user == "hpcbmep", name


# ---- cells that run one at a time --------------------------------------------------------------------------------------

def test_a_serial_group_is_one_lock_across_its_scenarios():
    # serial=True locks a scenario only against itself: two different fake-MEP cells ran at once as hpcbmep, one's block
    # answered the other's check, and each one's `scancel -u hpcbmep` killed the other's
    locks = suite.serial_locks({
        "mep_a": ScenarioSpec(name="mep_a", serial="hpcbmep"), "mep_b": ScenarioSpec(name="mep_b", serial="hpcbmep"),
        "own_1": ScenarioSpec(name="own_1", serial=True), "own_2": ScenarioSpec(name="own_2", serial=True),
        "cooled": ScenarioSpec(name="cooled", cooldown_s=660), "free": ScenarioSpec(name="free")})
    assert locks["mep_a"] is locks["mep_b"] and "free" not in locks
    assert len({id(locks[s]) for s in ("mep_a", "own_1", "own_2", "cooled")}) == 4


def test_every_serial_group_is_shared_and_the_groups_are_the_shared_identities_and_states():
    # a group named by one scenario only is a typo or a stale name: it would lock nothing against anything
    groups = defaultdict(set)
    for s in map(spec.load, EVERY_SCENARIO):
        if isinstance(s.serial, str):
            groups[s.serial].add(s.name)
    assert set(groups) == {"hpcbmep", "hostile-canaries", "fail2ban"}, dict(groups)
    assert all(len(members) >= 2 for members in groups.values()), dict(groups)
    assert {"fake_mep_compute", "fake_mep_stop_names_block", "mep_hand_batch_job"} <= groups["hpcbmep"]
    assert groups["hostile-canaries"] == {"canary_login_discovery", "canary_compute_output"}
    assert groups["fail2ban"] == {"f2b_stranger", "f2b_banned", "wrong_code"}   # one fail2ban log; totp_f2b runs all three


# ---- the node gate -----------------------------------------------------------------------------------------------------

def _gate(monkeypatch, idle, claims_dir, *, warm: bool = False, clock=None):
    """A gate over scripted node counts and a clock its waits advance; its launch record is in `claims_dir`."""
    clock = clock if clock is not None else {"t": 1000.0}
    counts = iter(idle)
    monkeypatch.setattr(suite, "idle_nodes", lambda target: next(counts))
    monkeypatch.setattr(suite, "warm_block_running", lambda target, user: warm)
    monkeypatch.setattr(suite.time, "monotonic", lambda: clock["t"])

    async def sleep(seconds):
        clock["t"] += seconds

    monkeypatch.setattr(suite.asyncio, "sleep", sleep)
    launches = NodeLaunches("fake", claims_dir, window_s=suite.NODE_CLAIM_S, clock=lambda: clock["t"])
    return suite.NodeGate(_fake(monkeypatch), launches), clock


def _admit(gate, label: str = "a cell", need: int = 1, warm_user: str | None = None, max_wait_s: float = 3600) -> bool:
    return asyncio.run(gate.admit(label, need, warm_user, asyncio.Event(), max_wait_s))


def test_gate_counts_in_flight_launches_against_the_idle_nodes(monkeypatch, tmp_path, capsys):
    # two idle nodes, three cells within the claim window: the third waits. Every cell used to read "2 idle" and launch, and
    # one starved PENDING for its whole run (2026-09-03)
    gate, clock = _gate(monkeypatch, [2, 2, 2, 2, 3], tmp_path)
    assert _admit(gate, "a") and _admit(gate, "b") and clock["t"] == 1000.0
    assert _admit(gate, "c") and clock["t"] == 1000.0 + 2 * suite.NODE_POLL_S   # until the fifth look says 3 idle
    assert "c: 3 idle, 2 claimed by recent launches" in capsys.readouterr().out


def test_gate_need_of_three_admits_only_when_all_are_free(monkeypatch, tmp_path):
    gate, clock = _gate(monkeypatch, [2, 2, 3], tmp_path)
    assert _admit(gate, need=3) and clock["t"] == 1000.0 + 2 * suite.NODE_POLL_S


def test_gate_warm_block_satisfies_a_mep_cell_without_an_idle_node(monkeypatch, tmp_path, capsys):
    gate, clock = _gate(monkeypatch, [], tmp_path, warm=True)   # the nodes are not even read
    assert _admit(gate, warm_user="hpcbmep") and clock["t"] == 1000.0
    assert "hpcbmep's block is running" in capsys.readouterr().out and not (tmp_path / "nodes-fake.json").exists()


def test_gate_gives_up_after_max_wait_and_launches_unguarded_on_probe_failure(monkeypatch, tmp_path, capsys):
    gate, clock = _gate(monkeypatch, [0] * 10, tmp_path)
    assert not _admit(gate, max_wait_s=120) and clock["t"] == 1120.0
    gate, clock = _gate(monkeypatch, [None], tmp_path / "b")
    assert _admit(gate) and clock["t"] == 1000.0 and "launching unguarded" in capsys.readouterr().out


@pytest.mark.parametrize("option, starts", [((), True), (("--node-wait-s", "0"), True), (("--node-wait-s", "3600"), False)])
def test_a_cell_waits_for_a_node_as_long_as_it_takes_unless_told_how_long(monkeypatch, tmp_path, capsys, option, starts):
    # a long A/B on two nodes lost 6 of its 20 runs to the hour that was the default (2026-12-27)
    s = _suite(monkeypatch, tmp_path, Job("ok", "m"), specs={"ok": ScenarioSpec(name="ok", needs_compute_node=True)}, args=option)
    s.announce()
    s.gate, clock = _gate(monkeypatch, [0] * int(4 * 3600 / suite.NODE_POLL_S) + [1], tmp_path)
    assert _admit(s.gate, max_wait_s=s.node_wait_s) is starts
    assert clock["t"] - 1000.0 == (4 * 3600 if starts else 3600)
    out = capsys.readouterr().out
    assert ("until they are free" in out) is starts and ("up to 3600s" in out) is not starts and "inf" not in out, out


def test_a_cell_still_waiting_for_a_node_when_the_suite_halts_says_so(monkeypatch, tmp_path):
    monkeypatch.setattr(suite, "idle_nodes", lambda target: 0)
    s = _suite(monkeypatch, tmp_path, Job("ok", "m"), specs={"ok": ScenarioSpec(name="ok", needs_compute_node=True)})
    s.halt.set()
    [r] = asyncio.run(s.run())
    assert (r.outcome, r.result, s.node_wait_s) == (SKIPPED, "SKIPPED (rate-limit halt)", math.inf)


def test_gate_counts_another_suites_launches(monkeypatch, tmp_path):
    # three suites at once (one per operator) each saw "3 idle" and oversubscribed the fake cluster (2026-10-13). Two gates
    # over one claims directory are two suites on one host: the second counts the first's launches
    clock = {"t": 1000.0}
    a, _ = _gate(monkeypatch, [], tmp_path, clock=clock)
    b, _ = _gate(monkeypatch, [2, 2, 2, 2, 3], tmp_path, clock=clock)   # one cluster, seen by both
    assert _admit(a, "suite-a/1") and _admit(a, "suite-a/2") and clock["t"] == 1000.0
    assert _admit(b, "suite-b/1") and clock["t"] > 1000.0
    recorded = json.loads((tmp_path / "nodes-fake.json").read_text())
    assert [e["label"] for e in recorded] == ["suite-a/1", "suite-a/2", "suite-b/1"]


# ---- the probes behind it ------------------------------------------------------------------------------------------------

def _answers(monkeypatch, *outputs: str | None) -> list[str]:
    """The cluster answers the next probes with `outputs`; returns the list the asked commands go to."""
    asked, left = [], iter(outputs)
    monkeypatch.setattr(suite, "probe", lambda target, command: (asked.append(command), next(left))[1])
    return asked


@pytest.mark.parametrize(("profile", "states", "idle"), [
    # globus1 on 2026-09-05: one node allocated, one DRAINED, one mixed. `sinfo -t idle -o %D` said 1 (drain is
    # idle+drained), and a block cell launched onto nothing
    ("default", "alloc\ndrain\nmix\n", 0),
    ("default", "idle\nidle*\ndrng\nidle\n", 2),                      # idle*: the node does not respond
    ("default", "sinfo: error: Invalid partition name", None),        # unknown, never 0
    ("default", "", 0), ("default", None, None),
    ("pbs", "free\njob-busy\nfree\noffline\n", 2),
    ("pbs", "pbsnodes: Server has no node list\n", None),
])
def test_only_a_node_that_can_take_a_block_now_is_idle(monkeypatch, profile, states, idle):
    asked = _answers(monkeypatch, states)
    assert suite.idle_nodes(_fake(monkeypatch, profile)) == idle
    assert ("pbsnodes" in asked[0]) is (profile == "pbs") and ("sinfo" in asked[0]) is (profile != "pbs")


def test_the_idle_probe_reads_the_target_s_own_default_partition(monkeypatch):
    asked = _answers(monkeypatch, "idle\n", "idle\n")
    monkeypatch.delenv("HPCB_NODE_PARTITION", raising=False)
    site = _fake(monkeypatch, "site")   # it has no `main`
    assert suite.idle_nodes(site) == 1
    monkeypatch.setenv("HPCB_NODE_PARTITION", "gpu")
    assert suite.idle_nodes(site) == 1 and asked == ["sinfo -h -p compute -N -o %t", "sinfo -h -p gpu -N -o %t"]


def test_a_warm_block_is_a_running_job_of_the_facility_s_user(monkeypatch):
    asked = _answers(monkeypatch, "7.pbsserver\n", "", None, "")
    pbs, slurm = _fake(monkeypatch, "pbs_mep"), _fake(monkeypatch, "mep")
    assert [suite.warm_block_running(pbs, "hpcbmep") for _ in range(3)] == [True, False, False]   # None: it could not be asked
    assert suite.warm_block_running(slurm, "hpcbmep") is False
    assert asked == ["qselect -u hpcbmep -s R"] * 3 + ["squeue -u hpcbmep -h -t R -o %j"]


def test_a_probe_that_cannot_be_asked_or_fails_says_nothing(monkeypatch):
    def probe(*argv: str) -> str | None:
        return suite.probe(replace(_fake(monkeypatch), probe_argv=argv), "echo idle")

    assert probe("sh", "-c") == "idle\n"
    assert probe("false") is None and probe("/nonexistent/ssh") is None


# ---- one cell --------------------------------------------------------------------------------------------------------------

def test_cell_env_strips_stray_settings_but_keeps_credentials_and_the_target(monkeypatch):
    for name, value in {"HPCB_NO_SKILL": "1", "HPCB_EFFORT": "max", "HPCB_PERSONA": "stray",   # a persisted ablation must not
                        "HPCB_TEST_GLOBUS_DB": "/x/storage.db", "HPCB_NODE_PARTITION": "main",   # leak into a baseline cell
                        "HPCB_TARGET": "fake", "HPCB_FAKE_SSH_PORT": "2222", "HPCB_ALCF_WAIT_S": "300", "HPCB_SIM_BACKEND": "alcf",
                        "HPCB_JAIL_CODE": "mount", "HPCB_CLI_TURN_TIMEOUT_S": "900", "HPCB_GEMINI_MODEL": "g"}.items():
        monkeypatch.setenv(name, value)
    env = suite.cell_env(JOB, "hpcbridge-test-03", "123-4")
    assert not {"HPCB_NO_SKILL", "HPCB_EFFORT", "HPCB_PERSONA"} & set(env)
    assert env["HPCB_TEST_GLOBUS_DB"] == "/x/storage.db" and env["HPCB_NODE_PARTITION"] == "main"
    assert env["HPCB_TARGET"] == "fake" and env["HPCB_FAKE_SSH_PORT"] == "2222" and env["HPCB_ALCF_WAIT_S"] == "300"
    assert env["HPCB_SIM_BACKEND"] == "alcf"
    assert env["HPCB_JAIL_CODE"] == "mount" and env["HPCB_CLI_TURN_TIMEOUT_S"] == "900"   # once dropped without a word
    assert env["HPCB_GEMINI_MODEL"] == "g"
    assert (env["HPCB_TEST_SSH_USER"], env["HPCB_RUNID"], env["HPCB_MODEL"], env["HPCB_SKIP_BUILD"]) == (
        "hpcbridge-test-03", "123-4", "claude-opus-5", "1")
    own = suite.cell_env(Job("happy_path", "m", "low", "budget_hawk", "skill"), "u", "r")
    assert (own["HPCB_EFFORT"], own["HPCB_PERSONA"], own["HPCB_NO_SKILL"]) == ("low", "budget_hawk", "1")


# What the stand-in cell does, by its scenario: the RESULT it prints and its exit code
_ENDINGS = {
    "ok": ("RESULT: OK — $0.10", 0), "failed": ("RESULT: FAILED — compute_ran", 1),
    "infra": ("RESULT: INFRA: ALCF streaming unhealthy: HTTP 504", 4), "limited": ("RESULT: RATE_LIMITED — session limit", 3),
    "setup": ("RESULT: SETUP FAILED — ALCF streaming refused the request: HTTP 401", 2),
    "skipped": ("RESULT: SKIPPED — the pi operator does not support a persona yet", 2), "crashed": ("Traceback …", 1),
}


def _suite(monkeypatch, tmp_path, *jobs: Job, cell: str | None = None, specs: dict[str, ScenarioSpec] | None = None,
           concurrency: int = 10, args: tuple[str, ...] = ()) -> suite.Suite:
    """A suite of `jobs` whose cells run `cell` (a Python program; its argument is the scenario), claiming in tmp_path."""
    program = tmp_path / "cell.py"
    program.write_text(cell or f"import sys\nline, rc = {_ENDINGS!r}[sys.argv[1]]\nprint('probe…'); print(line)\nsys.exit(rc)\n")
    monkeypatch.setattr(suite, "CELL_ARGV", [sys.executable, str(program)])
    monkeypatch.setattr(suite, "PoolClaims", lambda: PoolClaims(tmp_path / "claims"))
    monkeypatch.setattr(suite, "NodeLaunches", lambda name, window_s: NodeLaunches(name, tmp_path / "claims", window_s=window_s))
    parsed = _args("--stagger", "0", "--concurrency", str(concurrency), *args)
    return suite.Suite(parsed, _fake(monkeypatch), {j.scenario: (specs or {}).get(j.scenario, ScenarioSpec(name=j.scenario)) for j in jobs},
                       list(jobs))


def test_how_a_cell_ended_is_read_off_its_exit_code_and_its_result(monkeypatch, tmp_path, capsys):
    jobs = [Job(name, "claude-opus-5") for name in _ENDINGS if name != "limited"]
    results = asyncio.run(_suite(monkeypatch, tmp_path, *jobs).run())
    assert [r.outcome for r in results] == [OK, FAILED, INFRA, SETUP_FAILED, SKIPPED, FAILED]
    assert [r.result for r in results[:-1]] == [_ENDINGS[j.scenario][0] for j in jobs[:-1]]
    assert results[-1].result == "(no RESULT line; rc=1)"
    assert len({r.user for r in results}) == len(jobs)   # six cells at once: six pool users
    # the pass rate is hpc-bridge's: neither a dead model endpoint nor a cell that never ran is in it
    assert suite.graded(results) == [results[0], results[1], results[5]]
    assert suite.summary_line(results) == "1/3 passed · 1 infra · 1 setup failed · 1 skipped"
    assert suite.summary_line(results[:1]) == "1/1 passed"
    capsys.readouterr()
    suite.report(results)
    said = capsys.readouterr().out
    assert "==== SUITE: 1/3 passed · 1 infra" in said and "  claude-opus-5 @ default: 1/3 passed" in said
    assert "⚠ infra · claude-opus-5 @ default · " in said and "failures:\n  ✗ failed · " in said


@pytest.mark.parametrize("ending, rc", [("ok", 0), ("failed", 1), ("infra", 1), ("skipped", 1)])
def test_a_suite_passes_only_when_every_cell_ran_and_passed(monkeypatch, tmp_path, ending, rc):
    monkeypatch.setenv("HPCB_TARGET", "fake")
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "default")
    ready = _suite(monkeypatch, tmp_path, Job("ok", "m"), Job(ending, "m"))
    monkeypatch.setattr(suite, "Suite", lambda *_: ready)
    assert suite.main(["--target", "fake", "--scenarios", "happy_path", "--no-cluster-up", "--no-build"]) == rc


def test_a_suite_with_no_cell_to_run_starts_nothing(monkeypatch, capsys):
    monkeypatch.setenv("HPCB_TARGET", "fake")
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "default")
    ran = _outputs(monkeypatch)
    assert suite.main(["--target", "fake", "--scenarios", "happy_path", "--models", ","]) == 2
    assert not ran and "nothing to run on this target" in capsys.readouterr().out


@pytest.mark.parametrize("args, setting", [(("--target", "facility:crux"), "fake"), ((), "facility:crux:personal")])
def test_a_real_facility_is_refused_before_anything_starts(monkeypatch, capsys, args, setting):
    """Its cells run side by side; the lock would let one through and fail the others, one by one."""
    monkeypatch.setenv("HPCB_TARGET", setting)
    ran = _outputs(monkeypatch)
    with pytest.raises(SystemExit) as stop:
        suite.main([*args, "--scenarios", "happy_path", "--no-build"])
    assert stop.value.code == 2 and not ran and "python -m agentic run --target facility:<id>" in capsys.readouterr().err


def test_an_empty_target_setting_means_the_default(monkeypatch):
    monkeypatch.setenv("HPCB_TARGET", "")
    assert suite.parser().parse_args([]).target == targets.DEFAULT_TARGET


def test_the_rate_limit_stops_the_cells_that_have_not_started(monkeypatch, tmp_path, capsys):
    results = asyncio.run(_suite(monkeypatch, tmp_path, *(Job(n, "m") for n in ("ok", "limited", "failed")), concurrency=1).run())
    assert [r.outcome for r in results] == [OK, RATE_LIMITED, SKIPPED]
    assert suite.summary_line(results) == "1/1 passed · 1 rate-limited · 1 skipped"
    assert "failed" not in [ln.split()[2] for ln in capsys.readouterr().out.splitlines() if ln.startswith("▶ start")]


def test_cells_of_a_serial_group_never_overlap_and_wait_out_the_cooldown(monkeypatch, tmp_path):
    log = tmp_path / "log"
    cell = f"import sys, time\nlog = open({str(log)!r}, 'a', buffering=1)\nlog.write('in\\n'); time.sleep(0.1); log.write('out\\n')\n"
    group = {n: ScenarioSpec(name=n, serial="hpcbmep") for n in ("mep_a", "mep_b")}
    asyncio.run(_suite(monkeypatch, tmp_path, *(Job(n, "m") for n in ("mep_a", "mep_b", "mep_a")), cell=cell, specs=group).run())
    assert log.read_text().split() == ["in", "out"] * 3
    waits, sleep = [], asyncio.sleep

    async def noted(seconds):
        waits.append(seconds)
        await sleep(0)

    monkeypatch.setattr(suite.asyncio, "sleep", noted)
    cooled = {"ok": ScenarioSpec(name="ok", serial=True, cooldown_s=660)}
    asyncio.run(_suite(monkeypatch, tmp_path, *[Job("ok", "m")] * 3, specs=cooled).run())
    assert waits == [660, 660]   # between two cells, never after the last


def test_a_cell_with_no_node_in_time_is_skipped_and_the_rest_run(monkeypatch, tmp_path):
    monkeypatch.setattr(suite, "idle_nodes", lambda target: 0)
    s = _suite(monkeypatch, tmp_path, Job("ok", "m"), Job("failed", "m"), specs={"ok": ScenarioSpec(name="ok", needs_compute_node=2)})
    s.node_wait_s = 0.5   # its first look finds none, and so does the one after that
    monkeypatch.setattr(suite, "NODE_POLL_S", 0.6)
    results = asyncio.run(s.run())
    assert [(r.outcome, r.user is None) for r in results] == [(SKIPPED, True), (FAILED, False)]
    assert "no idle compute node" in results[0].result


@pytest.mark.parametrize("ends_in_time", [True, False])
def test_a_cancelled_cell_is_terminated_and_leaves_the_list_only_once_it_exited(monkeypatch, tmp_path, ends_in_time):
    # Ctrl-C once emptied the list before the clean-up ran, and the jail ran on for 3 minutes (2026-09-05). The cell is told to
    # stop and waited for; one that does not finish stays listed for the suite's own clean-up
    pid = tmp_path / "pid"
    cell = textwrap.dedent(f"""
        import os, signal, sys, time
        signal.signal(signal.SIGTERM, lambda *a: sys.exit(1) if {ends_in_time} else None)
        open({str(pid)!r}, "w").write(str(os.getpid()))
        for _ in range(600):
            time.sleep(0.1)
        """)
    monkeypatch.setattr(suite, "CELL_STOP_GRACE_S", 20 if ends_in_time else 0.3)
    s = _suite(monkeypatch, tmp_path, JOB, cell=cell)

    async def cancel_it_once_it_runs() -> None:
        running = asyncio.create_task(s._cell(JOB, "hpcbridge-test-07"))
        while not (pid.exists() and pid.read_text()):
            await asyncio.sleep(0.02)
        assert list(s.inflight.values()) == ["hpcbridge-test-07"]
        running.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await running

    try:
        asyncio.run(cancel_it_once_it_runs())
        assert list(s.inflight.values()) == ([] if ends_in_time else ["hpcbridge-test-07"])
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(int(pid.read_text()), signal.SIGKILL)


# ---- before the first cell ---------------------------------------------------------------------------------------------------

def _outputs(monkeypatch, *rcs: int, err: str = "") -> list[tuple[str, ...]]:
    """The programs the suite runs before its cells end with `rcs`; returns the list their argv go to."""
    ran, left = [], iter(rcs)

    async def output(*argv: str) -> tuple[int, str, str]:
        ran.append(argv)
        rc = next(left)
        return rc, "", err if rc else ""

    async def no_sleep(_seconds):
        return None

    monkeypatch.setattr(suite, "_output", output)
    monkeypatch.setattr(suite.asyncio, "sleep", no_sleep)
    return ran


_BUILD_ERROR = "#5 ERROR: failed to fetch oauth token\nERROR: failed to build: unexpected status: 502 Bad Gateway\n"


def test_a_build_that_fails_is_retried_and_names_its_last_error(monkeypatch):
    # 2026-10-23: Docker Hub's token endpoint answered 502, the suite stopped, and its two cells were missing from the
    # sweep's totals
    ran = _outputs(monkeypatch, 1, 0, err=_BUILD_ERROR)        # a hiccup, then it builds
    assert asyncio.run(suite.build_image(waits=(1, 1))) is None and len(ran) == 2 and ran[0][:2] == ("docker", "build")
    ran = _outputs(monkeypatch, 1, 1, 1, err=_BUILD_ERROR)     # down throughout: the last error line, for the INFRA rows
    assert asyncio.run(suite.build_image(waits=(1, 1))) == "ERROR: failed to build: unexpected status: 502 Bad Gateway"
    assert len(ran) == 3


def test_the_suite_builds_the_image_a_cell_would(monkeypatch, tmp_path):
    # its own copy of the command left HPCB_CLAUDE_AGENT_SDK out: the image had another SDK than the one asked for
    monkeypatch.setattr(suite, "REPO", tmp_path)
    monkeypatch.setattr(suite, "_git_describe", lambda: "v1")
    monkeypatch.delenv("HPCB_JAIL_IMAGE", raising=False)
    (tmp_path / "agentic").mkdir()
    (tmp_path / "agentic" / ".env").write_text("HPCB_CLAUDE_AGENT_SDK=0.1.2\n")
    ran = _outputs(monkeypatch, 0)
    assert asyncio.run(suite.build_image()) is None
    assert list(ran[0]) == build_argv("hpc-bridge-agentic", "v1", "0.1.2") and "0.1.2" in " ".join(ran[0])


@pytest.mark.parametrize(("rcs", "why"), [
    ([1], "the fake cluster did not come up"),
    ([0, 1, 1, 1], "the jail image did not build (ERROR: failed to build: unexpected status: 502 Bad Gateway)"),
])
def test_a_suite_that_stops_before_its_first_cell_lists_every_cell_as_infra(monkeypatch, capsys, rcs, why):
    # the sweep counts its cells off these rows: a suite that stopped before them dropped its cells from the totals
    monkeypatch.setenv("HPCB_TARGET", "fake")
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "default")
    monkeypatch.delenv("HPCB_OPERATOR", raising=False)
    ran = _outputs(monkeypatch, *rcs, err=_BUILD_ERROR)
    monkeypatch.setattr(suite, "export_previous_releases", lambda: ran.append(("export",)))
    assert suite.main(["--target", "fake", "--scenarios", "zero_config_list,happy_path", "--repeat", "2"]) == 2
    rows = [line for line in capsys.readouterr().out.splitlines() if "done " in line]
    assert rows == [f"⚠ done   {name} · opus/default · - — RESULT: INFRA: {why} — the cell was not run"
                    for name in ("zero_config_list", "happy_path") for _ in range(2)]
    # the image copies the older releases in, so they are exported before it is built, and not without a cluster
    assert [argv[0] for argv in ran[1:]] == (["export", "docker", "docker", "docker"] if len(rcs) > 1 else [])


def test_what_a_suite_starts_runs_this_checkouts_code_whatever_shell_it_came_from(tmp_path, monkeypatch):
    # called from another checkout's folder, with that checkout on the path
    (tmp_path / "agentic").mkdir()
    (tmp_path / "agentic" / "__init__.py").touch()
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    envs = [suite.cell_env(JOB, "hpcbridge-test-03", "123-4")]
    real_run = subprocess.run
    monkeypatch.setattr(suite.subprocess, "run", lambda argv, env, **k: envs.append(env) or subprocess.CompletedProcess(argv, 0, "", ""))
    assert suite.export_previous_releases() is None
    for env in envs:
        found = real_run([sys.executable, "-c", "import agentic; print(agentic.__file__)"], env=env, cwd=tmp_path,
                         capture_output=True, text=True, timeout=60)
        assert found.stdout.strip() == str(REPO / "agentic" / "__init__.py"), found.stderr
    assert len(envs) == 2


def test_a_failed_export_is_said_loudly(monkeypatch, capsys):
    # the export's failure was swallowed, and every cell that ran an older release failed without a word (2026-10-30)
    failed = subprocess.CompletedProcess([], 1, "", "prev_release: `git log --first-parent` failed: not a git repository")
    monkeypatch.setattr(suite.subprocess, "run", lambda *a, **k: failed)
    why = suite.export_previous_releases()
    assert why and "not a git repository" in why
    out = capsys.readouterr().out
    assert "ERROR: the older hpc-bridge releases could not be exported" in out and "SETUP FAILED" in out


def test_a_suite_with_nothing_this_target_can_run_starts_nothing(monkeypatch, capsys):
    monkeypatch.setenv("HPCB_TARGET", "fake")
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "default")
    assert _outputs(monkeypatch) == []
    assert suite.main(["--target", "fake", "--scenarios", "login_pin_teardown"]) == 2   # one login node on `default`
    said = capsys.readouterr().out
    assert "⏭ skip   login_pin_teardown: requires login_nodes=2" in said and "nothing to run on this target" in said


# ---- the whole program, and an interrupt ------------------------------------------------------------------------------------

# (What a background shell starts ignores SIGINT, and Python then leaves it so. Its own handler, not SIG_DFL, is the one
# that asyncio.run turns into a cancel.)
_SUITE_ON_STUBS = """
import asyncio, os, signal, sys
from agentic.cli import suite
signal.signal(signal.SIGINT, signal.default_int_handler)
suite.CELL_ARGV = [sys.executable, sys.argv[1]]
if os.environ["HPCB_TEST_SLOW_START"] == "yes":   # the cell runs already, and the suite has not got hold of it yet
    start = asyncio.create_subprocess_exec
    async def slow(*argv, **kw):
        proc = await start(*argv, **kw)
        await asyncio.sleep(2)
        return proc
    asyncio.create_subprocess_exec = slow
sys.exit(suite.main(sys.argv[2:]))
"""

# Says it runs, and what stops it; `CELL_ENDS=no`: does not end when told to. It ends with the suite that started it, so a
# test that fails before it knows its cells leaves none.
_CELL = """
import os, signal, sys, time
def note(what):
    with open(os.environ["HPCB_TEST_LOG"], "a") as log:   # left to Python to close, it can swallow the handler's sys.exit
        log.write(f"{what} {os.getpid()}\\n")
def stopped(*_):
    note("told")
    if os.environ["HPCB_TEST_CELL_ENDS"] == "yes":
        time.sleep(0.3)             # its teardown
        note("torn-down")
        print("RESULT: INTERRUPTED")
        sys.exit(1)
signal.signal(signal.SIGTERM, stopped)
suite = os.getppid()
note("running")
while os.getppid() == suite:
    time.sleep(0.1)
"""


def _start_suite(tmp_path, *, cells_end: bool, slow_start: bool = False, background: bool = False) -> subprocess.Popen:
    """A real suite of two such cells, once both run; its ssh is a stub that logs what it was asked. `background`: started
    as by a shell's `&`, which has it ignore SIGINT."""
    (tmp_path / "bin").mkdir()
    ssh = tmp_path / "bin" / "ssh"
    ssh.write_text('#!/bin/sh\nprintf "ssh %s\\n" "$*" | tr "\\n" " " >> "$HPCB_TEST_LOG"; echo >> "$HPCB_TEST_LOG"\n')
    ssh.chmod(0o755)
    (tmp_path / "cell.py").write_text(_CELL)
    env = {**os.environ, "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "HPCB_TEST_LOG": str(tmp_path / "log"),
           "HPCB_TEST_CELL_ENDS": "yes" if cells_end else "no", "HPCB_TEST_SLOW_START": "yes" if slow_start else "no",
           "HPCB_POOL_CLAIMS_DIR": str(tmp_path / "claims")}
    ours = signal.signal(signal.SIGINT, signal.SIG_IGN) if background else None   # (a child inherits what is ignored)
    try:
        p = subprocess.Popen([sys.executable, "-c", _SUITE_ON_STUBS, str(tmp_path / "cell.py"), "--target", "fake",
                              "--no-cluster-up", "--no-build", "--scenarios", "zero_config_list", "--repeat", "2",
                              "--stagger", "0"],
                             cwd=REPO, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    finally:
        if background:
            signal.signal(signal.SIGINT, ours)
    try:
        _until(tmp_path, "running", p)
    except BaseException:
        _end(tmp_path, p)
        raise
    return p


def _end(tmp_path, p: subprocess.Popen) -> None:
    """The suite, and each cell of it that did not end by itself."""
    p.kill()
    over = {line.split()[1] for line in _logged(tmp_path, "torn-down")}
    for line in _logged(tmp_path, "running"):
        if (pid := line.split()[1]) not in over:
            with contextlib.suppress(ProcessLookupError):
                os.kill(int(pid), signal.SIGKILL)


def _logged(tmp_path, what: str) -> list[str]:
    log = tmp_path / "log"
    return [line for line in log.read_text().splitlines() if line.startswith(what)] if log.exists() else []


def _until(tmp_path, what: str, p: subprocess.Popen, *, times: int = 2) -> None:
    deadline = time.monotonic() + 60
    while len(_logged(tmp_path, what)) < times:
        assert p.poll() is None and time.monotonic() < deadline, f"no {what!r} from {times} cells"
        time.sleep(0.05)


@pytest.mark.parametrize("how", [{}, {"slow_start": True}, {"background": True}], ids=["running", "starting", "background"])
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_an_interrupt_lets_the_cells_tear_themselves_down(tmp_path, signum, how):
    p = _start_suite(tmp_path, cells_end=True, **how)
    try:
        p.send_signal(signum)
        out, _ = p.communicate(timeout=30)
    finally:
        _end(tmp_path, p)
    assert p.returncode == 130 and "interrupted — waiting for the running cells" in out, out
    assert len(_logged(tmp_path, "torn-down")) == 2 and "Traceback" not in out
    assert not _logged(tmp_path, "ssh") and "🧹" not in out   # nothing left for the suite to clean


@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_a_second_interrupt_goes_straight_to_the_clean_up_of_the_cells_own_endpoints(tmp_path, signum):
    p = _start_suite(tmp_path, cells_end=False)
    try:
        p.send_signal(signum)
        _until(tmp_path, "told", p)          # it waits for them now, up to CELL_STOP_GRACE_S
        p.send_signal(signum)
        out, _ = p.communicate(timeout=30)
    finally:
        _end(tmp_path, p)
    assert p.returncode == 130 and out.count("🧹 cleanup") == 2 and "Traceback" not in out, out
    asked = _logged(tmp_path, "ssh")
    for user in ("hpcbridge-test-00@", "hpcbridge-test-01@"):   # its endpoint's id, its jobs, the delete, its jobs again
        look_up, _, delete, _ = [line for line in asked if user in line]
        assert "hpc-bridge-fake-" in look_up and "hpc-bridge-fake-" in delete   # its own endpoint
    assert len(asked) == 8 and not any("scancel -u" in line for line in asked)   # never all of the user's jobs


def test_what_is_said_when_nobody_reads_it_goes_nowhere_and_leaves_no_file_open():
    # Ctrl-C also ends a `| tee`: the clean-up goes on printing into a closed pipe
    reader, writer = os.pipe()
    os.close(reader)
    code = "import os, sys; from agentic.cli import say; say('a'); say('b'); print(os.open(os.devnull, 0), file=sys.stderr)"
    ran = subprocess.run([sys.executable, "-c", code], cwd=REPO, stdout=writer, stderr=subprocess.PIPE, text=True)
    os.close(writer)
    assert (ran.returncode, ran.stderr.split()) == (0, ["3"])   # the lowest number still free: nothing but 0, 1 and 2 is open


def test_the_clean_up_goes_on_to_the_next_cell_when_one_fails(monkeypatch, capsys):
    ran = []

    def run(argv, **_kw):
        ran.append(argv)
        if len(ran) == 1:
            raise subprocess.TimeoutExpired(argv, 60)
        return subprocess.CompletedProcess(argv, 0, f"HPCB_SAID\n{BEGAN + 60}\n11111111-2222-3333-4444-555555555555\n", "")

    monkeypatch.setattr(suite.subprocess, "run", run)
    monkeypatch.setattr(suite, "stop_admin_tap", lambda runid: "no tap")
    suite.emergency_cleanup({f"{BEGAN}-1-1": "hpcbridge-test-00", f"{BEGAN}-1-2": "hpcbridge-test-01"}, _fake(monkeypatch))
    assert "cleanup failed: TimeoutExpired" in capsys.readouterr().out
    assert all("hpcbridge-test-01@" in " ".join(argv) for argv in ran[1:]) and len(ran) > 2
    assert f"hpc-bridge-fake-{BEGAN}-1-2" in ran[1][-1] and "uep.11111111-2222-3333-4444-555555555555" in ran[-1][-1]


@pytest.mark.parametrize("port2", [None, "2273"])
def test_a_cell_on_two_facilities_is_cleaned_up_at_the_second_too_though_the_first_is_dead(monkeypatch, capsys, port2):
    # each has its own login node and its own Slurm: the second's jobs were left to run
    monkeypatch.setenv("HPCB_FAKE_SSH_PORT", "2272")
    monkeypatch.delenv("HPCB_FAKE_SSH_PORT2", raising=False)
    if port2:
        monkeypatch.setenv("HPCB_FAKE_SSH_PORT2", port2)
    ran: dict[str, list[str]] = {}

    def run(argv, **kw):
        assert argv[0] == "ssh" and argv[-2] == "hpcbridge-test-00@localhost" and argv.count("-p") == 1
        port = argv[argv.index("-p") + 1]
        ran.setdefault(port, []).append(argv[-1])
        if port == "2272":
            raise subprocess.TimeoutExpired(argv, kw["timeout"])
        return subprocess.CompletedProcess(argv, 0, f"HPCB_SAID\n{BEGAN}\n11111111-2222-3333-4444-555555555555\n", "")

    monkeypatch.setattr(suite.subprocess, "run", run)
    monkeypatch.setattr(suite, "stop_admin_tap", lambda runid: "no tap")
    suite.emergency_cleanup({f"{BEGAN}-1-1": "hpcbridge-test-00"}, _fake(monkeypatch, "tandem"))
    first, second = ran["2272"], ran.get(port2 or "2223", [])
    there = f"hpc-bridge-fake-{BEGAN}-1-1-login-b"   # as the run calls its endpoint there (`setup.sites`)
    assert len(ran) == 2 and len(first) == 1 and "login-b" not in first[0]
    assert len(second) == 4 and there in second[0] and "scancel" in second[1] and there in second[2]
    said = capsys.readouterr().out
    assert said.index("cleanup failed: TimeoutExpired") < said.index(f"endpoint {there} + its blocks")


def test_at_the_second_facility_only_that_cells_jobs_of_that_user_go(monkeypatch, tmp_path, capsys):
    me = "hpcbridge-test-00"
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), me, BEGAN + 60), ("45", "R", _own(2), me, BEGAN - 60),
                      ("46", "R", _own(3), "hpcbridge-test-01", BEGAN + 60), ("48", "R", "my-analysis", me, BEGAN + 60))
    on_login_node = suite.subprocess.run
    second = os.environ.get("HPCB_FAKE_SSH_PORT2", "2223")
    monkeypatch.setattr(suite.subprocess, "run", lambda argv, **kw: on_login_node(argv, **kw) if second in argv
                        else subprocess.CompletedProcess(argv, 255, "", "no route"))
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch, "tandem"))
    assert log.exists() and log.read_text() == "41\n"
    assert "own jobs — left: 45" in capsys.readouterr().out


def test_the_clean_up_signs_in_with_the_key_the_cells_used(monkeypatch, tmp_path):
    ran = []
    monkeypatch.setattr(suite.subprocess, "run", lambda argv, **_kw: ran.append(argv) or subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(suite, "stop_admin_tap", lambda runid: "no tap")
    monkeypatch.setattr(suite, "REPO", tmp_path)
    target = _fake(monkeypatch)
    (tmp_path / "agentic").mkdir()
    for in_shell, in_file, key in ((None, "", target.default_key), ("", "", target.default_key), ("", "/k/file", "/k/file"),
                                   ("/k/shell", "/k/file", "/k/shell")):
        (tmp_path / "agentic" / ".env").write_text(f"HPCB_TEST_SSH_KEY={in_file}\n")
        monkeypatch.delenv("HPCB_TEST_SSH_KEY", raising=False)
        if in_shell is not None:
            monkeypatch.setenv("HPCB_TEST_SSH_KEY", in_shell)
        suite.emergency_cleanup({f"{BEGAN}-1-1": "hpcbridge-test-00"}, target)
        assert key in ran[-1], (in_shell, in_file)


BEGAN = 1798279200   # 2026-12-26 10:00:00 UTC: when the abandoned cell of these tests was started

# A login node's `squeue` and `qstat -f`, which print a time as the real ones do: in the zone and, on Slurm, the format the
# environment asks for (`old`: a Slurm that knows no format). `squeue` lists the user it is asked for, `qstat -f` everybody,
# and that one goes on in a next line, after a tab, where a line is longer than `fold`. A job that was cancelled is still
# there, ending. One named `uep.<…>` is a block Globus Compute submitted: that is in the path of its output.
_JOBS = """#!{python}
import json, os, sys, time
def jobs():
    log = {log!r}
    cancelled = open(log).read().replace(".pbsserver", "").split() if {obeys} and os.path.exists(log) else []
    for jid, state, name, user, at in json.load(open({jobs!r})):
        yield jid, {ending!r} if jid.split("_")[0] in cancelled else state, name, user, at
def output(name, user):
    return f"/home/{{user}}/.globus_compute/{{name}}/submit_scripts/block-0.stdout" if name.startswith("uep.") else "/dev/null"
"""
_SQUEUE = _JOBS + """
asked = dict(zip(sys.argv, sys.argv[1:]))
fmt = "%Y-%m-%dT%H:%M:%S" if {old} else os.environ.get("SLURM_TIME_FORMAT", "%Y-%m-%dT%H:%M:%S")
for jid, state, name, user, at in jobs():
    if user == asked["-u"] and "-O" in asked:
        print(f"{{jid:<24}}{{output(name, user):<1024}}")
    elif user == asked["-u"]:
        when = time.strftime(fmt, time.localtime(at)) if at else "N/A"
        print(asked["-o"].replace("%i", jid).replace("%F", jid.split("_")[0]).replace("%t", state).replace("%j", name)
              .replace("%V", when))
"""
_QSTAT = _JOBS + """
for jid, state, name, user, at in jobs():
    print(f"Job Id: {{jid}}.pbsserver")
    for line in (f"    Job_Name = {{name}}", f"    Job_Owner = {{user}}@login", f"    job_state = {{state}}", "    queue = workq",
                 *((f"    ctime = {{time.ctime(at)}}", f"    mtime = {{time.ctime(at + 5)}}") if at else ()),
                 f"    Output_Path = login:{{output(name, user)}}"):
        print("\\n\\t".join(line[i:i + {fold}] for i in range(0, len(line), {fold})))
"""


def _login_node(monkeypatch, tmp_path, *jobs, old: bool = False, ahead_s: int = 0, fold: int = 79, profile: str = ":", **stubs):
    """The suite's ssh runs its command in a shell of this machine's, as the user it signs in as, on a login node in Tokyo
    with `jobs` in the queue: (id, state, name, user, when it was submitted) each. It is 21 hours after `BEGAN` here, and
    there too, but for the `ahead_s` seconds its clock is ahead. The user's login `profile` runs first. Returns the log of
    the cancels."""
    env, log = _stub_cluster(tmp_path, **stubs)
    (tmp_path / "jobs.json").write_text(json.dumps(jobs))
    for name, body, ending in (("squeue", _SQUEUE, "CG"), ("qstat", _QSTAT, "E")):
        (tmp_path / "bin" / name).write_text(body.format(
            python=sys.executable, jobs=str(tmp_path / "jobs.json"), old=old, log=str(log), ending=ending, fold=fold,
            obeys=not stubs.get("cancel_rc")))
    monkeypatch.setattr(suite.time, "time", lambda: BEGAN + 21 * 3600 + 0.5)
    (tmp_path / "bin" / "date").write_text(f'#!/bin/sh\n[ "$*" = +%s ] && echo {BEGAN + 21 * 3600 + ahead_s}\n')
    (tmp_path / "bin" / "date").chmod(0o755)
    (tmp_path / "bin" / "whoami").write_text('#!/bin/sh\necho "$SIGNED_IN_AS"\n')
    (tmp_path / "home").mkdir()
    shell = subprocess.run

    def ssh(argv, **kw):
        assert argv[0] == "ssh"
        user = next(word for word in argv if "@" in word).split("@")[0]
        return shell(["bash", "-c", f"{profile}; {argv[-1]}"], **kw, env={
            **env, "HOME": str(tmp_path / "home"), "TZ": "Asia/Tokyo", "LC_ALL": "C", "SIGNED_IN_AS": user})

    monkeypatch.setattr(suite.subprocess, "run", ssh)
    monkeypatch.setattr(suite, "stop_admin_tap", lambda runid: "no tap")
    return log


def _own(n: int, kind: str = "job") -> str:
    return f"hpcb-{kind}-{n:012x}"


def _registered(tmp_path, runid: str, eid: str) -> None:
    """The cell's endpoint, as its own directory on the login node says it."""
    d = tmp_path / "home/.globus_compute" / f"hpc-bridge-fake-{runid}"
    d.mkdir(parents=True)
    (d / "endpoint.json").write_text(json.dumps({"endpoint_id": eid}))


# `fold`: a name, an owner or a time that goes on in the next line of `qstat -f`
@pytest.mark.parametrize(("scheduler", "how"), [("slurm", {}), ("slurm", {"old": True}), ("pbs", {}), ("pbs", {"fold": 25})],
                         ids=["slurm", "old-slurm", "pbs", "pbs-folded"])
def test_the_clean_up_cancels_the_jobs_hpc_bridge_submitted_in_the_abandoned_cell_and_no_others(monkeypatch, tmp_path, capsys,
                                                                                                scheduler, how):
    # they carry no endpoint's marker, so they were left to run (and bill) after a killed cell
    waiting, ending = ("PD", "CG") if scheduler == "slurm" else ("Q", "E")
    me, other = "hpcbridge-test-00", "hpcbridge-test-01"
    log = _login_node(
        monkeypatch, tmp_path,
        ("41", "R", _own(0xa1), me, BEGAN + 60),                  # its block
        ("42", waiting, _own(0xa2), me, BEGAN + 20 * 3600),       # a job of its batch, the next day in Tokyo and in UTC
        ("43", "R", _own(0xa3, "swm"), me, BEGAN + 90),           # its swarm's job
        ("44", ending, _own(0xa4), me, BEGAN + 60),               # ends already
        ("45", "R", _own(0xb1), me, BEGAN - 60),                  # an earlier cell's of this user, left on purpose
        ("46", "R", _own(0xc1), other, BEGAN + 60),               # a cell that runs beside it
        ("47", "R", "hpcb-sat", me, BEGAN + 60),                  # a scenario's own: its `cleanup` knows it
        ("48", "R", "my-analysis", me, BEGAN + 60),
        ("49", "R", "hpcb-job-0a-mine", me, BEGAN + 60), ("50", "R", "my-hpcb-job-0a", me, BEGAN + 60), **how)
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch, scheduler=scheduler))
    ids = "41 42 43" if scheduler == "slurm" else "41.pbsserver 42.pbsserver 43.pbsserver"
    assert log.read_text() == ids + "\n"
    said = capsys.readouterr().out
    assert f"   hpc-bridge's own jobs — cancelled: {ids}\n" in said
    left = "45" if scheduler == "slurm" else "45.pbsserver"   # a person decides about it
    assert f"   hpc-bridge's own jobs — left: {left} (submitted 20261226095900 UTC)\n" in said
    assert said.count("own jobs — ") == 2 and "NOT KNOWN" not in said   # nothing more was found once the endpoint was deleted


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
@pytest.mark.parametrize("ahead_s", [-3600, 3600], ids=["behind", "ahead"])
def test_the_cells_start_is_read_off_the_login_nodes_clock(monkeypatch, tmp_path, capsys, scheduler, ahead_s):
    # by this machine's, one an hour behind would leave the cell's jobs to run, and one an hour ahead take an earlier cell's
    me, started = "hpcbridge-test-00", BEGAN + ahead_s
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), me, started + 60), ("45", "R", _own(2), me, started - 60),
                      ahead_s=ahead_s)
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch, scheduler=scheduler))
    assert log.read_text().replace(".pbsserver", "") == "41\n"
    assert "own jobs — left: 45" in capsys.readouterr().out.replace(".pbsserver", "")


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
def test_what_a_login_profile_prints_is_neither_the_time_nor_an_endpoint(monkeypatch, tmp_path, capsys, scheduler):
    # each line after the first was read as an endpoint's id: a blank one made the marker `uep.`, which all their blocks carry
    me, mine, other = "hpcbridge-test-00", "11111111-2222-3333-4444-555555555555", "66666666-7777-8888-9999-000000000000"
    log = _login_node(
        monkeypatch, tmp_path, ("41", "R", _own(1), me, BEGAN + 60), ("45", "R", _own(2), me, BEGAN - 60),
        ("51", "R", f"uep.{mine}.0a", me, BEGAN + 60), ("52", "R", f"uep.{other}.0a", me, BEGAN + 60),
        profile=f"echo {BEGAN - 3600}; echo; echo Your last session was; echo {other}")
    _registered(tmp_path, f"{BEGAN}-77-1", mine)
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch, scheduler=scheduler))
    assert set(log.read_text().replace(".pbsserver", "").split()) == {"41", "51"}
    said = capsys.readouterr().out.replace(".pbsserver", "")
    assert "own jobs — cancelled: 41\n" in said and "its endpoint — cancelled: 51\n" in said and "last session" not in said


def test_a_login_node_that_does_not_tell_its_time_loses_no_job_and_it_is_said(monkeypatch, tmp_path, capsys):
    me = "hpcbridge-test-00"
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), me, BEGAN + 60))
    (tmp_path / "bin" / "date").write_text("#!/bin/sh\nexit 1\n")
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch))
    assert not log.exists() and "own jobs — NOT KNOWN to be cancelled: the login node did not tell its time" in capsys.readouterr().out


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
def test_an_own_job_whose_time_cannot_be_read_is_left_and_named(monkeypatch, tmp_path, capsys, scheduler):
    me = "hpcbridge-test-00"
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), me, None))
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch, scheduler=scheduler))
    assert not log.exists()
    assert "own jobs — left: 41 (submitted at a time that could not be read)\n" in capsys.readouterr().out.replace(".pbsserver", "")


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
def test_a_queue_that_cannot_be_read_is_not_an_empty_one(monkeypatch, tmp_path, capsys, scheduler):
    me = "hpcbridge-test-00"
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), me, BEGAN + 60))
    (tmp_path / "bin" / ("squeue" if scheduler == "slurm" else "qstat")).write_text("#!/bin/sh\nexit 3\n")
    _registered(tmp_path, f"{BEGAN}-77-1", "11111111-2222-3333-4444-555555555555")
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch, scheduler=scheduler))
    said = capsys.readouterr().out
    assert not log.exists() and "cancelled: none" not in said
    for whose in ("hpc-bridge's own jobs", "its endpoint"):
        assert f"   {whose} — NOT KNOWN: the queue could not be read (rc=3)\n" in said


def test_a_job_array_is_cancelled_whole_by_its_own_id(monkeypatch, tmp_path):
    # `%i` prints the tasks that wait as `50_[2-9,...`, cut short where the list is long
    me = "hpcbridge-test-00"
    log = _login_node(monkeypatch, tmp_path, ("50_1", "R", _own(1), me, BEGAN + 60), ("50_[2-9,...", "PD", _own(1), me, BEGAN + 60),
                      ("51", "R", _own(2), me, BEGAN + 60))
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch))
    assert log.read_text() == "50 51\n"


def test_the_jobs_go_before_the_endpoint_is_deleted_and_one_submitted_meanwhile_after_it(monkeypatch, tmp_path, capsys):
    me = "hpcbridge-test-00"
    jobs = [("41", "R", _own(1), me, BEGAN + 60)]
    log = _login_node(monkeypatch, tmp_path, *jobs)
    on_login_node, cancelled_by_then = suite.subprocess.run, []

    def run(argv, **kw):
        if "HPCB_DELETE" not in argv[-1]:
            return on_login_node(argv, **kw)
        cancelled_by_then.append(log.read_text() if log.exists() else "")   # the bill has stopped
        (tmp_path / "jobs.json").write_text(json.dumps([*jobs, ("42", "PD", _own(2), me, BEGAN + 21 * 3600)]))
        raise subprocess.TimeoutExpired(argv, kw["timeout"])

    monkeypatch.setattr(suite.subprocess, "run", run)
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch))
    said = capsys.readouterr().out
    assert cancelled_by_then == ["41\n"] and log.read_text() == "41\n42\n"
    assert "own jobs — cancelled: 41\n" in said and "own jobs — cancelled: 42\n" in said
    assert "its endpoint — NOT KNOWN to be stopped and deleted (no answer in 120 s)" in said


def test_a_cancel_that_does_not_answer_is_said_and_the_endpoint_still_goes(monkeypatch, tmp_path, capsys):
    me = "hpcbridge-test-00"
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), me, BEGAN + 60))
    on_login_node, steps = suite.subprocess.run, []

    def run(argv, **kw):
        done = on_login_node(argv, **kw)
        steps.append(next((step for step in ("scancel", "HPCB_DELETE") if step in argv[-1]), "look-up"))
        if steps.count("scancel") == 1 and steps[-1] == "scancel":
            raise subprocess.TimeoutExpired(argv, kw["timeout"])   # it got there all the same
        return done

    monkeypatch.setattr(suite.subprocess, "run", run)
    suite.emergency_cleanup({f"{BEGAN}-77-1": me}, _fake(monkeypatch))
    said = capsys.readouterr().out
    assert steps == ["look-up", "scancel", "HPCB_DELETE", "scancel"] and log.read_text() == "41\n"
    assert "   its jobs — NOT KNOWN to be cancelled (no answer in 60 s)\n" in said
    assert "   hpc-bridge's own jobs — cancelled: none\n" in said   # after it, there is nothing left to cancel


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
def test_each_abandoned_cells_own_jobs_go_from_its_own_start_as_its_own_user(monkeypatch, tmp_path, scheduler):
    log = _login_node(monkeypatch, tmp_path,
                      ("41", "R", _own(1), "hpcbridge-test-00", BEGAN + 60), ("42", "R", _own(2), "hpcbridge-test-01", BEGAN + 60),
                      ("43", "R", _own(3), "hpcbridge-test-01", BEGAN + 660), ("44", "R", _own(4), "hpcbridge-test-02", BEGAN + 660))
    suite.emergency_cleanup({f"{BEGAN}-77-1": "hpcbridge-test-00", f"{BEGAN + 600}-77-2": "hpcbridge-test-01"},
                            _fake(monkeypatch, scheduler=scheduler))
    assert [line.replace(".pbsserver", "") for line in log.read_text().splitlines()] == ["41", "43"]


def test_a_cancel_the_scheduler_refuses_is_said_and_so_is_a_clean_up_that_did_not_answer(monkeypatch, tmp_path, capsys):
    log = _login_node(monkeypatch, tmp_path, ("41", "R", _own(1), "hpcbridge-test-00", BEGAN + 60),
                      ("42", "R", _own(2), "hpcbridge-test-01", BEGAN + 60), cancel_rc=1, cancel_err="not now\n")
    cells = {f"{BEGAN}-77-1": "hpcbridge-test-00", f"{BEGAN}-77-2": "hpcbridge-test-01"}
    suite.emergency_cleanup(cells, _fake(monkeypatch))
    said = capsys.readouterr().out
    assert log.read_text() == "41\n41\n42\n42\n"   # tried again after the delete; and the refusal does not stop the second cell's
    for job in ("41", "42"):
        assert said.count(f"hpc-bridge's own jobs — cancel FAILED (rc=1) for {job}: not now") == 1
    monkeypatch.setattr(suite.subprocess, "run", lambda argv, **_kw: subprocess.CompletedProcess(argv, 255, "", "no route"))
    suite.emergency_cleanup(cells, _fake(monkeypatch))
    assert capsys.readouterr().out.count("own jobs — NOT KNOWN to be cancelled: the login node did not tell its time (rc=255)") == 2


@pytest.mark.slow   # one cell does not end when told to, and the suite waits for it
def test_an_abandoned_cells_user_is_nobody_elses_until_the_clean_up_is_over(monkeypatch, tmp_path):
    # its jobs are found by their user and their time: a cell another suite starts as that user meanwhile would lose its own
    monkeypatch.setenv("HPCB_TEST_LOG", str(tmp_path / "log"))
    ends = _CELL.replace('os.environ["HPCB_TEST_CELL_ENDS"] == "yes"', 'sys.argv[1] == "ends"')
    monkeypatch.setattr(suite, "CELL_STOP_GRACE_S", 5)
    s = _suite(monkeypatch, tmp_path, Job("ends", "m"), Job("goes on", "m"), cell=ends)
    others, seen = PoolClaims(tmp_path / "claims"), []
    monkeypatch.setattr(suite, "emergency_cleanup",
                        lambda inflight, _target: seen.append((list(inflight.values()), others.busy(suite.POOL))))

    async def interrupt_it_once_both_run() -> None:
        running, deadline = asyncio.create_task(s.run()), time.monotonic() + 60
        while len(_logged(tmp_path, "running")) < 2:
            assert not running.done() and time.monotonic() < deadline
            await asyncio.sleep(0.02)
        running.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await running

    try:
        asyncio.run(interrupt_it_once_both_run())
        ((abandoned, busy),) = seen
        assert len(abandoned) == 1 and busy == abandoned
        assert others.busy(suite.POOL) == []   # and free after it
    finally:
        for line in _logged(tmp_path, "running"):
            with contextlib.suppress(ProcessLookupError):
                os.kill(int(line.split()[1]), signal.SIGKILL)


def test_the_report_of_a_cell_names_its_user_and_its_result(capsys):
    suite.report([CellResult(JOB, "hpcbridge-test-02", FAILED, "RESULT: FAILED — compute_ran")])
    assert "  ✗ happy_path · claude-opus-5 @ default · hpcbridge-test-02 — RESULT: FAILED — compute_ran" in capsys.readouterr().out
