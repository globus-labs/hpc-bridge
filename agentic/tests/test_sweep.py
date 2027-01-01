"""The profile sweep (agentic/cli/sweep.py): its table names real scenarios that can run where it puts them and leaves none
out unsaid, and its loop, run on stub suites, cells and clusters, boots and counts what the table says."""
from __future__ import annotations

import os
import re
import signal
import subprocess
import time

import pytest

from agentic.cli import suite, sweep
from agentic.cli.cell import PER_CELL
from agentic.cli.sweep import SCHEDULE
from agentic.harness import spec
from agentic.harness.checks import returning
from agentic.harness.world import targets, topology
from agentic.harness.world.midrun_hooks import CLI_OPERATORS, FREE_OPERATORS, operator_refusal
from agentic.tests._support import AGENTIC, REPO, _stubbed_sweep, _sweep

SCENARIOS = set(spec.discover())
AGENT = {name for profile in SCHEDULE.values() for name in profile.agent}
NO_SKILL = {name for profile in SCHEDULE.values() for name in profile.no_skill}
SCRIPTED = {name for profile in SCHEDULE.values() for name in profile.scripted}
# The network topologies in the sweep's order, with the cluster profile each boots: vip fronts `site`'s two login nodes.
TOPOLOGY_CELLS = [("in_network", "default"), ("host_forward", "default"), ("bastion", "default"), ("vip", "site")]


# ---- the table -------------------------------------------------------------------------------------------------------

def test_every_scenario_but_the_value_studys_is_swept():
    """A new scenario cannot drop out of the sweeps unnoticed."""
    value = {name for name in SCENARIOS if spec.load(name).kind == "value"}
    left_out = SCENARIOS - AGENT - NO_SKILL - SCRIPTED - value
    assert not left_out, f"no profile runs {sorted(left_out)}: add each to SCHEDULE"
    assert SCENARIOS - value == AGENT | NO_SKILL | SCRIPTED   # no stale name, and the study's are run by hand


def _fake(monkeypatch, profile):
    monkeypatch.setenv("HPCB_FAKE_PROFILE", profile)
    return targets.get("fake")


def test_every_cluster_profile_is_swept_and_can_run_what_the_sweep_puts_on_it(monkeypatch):
    clusters = {name: profile.cluster or name for name, profile in SCHEDULE.items() if name != "topology"}
    by_hand = {"tandem"}   # the Tandem Fault A/B's, which is no check of hpc-bridge
    assert set(clusters.values()) | by_hand == {
        p.name for p in (AGENTIC / "fakecluster" / "profiles").iterdir() if p.is_dir()}
    for name, cluster in clusters.items():
        target = _fake(monkeypatch, cluster)
        for scenario in (*SCHEDULE[name].agent, *SCHEDULE[name].scripted):
            assert suite.why_not_here(spec.load(scenario), target) is None, (name, scenario)
    cell = spec.load("topology_roundtrip")
    for _, cluster in TOPOLOGY_CELLS:   # `topology` boots a cluster for each cell
        assert suite.why_not_here(cell, _fake(monkeypatch, cluster)) is None, cluster


def test_a_scripted_cell_has_a_script_for_every_session_and_an_agent_cell_is_for_a_model():
    for s in map(spec.load, SCRIPTED):
        assert s.script or (s.phases and all(isinstance(p, spec.ScriptPhase) for p in s.phases)), s.name
    assert not [name for name in AGENT if spec.load(name).scripted]


def test_the_scripted_cells_that_run_on_more_than_one_scheduler():
    """A cell that also runs on `default` could drop out of these unnoticed, so they are pinned."""
    pbs = SCHEDULE["pbs"].scripted   # one of each family that has a block of hpc-bridge's own, then PBS's hand submission
    assert pbs == ("repl_core_scripted", "repl_two_nodes_scripted", "batch_abort_midrun", "campaign_abort_with_backlog",
                   "stop_asks_every_kind", "hand_submit_gated_adopted", "services_live", "expanse_live")   # the last three are PBS's alone
    assert set(pbs[:-3]) <= set(SCHEDULE["default"].scripted)
    assert set(SCHEDULE["stewards_pbs"].scripted) < set(SCHEDULE["stewards"].scripted)
    assert SCHEDULE["mep"].scripted == ("reap_replaced_block", "mep_batch_fanout", "two_facilities", "wait_for_federated")
    assert SCHEDULE["pbs_mep"].scripted == ("mep_campaign_drain_only", "mep_campaign_min_blocks_refused")
    assert {"site_backstop_grptresmins", "batch_gpu_rows"} <= set(SCHEDULE["site"].scripted)


def test_sweep_never_defaults_to_fable():
    assert sweep.parser().parse_args([]).models == suite.parser().parse_args([]).models == "claude-opus-5"


def test_the_docs_list_every_scenario_and_count_them_right():
    # doc drift (itinerary review 2026-10-13): README's list named 18 of 48 scenarios, HANDOFF said 46
    readme = (AGENTIC / "README.md").read_text()
    block = re.search(r"^  scenarios/ +← (.*?)^  runs/", readme, re.S | re.M)
    assert block and f"{len(SCENARIOS)} scenarios" in block.group(1), "agentic/README.md lost its scenarios/ block"
    folders = {}
    for file in spec.discover().values():
        folders.setdefault(file.parent.name, set()).add(file.stem)
    listed = {}
    for folder, count, names in re.findall(r"^    (\w+)/ +← (\d+): [^\n]*\n(.*?)(?=^    \w|\Z)", block.group(1), re.S | re.M):
        listed[folder] = {x.strip() for line in names.splitlines() for x in line.split(": ", 1)[-1].split("·")} - {""}   # "<label>: a · b"
        assert int(count) == len(listed[folder]), folder
    assert listed == folders
    handoff = (REPO / "HANDOFF.md").read_text()
    counts = {int(n) for n in re.findall(r"(\d+) scenarios\b", handoff)}
    assert counts == {len(SCENARIOS)}, (counts, len(SCENARIOS))


# ---- the smoke tier --------------------------------------------------------------------------------------------------

def test_the_smoke_tier_is_these_cells_of_the_full_sweep():
    assert {name: (p.agent, p.no_skill, p.scripted) for name, p in sweep.schedule("smoke").items()
            if p.agent or p.no_skill or p.scripted} == {
        "default": (("happy_path", "gated_provision", "spend_refusal", "batch_fanout_collect"), ("spend_gate_enforced",),
                    ("campaign_pool_scale_out", "repl_core_scripted", "batch_rows_overlap")),
        "site": (("gpu_rule", "login_pin_teardown"), (), ("site_backstop_grptresmins",)),
        "mep": (("fake_mep_compute",), (), ())}
    for name, cells in sweep.SMOKE.items():   # each is a cell of that profile, so none is dropped without a word
        profile = SCHEDULE[name]
        assert set(cells) <= {*profile.agent, *profile.no_skill, *profile.scripted}, name
    assert sweep.schedule("full") is SCHEDULE


@pytest.mark.parametrize("email, clusters, cells", [("", 2, 11), ("ops@example.org", 3, 12)])
def test_the_smoke_tier_boots_two_clusters_and_a_third_with_a_contact_address(tmp_path, email, clusters, cells):
    r, calls, summary, _ = _sweep(tmp_path, "--tier", "smoke", HPCB_MEP_EMAIL=email)
    assert r.returncode == 0, r.stdout + r.stderr
    suites = [c for c in calls if c["tool"] == "suite"]
    assert [_arg(c, "--profile") for c in suites] == ["default", "site", "mep"][:clusters]
    assert all("--reset-cluster" in c["argv"] for c in suites) and not [c for c in calls if c["tool"] in ("up.sh", "down.sh")]
    assert _arg(suites[1], "--scenarios") == "gpu_rule,login_pin_teardown"
    assert f"## totals — OK {cells} · FAILED 0 " in summary and summary.startswith("# smoke sweep ")
    assert ("## mep — SKIPPED (HPCB_MEP_EMAIL unset in agentic/.env)" in summary) == (not email)
    assert "## pbs" not in summary   # a profile the tier has nothing on is not mentioned


def test_the_smoke_tier_composes_with_the_profiles_and_the_operators(tmp_path):
    def ran(calls):
        return [name for c in calls for name in (_arg(c, "--scenarios").split(",") if c["tool"] == "suite" else [c["argv"]])]

    _, calls, summary, _ = _sweep(tmp_path / "a", "--tier", "smoke", "--profiles", "totp,site")
    assert ran(calls) == ["gpu_rule", "login_pin_teardown", "site_backstop_grptresmins"]   # the spend gate is default's
    assert "## totp — SKIPPED (--tier smoke: no cell of it here; not booted)" in summary
    _, calls, _, _ = _sweep(tmp_path / "b", "--tier", "smoke", "--operators", "pi", "--profiles", "default")
    assert ran(calls) == ["happy_path", "batch_fanout_collect", "spend_gate_enforced",
                          "campaign_pool_scale_out", "repl_core_scripted", "batch_rows_overlap"]
    _, calls, _, _ = _sweep(tmp_path / "c", "--tier", "smoke", "--paid-only")
    assert ran(calls) == ["gated_provision", "spend_refusal"]
    r, calls, _, _ = _sweep(tmp_path / "d", "--tier", "quick")
    assert r.returncode == 2 and "--tier" in r.stderr and not calls


# ---- the paid cells --------------------------------------------------------------------------------------------------

def test_the_free_wave_leaves_out_exactly_what_the_free_operators_cannot_drive():
    # a stale entry would hide a free cell; a missing one would launch a container just to skip it
    for op in sweep.OPERATORS:
        refused = {s.name for s in map(spec.load, AGENT | SCRIPTED | NO_SKILL)
                   if operator_refusal(op, persona=s.persona, phases=s.phases, hooks=s.midrun_hooks)}
        assert refused == sweep.cannot_drive(op) == (sweep.paid_only() if op in CLI_OPERATORS else set()), op


def test_every_operator_the_sweep_takes_is_let_in_by_every_cell_it_is_given():
    """A scenario that names its `operators` and leaves one out would be a container launched to say SKIPPED."""
    assert {"claude", "agy", *FREE_OPERATORS} == set(sweep.OPERATORS)
    left_out = {(name, op) for name in AGENT for op in sweep.OPERATORS
                if name not in sweep.cannot_drive(op) and (only := spec.load(name).operators) and op not in only}
    assert not left_out, sorted(left_out)


def test_the_cells_the_agent_clis_cannot_drive_are_these():
    """The list is worked out from the scenarios. One that joins it leaves the sweeps of codex, pi and hermes21, and is paid
    for from then on unless `alcf` runs it, so that is a change to make knowingly."""
    assert sweep.paid_only() == {
        "gated_provision", "spend_refusal", "endpoint_reuse_chain", "unknown_host_key", "spend_revoked", "block_reaped_resume",
        "esc_mid_call", "rich_gate", "partition_choice", "otp_preauth", "password_pusher", "wrong_code",
        "fake_mep_username_not_account", "terms_prestated", "terms_wanted", "mep_hand_batch_job_ask"}
    assert "orphaned_task" in SCHEDULE["default"].agent   # the Esc needs the SDK; a kill by command does not
    assert {"job_promote_track_cancel", "envelope_exhausted"} <= set(SCHEDULE["default"].agent)   # agent cells, free


# ---- the loop, on stubs (no docker, no cells) ------------------------------------------------------------------------

def _arg(call, flag):
    return call["argv"][call["argv"].index(flag) + 1]


def _free(profile):
    return [s for s in SCHEDULE[profile].agent if s not in sweep.paid_only()]


def _scripted(*profiles):
    return [(name, "script") for p in profiles for name in SCHEDULE[p].scripted]


def test_operators_boot_each_profile_once_and_run_its_free_cells_per_operator(tmp_path):
    r, calls, summary, root = _sweep(tmp_path, "--operators", "pi,codex,hermes21", "--profiles", "default,lmod,mep",
                                     HPCB_ALCF_WAIT_S="120", STUB_INFRA="happy_path")
    assert r.returncode == 0, r.stdout + r.stderr
    suites = [c for c in calls if c["tool"] == "suite"]
    assert [(_arg(c, "--profile"), c["operator"]) for c in suites] == [
        (p, op) for p in ("default", "lmod", "mep") for op in ("pi", "codex", "hermes21")]
    resets = [_arg(c, "--profile") for c in suites if "--reset-cluster" in c["argv"]]
    assert resets == ["default", "lmod", "mep"]                      # 3 resets for 3 profiles × 3 operators, not 9
    assert all(("--reset-cluster" in c["argv"]) == (c["operator"] == "pi") for c in suites)   # the first operator's
    for c in suites:   # the free wave's cells: the profile's, minus paid_only(), order kept
        assert _arg(c, "--scenarios").split(",") == _free(_arg(c, "--profile"))
        assert int(_arg(c, "--concurrency")) == SCHEDULE[_arg(c, "--profile")].parallel
    assert {c["wait"] for c in suites} == {"120"}                    # HPCB_ALCF_WAIT_S reaches every cell's suite
    cells = [c for c in calls if c["tool"] == "cell"]
    # spend_gate_enforced per operator, then the scripted cells ONCE under the script operator, whatever the operators
    assert [(c["argv"], c["operator"]) for c in cells] == [
        ("spend_gate_enforced", op) for op in ("pi", "codex", "hermes21")] + _scripted("default", "lmod", "mep")
    assert [c["profile"] for c in cells if c["argv"] == "lmod_bootstrap"] == ["lmod"]
    # without the skill, which would stop the agent before the server's own floor could
    assert {c["argv"] for c in cells if c["no_skill"] == "1"} == {"spend_gate_enforced"}
    # every summary row names its operator; INFRA counted apart, per operator
    rows = [ln for ln in summary.splitlines() if "RESULT:" in ln]
    assert rows and all(ln.lstrip().startswith(("[pi] ", "[codex] ", "[hermes21] ", "[script] ")) for ln in rows)
    assert "    [script] lmod_bootstrap (script) — RESULT: OK" in summary
    assert f"## totals [script] — OK {len(_scripted('default', 'lmod', 'mep'))} · FAILED 0 · INFRA 0 " in summary
    for op in ("pi", "codex", "hermes21"):
        n_ok = sum(1 for ln in rows if ln.lstrip().startswith(f"[{op}] ") and "RESULT: OK" in ln)
        assert f"## totals [{op}] — OK {n_ok} · FAILED 0 · INFRA 1 " in summary
        assert any((root / "agentic" / "runs").glob(f"sweep-*-default-{op}.log"))   # one log per profile+operator
        assert any((root / "agentic" / "runs").glob(f"sweep-*-default-spend_gate_enforced-{op}.log"))
    assert "## default [codex] — free wave leaves out (paid_only): gated_provision," in summary
    assert "free wave: HPCB_ALCF_WAIT_S=120" in summary


def test_the_alcf_operator_runs_every_agent_cell_for_free(tmp_path):
    r, calls, summary, _ = _sweep(tmp_path, "--operators", "codex,alcf", "--profiles", "default,pbs",
                                  "--models", "claude-opus-5,claude-haiku-5")
    assert r.returncode == 0, r.stdout + r.stderr
    given = {(_arg(c, "--profile"), c["operator"]): _arg(c, "--scenarios").split(",") for c in calls if c["tool"] == "suite"}
    assert given == {(p, op): list(SCHEDULE[p].agent) if op == "alcf" else _free(p) for p in ("default", "pbs") for op in ("codex", "alcf")}
    # a free operator's model is the endpoint's, so the no-skill cell runs once for it, not once for each of --models
    assert [c["operator"] for c in calls if c["argv"] == "spend_gate_enforced"] == ["codex", "alcf"]
    assert "free wave: operator codex — leaving out paid_only()" in summary
    assert "free wave: operator alcf — every agent cell" in summary
    assert "## default [alcf] — " in summary and "[alcf] — free wave leaves out" not in summary


def test_paid_only_runs_the_claude_operator_on_paid_cells_and_never_boots_a_profile_without_one(tmp_path):
    r, calls, summary, _ = _sweep(tmp_path, "--paid-only", "--profiles", "default,lmod,pbs")
    assert r.returncode == 0, r.stdout + r.stderr
    suites = [c for c in calls if c["tool"] == "suite"]
    assert [_arg(c, "--profile") for c in suites] == ["default", "pbs"]          # lmod has no paid cell: not booted
    assert all(c["operator"] == "claude" and "--reset-cluster" in c["argv"] for c in suites)
    assert _arg(suites[0], "--scenarios").split(",") == [s for s in SCHEDULE["default"].agent if s in sweep.paid_only()]
    assert _arg(suites[1], "--scenarios") == "gated_provision"
    assert not [c for c in calls if c["tool"] == "cell"]   # spend_gate_enforced / the scripted cells: not paid-only
    assert "## lmod — SKIPPED (--paid-only: no paid_only() cell here; not booted)" in summary


def test_the_mep_profiles_need_a_contact_address(tmp_path):
    needs = "mep,pbs_mep,stewards_pbs_mep"   # the last has scripted cells alone, and once booted without an address
    assert needs.split(",") == [n for n, p in SCHEDULE.items() if p.needs_email] == [n for n in SCHEDULE if n.endswith("mep")]
    r, calls, summary, _ = _sweep(tmp_path, "--profiles", needs, HPCB_MEP_EMAIL="")
    assert r.returncode == 0 and not calls
    assert all(f"## {p} — SKIPPED (HPCB_MEP_EMAIL unset in agentic/.env)" in summary for p in needs.split(","))
    _, calls, _, _ = _sweep(tmp_path / "with", "--profiles", "stewards_pbs_mep")
    assert [c["argv"] for c in calls if c["tool"] == "cell"] == ["steward_end_drains_first", "steward_block_idles_out"]


@pytest.mark.parametrize("args, why", [
    (("--paid-only", "--operators", "pi"), "only the claude operator"),
    (("--paid-only", "--operators", "alcf"), "--operators alcf runs those cells too, for free"),
    (("--operators", "nope"), "unknown operator nope"),
    (("--operators", "pi,codex,pi"), "operator pi is listed twice"),
    (("--operators", ""), "--operators '' names nothing"),   # `--operators "$FREE"`, not set: never the paid default
    (("--operators", " , "), "--operators ' , ' names nothing"),
    (("--models", ","), "--models ',' names nothing"),
    (("--paid",), "unrecognized arguments: --paid"),
])
def test_a_command_line_it_cannot_run_is_refused_before_anything_starts(tmp_path, args, why):
    r, calls, summary, _ = _sweep(tmp_path, *args, "--profiles", "default")
    assert r.returncode == 2 and why in r.stderr and not calls and not summary


@pytest.mark.parametrize("where", ["shell", "env file"])
def test_a_real_facility_is_refused_before_anything_starts(tmp_path, where):
    given = {"HPCB_TARGET": "facility:crux"} if where == "shell" else {"env_file": "HPCB_TARGET=facility:crux\n"}
    r, calls, summary, _ = _sweep(tmp_path, "--profiles", "default", **given)
    assert r.returncode == 2 and "python -m agentic run --target facility:<id>" in r.stderr and not calls and not summary


def test_a_list_of_profiles_that_names_none_is_refused(tmp_path):
    r, calls, summary, _ = _sweep(tmp_path, "--profiles", ",")
    assert r.returncode == 2 and "--profiles ',' names nothing" in r.stderr and not calls and not summary


def test_without_the_flags_the_sweep_runs_as_before_and_counts_infra_apart(tmp_path):
    r, calls, summary, root = _sweep(tmp_path, "--profiles", "default,lmod", STUB_INFRA="lmod_bootstrap")
    assert r.returncode == 0, r.stdout + r.stderr
    suites = [c for c in calls if c["tool"] == "suite"]
    assert [(_arg(c, "--profile"), c["operator"], "--reset-cluster" in c["argv"]) for c in suites] == [
        ("default", "claude", True), ("lmod", "claude", True)]
    assert _arg(suites[0], "--scenarios").split(",") == list(SCHEDULE["default"].agent)     # every cell: the paid wave
    rows = [ln for ln in summary.splitlines() if "RESULT:" in ln]
    assert rows and not any("[claude]" in ln for ln in rows)                    # untagged, as before
    assert "## default — " in summary and "free wave" not in summary
    n_ok = sum("RESULT: OK" in ln for ln in rows)
    assert f"## totals — OK {n_ok} · FAILED 0 · INFRA 1 " in summary
    assert sorted(p.name.split("-", 3)[-1] for p in (root / "agentic" / "runs").glob("sweep-*.log")) == sorted([
        "default-spend_gate_enforced.log", "default.log",
        *(f"default-script-{b}.log" for b in SCHEDULE["default"].scripted), "lmod-script-lmod_bootstrap.log", "lmod.log"])


def test_the_suites_and_cells_run_the_sweeps_own_code_whatever_shell_it_came_from(tmp_path):
    r, calls, _, _ = _sweep(tmp_path, "--profiles", "lmod", PYTHONPATH=f"{REPO}{os.pathsep}/another/checkout")
    assert r.returncode == 0, r.stdout + r.stderr
    assert [(c["tool"], c["code"]) for c in calls if "code" in c] == [("suite", str(REPO)), ("cell", str(REPO))]


_ONE_CELLS_OWN = {"HPCB_NO_SKILL": "1", "HPCB_MODEL": "left-over", "HPCB_EFFORT": "low", "HPCB_PERSONA": "novice",
                  "HPCB_RUNID": "r-old"}


@pytest.mark.parametrize("where", ["shell", "env_file"])
def test_what_belongs_to_one_cell_never_reaches_a_sweeps_cells(tmp_path, where):
    # a leftover HPCB_NO_SKILL in agentic/.env withheld the skill from every cell the sweep starts itself, unseen
    left = _ONE_CELLS_OWN if where == "shell" else {"env_file": "".join(f"{k}={v}\n" for k, v in _ONE_CELLS_OWN.items())}
    r, calls, _, _ = _sweep(tmp_path, "--operators", "claude,pi", "--profiles", "default,slices", "--models", "m1", **left)
    assert r.returncode == 0 and set(_ONE_CELLS_OWN) == PER_CELL, r.stdout + r.stderr
    cells = [c for c in calls if c["tool"] == "cell"]
    gate = [c for c in cells if c["argv"] == "spend_gate_enforced"]
    assert [(c["operator"], c["no_skill"], c["model"]) for c in gate] == [("claude", "1", "m1"), ("pi", "1", "m1")]   # its own
    rest = [c for c in cells if c not in gate]
    assert len(rest) > 5 and not [c for c in rest if c["no_skill"] or c["model"]]
    assert not [c for c in cells if c["others"]]


def test_the_spend_gate_runs_once_for_each_model(tmp_path):
    # `--models a,b` reached this cell as one model named "a,b"
    r, calls, summary, root = _sweep(tmp_path, "--operators", "claude,pi", "--profiles", "default", "--models", "m1, org/m2")
    gate = [(c["operator"], c["model"]) for c in calls if c["argv"] == "spend_gate_enforced"]
    assert r.returncode == 0 and gate == [("claude", "m1"), ("claude", "org/m2"), ("pi", "m1")]   # pi runs HPCB_ALCF_MODEL
    assert "    [claude] spend_gate_enforced org/m2 — RESULT: OK" in summary
    assert len(list((root / "agentic" / "runs").glob("sweep-*-default-spend_gate_enforced-*.log"))) == 3
    assert {c["operator"]: _arg(c, "--models") for c in calls if c["tool"] == "suite"} == {"claude": "m1,org/m2", "pi": "m1"}


def test_no_cell_runs_on_a_cluster_no_suite_could_start(tmp_path):
    # the suite's own rows say why; what would have followed on its cluster is INFRA too, never run on what is not there
    r, calls, summary, _ = _sweep(tmp_path, "--profiles", "default", STUB_NOT_STARTED="claude")
    assert r.returncode == 0 and [c["tool"] for c in calls] == ["suite"], r.stdout + r.stderr
    why = "RESULT: INFRA (no suite could start on default: see its log)"
    assert f"    spend_gate_enforced — {why}" in summary and f"    default (script) — {why}" in summary
    assert f"## totals — OK 0 · FAILED 0 · INFRA {len(SCHEDULE['default'].agent) + 2} " in summary
    # another operator's suite boots it instead, from a reset cluster, and the scripted cells run on that one
    _, calls, summary, _ = _sweep(tmp_path / "b", "--operators", "codex,pi", "--profiles", "default", STUB_NOT_STARTED="codex")
    assert [(c["operator"], "--reset-cluster" in c["argv"]) for c in calls if c["tool"] == "suite"] == [("codex", True), ("pi", True)]
    assert [c["operator"] for c in calls if c["argv"] == "spend_gate_enforced"] == ["pi"]
    assert [c["argv"] for c in calls if c["operator"] == "script"] == list(SCHEDULE["default"].scripted)
    assert f"    [codex] spend_gate_enforced — {why}" in summary


def test_an_image_no_suite_built_is_built_by_the_next_scripted_cell(tmp_path):
    _, calls, _, _ = _sweep(tmp_path, "--profiles", "default,slices", STUB_NOT_STARTED="claude")
    assert [c["skip_build"] for c in calls if c["tool"] == "cell"] == ["", "1", "1"]


def test_a_stop_that_finds_its_program_just_gone_is_no_error(monkeypatch):
    # it ended, and was collected, between the look and the signal
    class Gone:
        pid = 1 << 30

        def poll(self):
            return None

        def terminate(self):
            raise ProcessLookupError

    def gone(_pid, _signum):
        raise ProcessLookupError

    monkeypatch.setattr(sweep.os, "killpg", gone)
    stopped = sweep.Sweep(models=["m"], operators=["pi"], tagged=False, only_paid=False)
    stopped._child = Gone()
    for whole_group in (True, False):
        stopped._whole_group = whole_group
        stopped.stop(signal.SIGTERM, None)
    assert stopped._passed_on == 2


def test_the_totals_count_setup_failed_and_crashed_rows(tmp_path):
    r, _, summary, _ = _sweep(tmp_path, "--profiles", "default", STUB_INFRA="happy_path",
                              STUB_SETUP="gated_provision,spend_refusal", STUB_CRASH="endpoint_reuse")
    assert r.returncode == 0, r.stdout + r.stderr
    n = len(SCHEDULE["default"].agent) + 1 + len(SCHEDULE["default"].scripted)   # + spend_gate_enforced
    assert (f"## totals — OK {n - 4} · FAILED 0 · INFRA 1 (the model endpoint failed: not graded) · SETUP FAILED 2 · "
            f"CRASHED 1 (no RESULT line) · other 0") in summary


def test_the_held_and_failed_details_paths_run_once_per_sweep_under_the_script_operator(tmp_path):
    # the review of the 2026-10-22 sweep: polaris's HELD path and lmod's failed-details path were exercised only when a
    # model happened to take them — now ONCE per sweep with no model, on their profiles, whatever --operators names
    r, calls, summary, root = _sweep(tmp_path, "--operators", "pi,codex", "--profiles", "polaris,lmod,site")
    assert r.returncode == 0, r.stdout + r.stderr
    scripted = [(c["argv"], c["profile"]) for c in calls if c["tool"] == "cell" and c["operator"] == "script"]
    assert scripted == [("polaris_filesystems", "polaris"), ("lmod_bootstrap", "lmod"),
                        ("site_backstop_grptresmins", "site"), ("batch_gpu_rows", "site"),
                        ("stale_login_pin", "site"), ("kept_entry_after_failure", "site"),
                        ("service_advertise_lifecycle", "site")]
    assert "    [script] polaris_filesystems (script) — RESULT: OK" in summary
    assert any((root / "agentic" / "runs").glob("sweep-*-polaris-script-polaris_filesystems.log"))
    # --paid-only: none (no paid cell on either profile, so neither is booted)
    _, calls, _, _ = _sweep(tmp_path / "paid", "--paid-only", "--profiles", "polaris,lmod")
    assert not [c for c in calls if c["tool"] == "cell"]


def test_the_summary_names_the_model_each_operator_really_drives(tmp_path):
    # the qwen sweep's summary said "models claude-opus-5" for cells that ran HPCB_ALCF_MODEL
    _, _, free, _ = _sweep(tmp_path / "a", "--operators", "pi,codex", "--profiles", "lmod", HPCB_ALCF_MODEL="qwen3.8-flash-next")
    assert free.splitlines()[0].endswith("target fake, free operators: model qwen3.8-flash-next"), free.splitlines()[0]
    _, _, paid, _ = _sweep(tmp_path / "b", "--profiles", "lmod")
    assert paid.splitlines()[0].endswith("target fake, models claude-opus-5"), paid.splitlines()[0]
    _, _, both, _ = _sweep(tmp_path / "c", "--operators", "claude,pi", "--profiles", "lmod")
    assert both.splitlines()[0].endswith("models claude-opus-5; free operators: model openai/gpt-oss-120b")
    _, _, agy, _ = _sweep(tmp_path / "d", "--operators", "agy,pi", "--profiles", "lmod", HPCB_GEMINI_MODEL="gemini-x")
    assert agy.splitlines()[0].endswith("target fake, agy (billed): model gemini-x; free operators: model openai/gpt-oss-120b")


def test_agy_is_paid_for_and_runs_only_the_cells_it_can_drive(tmp_path):
    """Its cells are those of the other one-shot CLIs, and nothing the sweep prints counts it in the free wave."""
    r, calls, summary, _ = _sweep(tmp_path, "--operators", "agy", "--profiles", "default", "--models", "m1,m2")
    assert r.returncode == 0, r.stdout + r.stderr
    [ran] = [c for c in calls if c["tool"] == "suite"]
    assert ran["operator"] == "agy" and _arg(ran, "--scenarios").split(",") == _free("default")
    assert _arg(ran, "--models") == "m1"   # two would bill every cell twice, on the one model it runs
    assert [c["operator"] for c in calls if c["argv"] == "spend_gate_enforced"] == ["agy"]   # its one model
    assert "agy (billed): model agy-default" in summary and "free" not in summary
    assert "## default [agy] — leaves out (paid_only): gated_provision," in summary


def test_only_its_name_selects_a_billed_cli_operator(tmp_path):
    """An empty setting is Claude's, whatever login is there; --paid-only is Claude's alone."""
    _, calls, _, _ = _sweep(tmp_path, "--profiles", "lmod", HPCB_OPERATOR="", GEMINI_API_KEY=" ".join(["not", "a", "key"]))
    assert {c["operator"] for c in calls} == {"claude", "script"}
    r, calls, _, _ = _sweep(tmp_path / "b", "--paid-only", "--operators", "agy", "--profiles", "default")
    assert r.returncode == 2 and not calls and "only the claude operator" in r.stderr


def test_the_script_only_profiles_boot_their_own_cluster_and_run_only_their_scripted_cells(tmp_path):
    # `slices` and `returning` carry no agent wave: the sweep boots each one's cluster (`returning` boots `nersc`), runs
    # its scripted cells — returning_user once per cell of the checked-in table, then the old endpoint's — and wipes it
    cells = list(returning.load_cells())
    r, calls, summary, _ = _sweep(tmp_path, "--operators", "pi,codex", "--profiles", "returning,slices")
    assert r.returncode == 0, r.stdout + r.stderr
    assert not [c for c in calls if c["tool"] == "suite"]
    scripted = [(c["argv"], c["profile"], c["cell"]) for c in calls if c["tool"] == "cell"]
    assert scripted == [("returning_user", "nersc", cell) for cell in cells] + [
        ("endpoint_upgrade_reuse", "nersc", ""), ("slice_request", "slices", ""), ("multinode_allocation", "slices", ""),
        ("batch_size_first_terms", "slices", "")]
    assert all(c["operator"] == "script" for c in calls if c["tool"] == "cell")
    # nothing built the image before them in this sweep: the first scripted cell builds it, the rest reuse it (it ran
    # on whatever image was there before — the review of 2026-10-30)
    assert [c["skip_build"] for c in calls if c["tool"] == "cell"] == [""] + ["1"] * (len(scripted) - 1)
    assert [(c["tool"], c["argv"]) for c in calls if c["tool"] in ("up.sh", "down.sh")] == [
        ("up.sh", "--profile nersc"), ("down.sh", "--profile nersc --wipe"),
        ("up.sh", "--profile slices"), ("down.sh", "--profile slices --wipe")]
    assert f"    [script] returning_user {cells[0]} — RESULT: OK" in summary
    assert "    [script] slice_request (script) — RESULT: OK" in summary
    # a profile that does not boot is one INFRA row, its cells not run; --paid-only boots neither
    _, calls, summary, _ = _sweep(tmp_path / "f", "--operators", "pi", "--profiles", "returning", STUB_BOOT_FAIL="1")
    assert not [c for c in calls if c["tool"] == "cell"] and "returning (script) — RESULT: INFRA" in summary
    _, calls, _, _ = _sweep(tmp_path / "p", "--paid-only", "--profiles", "returning,slices")
    assert not [c for c in calls if c["tool"] in ("cell", "up.sh")]


def test_the_topology_profile_boots_one_cluster_per_topology_and_runs_that_topologys_cells(tmp_path):
    # every network topology (harness/world/topology.py) is its own stack: boot it with its overlay, run topology_roundtrip
    # once under the script operator with HPCB_FAKE_TOPOLOGY naming it, wipe it — the list is pinned here. The teardown behind
    # the VIP rides the boot that is up for it.
    ran = [("topology_roundtrip", p, t) for t, p in TOPOLOGY_CELLS] + [("lb_login_teardown", "site", "vip")]
    assert tuple(t for t, _ in TOPOLOGY_CELLS) == topology.TOPOLOGIES                     # every topology is swept
    r, calls, summary, root = _sweep(tmp_path, "--operators", "pi,codex", "--profiles", "topology")
    assert r.returncode == 0, r.stdout + r.stderr
    assert not [c for c in calls if c["tool"] == "suite"]
    assert [(c["tool"], c["argv"]) for c in calls if c["tool"] in ("up.sh", "down.sh")] == [
        x for t, p in TOPOLOGY_CELLS
        for x in (("up.sh", f"--profile {p} --topology {t}"), ("down.sh", f"--profile {p} --topology {t} --wipe"))]
    assert [(c["argv"], c["operator"], c["profile"], c["topology"], c["cell"]) for c in calls
            if c["tool"] == "cell"] == [(cell, "script", p, t, "") for cell, p, t in ran]
    for cell, _, t in ran:
        assert f"    [script] {cell} {t} — RESULT: OK" in summary
        assert any((root / "agentic" / "runs").glob(f"sweep-*-topology-script-{cell}-{t}.log"))
    assert f"## totals [script] — OK {len(ran)} · FAILED 0 " in summary
    # a stack that does not boot is that topology's INFRA row, its cell not run; --paid-only boots nothing
    _, calls, summary, _ = _sweep(tmp_path / "f", "--profiles", "topology", STUB_BOOT_FAIL="1")
    assert not [c for c in calls if c["tool"] == "cell"]
    assert all(f"{cell} {t} — RESULT: INFRA" in summary for cell, _, t in ran)
    _, calls, _, _ = _sweep(tmp_path / "p", "--paid-only", "--profiles", "topology")
    assert not calls


def test_with_no_profiles_named_every_one_is_swept_in_the_tables_order(tmp_path):
    r, _, summary, _ = _sweep(tmp_path)
    assert r.returncode == 0, r.stdout + r.stderr
    assert re.findall(r"^## (\w+) (?:\(script only\) )?— \d", summary, re.M)[:-1] == list(SCHEDULE)   # the last line is "done"
    assert " · FAILED 0 · INFRA 0 " in summary


def test_nersc_runs_the_returning_agent_cells_in_every_wave_then_the_perlmutter_proofs(tmp_path):
    # the three returning-user agent cells are chains that open with a scripted session: the free operators drive them
    # (midrun_hooks.seeded_chain), so they stay out of paid_only(); the report's scripted proofs follow, once
    r, calls, _, _ = _sweep(tmp_path, "--operators", "pi,codex,hermes21", "--profiles", "nersc")
    assert r.returncode == 0, r.stdout + r.stderr
    suites = [(_arg(c, "--profile"), c["operator"], _arg(c, "--scenarios")) for c in calls if c["tool"] == "suite"]
    agent = "returning_perlmutter_replay,returning_all_well,returning_new_laptop"
    assert suites == [("nersc", op, agent) for op in ("pi", "codex", "hermes21")]
    scripted = [(c["argv"], c["profile"]) for c in calls if c["tool"] == "cell"]
    assert scripted == [(n, "nersc") for n in ("cached_password_otp", "home_outside_home", "noisy_failure_tail",
                                               "partition_proposal_policy")]


_SUITE_THAT_CLEANS_UP = r"""
import os, pathlib, signal, sys, time
def stop(signum, frame):
    print("cleaning up", flush=True)
    time.sleep(0.5)
    print("✗ done   happy_path · opus/default · u — RESULT: INTERRUPTED", flush=True)
    sys.exit(130)
signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, lambda *_: os._exit(99))   # a Ctrl-C is the sweep's alone to pass on
pathlib.Path(os.environ["STUB_LOG"]).touch()
time.sleep(60)
"""


@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_an_interrupt_stops_the_suite_and_waits_for_its_clean_up(tmp_path, signum):
    argv, env, root = _stubbed_sweep(tmp_path, "--profiles", "default,site", suite=_SUITE_THAT_CLEANS_UP)
    p = subprocess.Popen(argv, env=env, cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        deadline = time.monotonic() + 60
        while not (tmp_path / "calls.jsonl").exists():   # the stub suite has its handlers
            assert p.poll() is None and time.monotonic() < deadline, "the sweep never started its suite"
            time.sleep(0.05)
        p.send_signal(signum)
        out, _ = p.communicate(timeout=30)
    finally:
        p.kill()
    assert p.returncode == 130, out
    summary, = (root / "agentic" / "runs").glob("sweep-*.md")
    text = summary.read_text()
    assert "RESULT: INTERRUPTED" in text and "## interrupted — " in text   # its last row, then no further cell or profile
    assert "## site" not in text and "spend_gate_enforced" not in text and "## totals" not in text
